use super::{
    Table,
    expressions::{self, Condition, Operand, Part},
    indexes, invalid, key, limit, projection, projection_attributes, stored, values,
};
use crate::Error;
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use std::{cmp::Ordering, collections::BTreeSet};

pub(super) fn handle(db: &Connection, table: &Table, input: &Value, partiql_filter: Option<&Condition>) -> Result<Value, Error> {
    if partiql_filter.is_none() {
        expressions::validate_bindings(input, &["KeyConditionExpression", "FilterExpression", "ProjectionExpression"])?;
    }
    let index = indexes::selected(table, input)?;
    let schema = index
        .map(|(index, _)| &index["KeySchema"])
        .unwrap_or(&table.description["KeySchema"])
        .as_array()
        .expect("schema");
    let hash = schema
        .iter()
        .find(|field| field["KeyType"] == "HASH")
        .expect("HASH")["AttributeName"]
        .as_str()
        .expect("name");
    let range = schema
        .iter()
        .find(|field| field["KeyType"] == "RANGE")
        .and_then(|field| field["AttributeName"].as_str());
    let (condition, hash_value) = key_condition(table, input, hash, range)?;
    let filter = match partiql_filter {
        Some(condition) => Some(condition.clone()),
        None => expressions::parse(input, "FilterExpression")?.or(super::legacy::conditions(input, "QueryFilter")?),
    };
    let mut filter_attributes = BTreeSet::new();
    if let Some(filter) = &filter {
        attributes(filter, &mut filter_attributes);
    }
    if partiql_filter.is_none() && (filter_attributes.contains(hash)
        || range.is_some_and(|range| filter_attributes.contains(range)))
    {
        return Err(invalid(
            "Query filters cannot reference primary key attributes",
        ));
    }
    let projection_names = projection_attributes(input)?;
    let select = input["Select"]
        .as_str()
        .unwrap_or(if projection_names.is_some() {
            "SPECIFIC_ATTRIBUTES"
        } else if index.is_some() {
            "ALL_PROJECTED_ATTRIBUTES"
        } else {
            "ALL_ATTRIBUTES"
        });
    if !matches!(
        select,
        "ALL_ATTRIBUTES" | "ALL_PROJECTED_ATTRIBUTES" | "SPECIFIC_ATTRIBUTES" | "COUNT"
    ) || (select != "SPECIFIC_ATTRIBUTES" && projection_names.is_some())
        || (select == "ALL_PROJECTED_ATTRIBUTES" && index.is_none())
    {
        return Err(invalid("Invalid Select and projection combination"));
    }
    if let Some((index, true)) = index
        && let Some(names) = indexes::projected_names(table, index)
        && (select == "ALL_ATTRIBUTES"
            || projection_names
                .as_ref()
                .is_some_and(|requested| !requested.is_subset(&names))
            || !filter_attributes.is_subset(&names))
    {
        return Err(invalid(
            "Global secondary indexes can read only projected attributes",
        ));
    }
    let limit = limit(input, "Limit", i64::MAX, i64::MAX)?;
    let forward = input["ScanIndexForward"].as_bool().unwrap_or(true);
    let start = if let Some(start) = input.get("ExclusiveStartKey") {
        let mut start = start.clone();
        values::item(&mut start)?;
        if let Some((index, _)) = index {
            indexes::validate_cursor(table, index, &start)?;
        } else {
            key(table, &start, true)?;
        }
        if start[hash] != hash_value {
            return Err(invalid("ExclusiveStartKey is outside the partition"));
        }
        Some(start)
    } else {
        None
    };
    let sql = if index.is_some() {
        "SELECT key,size,item FROM dynamodb_items WHERE table_id=?1 AND EXISTS(SELECT 1 FROM json_each(dynamodb_items.item) WHERE json_each.key=?2 AND json_each.value=?3)"
    } else {
        "SELECT key,size,NULL FROM dynamodb_items WHERE table_id=?1 AND EXISTS(SELECT 1 FROM json_each(dynamodb_items.key) WHERE json_each.key=?2 AND json_each.value=?3)"
    };
    let mut statement = db.prepare(sql)?;
    let rows = statement.query_map(params![table.id, hash, hash_value.to_string()], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, i64>(1)?,
            row.get::<_, Option<String>>(2)?,
        ))
    })?;
    let mut keys = Vec::new();
    for row in rows {
        let (key, mut size, item) = row?;
        let value = if let Some((index, _)) = index {
            let item: Value = serde_json::from_str(item.as_deref().expect("index item"))?;
            let Some(mut projected) = indexes::projected(table, index, &item) else {
                continue;
            };
            size = values::item(&mut projected)? as i64;
            indexes::cursor(table, index, &item)
        } else {
            serde_json::from_str(&key)?
        };
        if condition.evaluate(&value) {
            keys.push((key, value, size));
        }
    }
    drop(statement);
    keys.sort_by(|a, b| {
        range
            .map(|range| {
                expressions::compare(&a.1[range], &b.1[range]).expect("validated sort keys")
            })
            .unwrap_or(Ordering::Equal)
            .then_with(|| a.0.cmp(&b.0))
    });
    let start_base = start
        .as_ref()
        .map(|start| key(table, start, false))
        .transpose()?;
    if !forward {
        keys.reverse();
    }
    let mut result = json!({});
    let mut items = Vec::new();
    let mut scanned = 0;
    let mut matched = 0;
    let mut size = 0;
    let mut last = None;
    for (key, value, item_size) in keys {
        if let Some(start) = &start {
            let order = range
                .map(|range| {
                    expressions::compare(&value[range], &start[range]).expect("validated sort keys")
                })
                .unwrap_or(Ordering::Equal)
                .then_with(|| key.cmp(start_base.as_ref().expect("cursor base key")));
            if (forward && order != Ordering::Greater) || (!forward && order != Ordering::Less) {
                continue;
            }
        }
        if scanned > 0 && size + item_size > 1048576 {
            result["LastEvaluatedKey"] = last.take().expect("evaluated item");
            break;
        }
        let item = stored(db, table, &key)?.expect("key exists in transaction");
        scanned += 1;
        size += item_size;
        last = Some(value);
        let projected = index.and_then(|(index, _)| indexes::projected(table, index, &item));
        let filter_item = if index.is_some_and(|(_, global)| global) {
            projected.as_ref().expect("indexed item")
        } else {
            &item
        };
        if filter
            .as_ref()
            .is_none_or(|filter| filter.evaluate(filter_item))
        {
            matched += 1;
            if select != "COUNT" {
                let item = if index.is_some_and(|(_, global)| global)
                    || select == "ALL_PROJECTED_ATTRIBUTES"
                {
                    projected.expect("indexed item")
                } else {
                    item
                };
                items.push(projection(input, item)?);
            }
        }
        if scanned == limit {
            result["LastEvaluatedKey"] = last.take().expect("evaluated item");
            break;
        }
    }
    super::replica_scaling::observe(db,table,if index.is_some_and(|(_,global)|global){input["IndexName"].as_str().unwrap_or("")}else{""},"read",(size as f64/4096.0).ceil().max(1.0)*if input["ConsistentRead"]==true{1.0}else{0.5})?;
    super::insights::read(db,table,input["IndexName"].as_str().unwrap_or(""),&json!({hash:hash_value}),(size as f64/4096.0).ceil().max(1.0)*if input["ConsistentRead"]==true{1.0}else{0.5})?;
    result["Count"] = json!(matched);
    result["ScannedCount"] = json!(scanned);
    if select != "COUNT" {
        result["Items"] = json!(items);
    }
    match input["ReturnConsumedCapacity"].as_str().unwrap_or("NONE") {
        "NONE" => {}
        "TOTAL" | "INDEXES" => {
            result["ConsumedCapacity"] = json!({"TableName":table.description["TableName"],"CapacityUnits":(size as f64/4096.0).ceil().max(1.0)*if input["ConsistentRead"]==true{1.0}else{0.5}})
        }
        _ => return Err(invalid("Invalid ReturnConsumedCapacity")),
    }
    Ok(result)
}
pub(super) fn key_condition(
    table: &Table,
    input: &Value,
    hash: &str,
    range: Option<&str>,
) -> Result<(Condition, Value), Error> {
    let condition = condition(input)?;
    let mut predicates = Vec::new();
    split(&condition, &mut predicates);
    if predicates.len() > 2 {
        return Err(invalid(
            "Query requires a HASH equality and optional RANGE condition",
        ));
    }
    let mut hash_value = None;
    let mut range_seen = false;
    for predicate in predicates {
        let (path, operation, operands) = match predicate {
            Condition::Compare(Operand::Path(path), op, value) => (path, op.as_str(), vec![value]),
            Condition::Between(Operand::Path(path), low, high) => {
                (path, "BETWEEN", vec![low, high])
            }
            Condition::Function(name, args) if name == "begins_with" => {
                let Operand::Path(path) = &args[0] else {
                    return Err(invalid("Invalid key condition"));
                };
                (path, "begins_with", vec![&args[1]])
            }
            _ => return Err(invalid("Invalid key condition")),
        };
        let [Part::Name(name)] = path.as_slice() else {
            return Err(invalid("Key conditions require top-level key attributes"));
        };
        let expected = table.description["AttributeDefinitions"]
            .as_array()
            .expect("definitions")
            .iter()
            .find(|definition| definition["AttributeName"] == name.as_str())
            .and_then(|definition| definition["AttributeType"].as_str())
            .ok_or_else(|| invalid("Key condition names a non-key attribute"))?;
        for value in &operands {
            let Operand::Literal(value) = value else {
                return Err(invalid("Key conditions require value placeholders"));
            };
            values::key_attribute(value, expected, if name == hash { 2048 } else { 1024 })?;
        }
        if name == hash {
            if operation != "=" || hash_value.is_some() {
                return Err(invalid(
                    "Partition key requires exactly one equality condition",
                ));
            }
            let Operand::Literal(value) = operands[0] else {
                unreachable!()
            };
            hash_value = Some(value.clone());
        } else if Some(name.as_str()) == range {
            if range_seen
                || !matches!(
                    operation,
                    "=" | "<" | "<=" | ">" | ">=" | "BETWEEN" | "begins_with"
                )
            {
                return Err(invalid("Invalid sort key condition"));
            }
            if operation == "begins_with" && expected == "N" {
                return Err(invalid("begins_with cannot compare numeric keys"));
            }
            if operation == "BETWEEN" {
                let (Operand::Literal(low), Operand::Literal(high)) = (operands[0], operands[1])
                else {
                    unreachable!()
                };
                if expressions::compare(low, high) == Some(Ordering::Greater) {
                    return Err(invalid("BETWEEN lower bound exceeds upper bound"));
                }
            }
            range_seen = true;
        } else {
            return Err(invalid("Key condition names a non-key attribute"));
        }
    }
    let hash_value = hash_value.ok_or_else(|| invalid("Partition key equality is required"))?;
    Ok((condition, hash_value))
}

fn split<'a>(condition: &'a Condition, predicates: &mut Vec<&'a Condition>) {
    match condition {
        Condition::And(left, right) => {
            split(left, predicates);
            split(right, predicates);
        }
        _ => predicates.push(condition),
    }
}
pub(super) fn attributes(condition: &Condition, names: &mut BTreeSet<String>) {
    fn operand(value: &Operand, names: &mut BTreeSet<String>) {
        if let Operand::Path(path) | Operand::Size(path) = value
            && let Some(Part::Name(name)) = path.first()
        {
            names.insert(name.clone());
        }
    }
    match condition {
        Condition::And(left, right) | Condition::Or(left, right) => {
            attributes(left, names);
            attributes(right, names);
        }
        Condition::Not(node) => attributes(node, names),
        Condition::Compare(left, _, right) => {
            operand(left, names);
            operand(right, names);
        }
        Condition::Between(value, low, high) => {
            operand(value, names);
            operand(low, names);
            operand(high, names);
        }
        Condition::In(value, options) => {
            operand(value, names);
            for option in options {
                operand(option, names);
            }
        }
        Condition::Function(_, args) => {
            for arg in args {
                operand(arg, names);
            }
        }
    }
}

pub(super) fn condition(input: &Value) -> Result<Condition, Error> {
    if input.get("KeyConditionExpression").is_some() {
        if input.get("KeyConditions").is_some() {
            return Err(invalid(
                "KeyConditions and KeyConditionExpression cannot be combined",
            ));
        }
        return expressions::parse(input, "KeyConditionExpression")?
            .ok_or_else(|| invalid("Key condition is required"));
    }
    let conditions = input["KeyConditions"]
        .as_object()
        .filter(|map| !map.is_empty())
        .ok_or_else(|| invalid("Key condition is required"))?;
    let mut result = None;
    for (name, input) in conditions {
        let operator = input["ComparisonOperator"]
            .as_str()
            .ok_or_else(|| invalid("ComparisonOperator is required"))?;
        let operands = input["AttributeValueList"]
            .as_array()
            .ok_or_else(|| invalid("AttributeValueList is required"))?;
        let expected = if operator == "BETWEEN" { 2 } else { 1 };
        if operands.len() != expected {
            return Err(invalid("Invalid key comparison operands"));
        }
        let mut values = Vec::new();
        for value in operands {
            let mut item = json!({"value":value});
            values::item(&mut item)?;
            values.push(Operand::Literal(item["value"].clone()));
        }
        let path = Operand::Path(vec![Part::Name(name.clone())]);
        let condition = match operator {
            "EQ" | "LT" | "LE" | "GT" | "GE" => Condition::Compare(
                path,
                match operator {
                    "EQ" => "=",
                    "LT" => "<",
                    "LE" => "<=",
                    "GT" => ">",
                    _ => ">=",
                }
                .into(),
                values.remove(0),
            ),
            "BETWEEN" => Condition::Between(path, values.remove(0), values.remove(0)),
            "BEGINS_WITH" => {
                Condition::Function("begins_with".into(), vec![path, values.remove(0)])
            }
            _ => return Err(invalid("Invalid key comparison operator")),
        };
        result = Some(if let Some(previous) = result {
            Condition::And(Box::new(previous), Box::new(condition))
        } else {
            condition
        });
    }
    Ok(result.expect("nonempty conditions"))
}
