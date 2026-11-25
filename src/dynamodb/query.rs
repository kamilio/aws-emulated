use super::{
    Table,
    expressions::{self, Condition, Operand, Part},
    invalid, key, limit, projection, stored, values,
};
use crate::Error;
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use std::cmp::Ordering;

pub(super) fn handle(db: &Connection, table: &Table, input: &Value) -> Result<Value, Error> {
    if input.get("IndexName").is_some() {
        return Err(Error::unsupported("Index queries"));
    }
    if input.get("QueryFilter").is_some() {
        return Err(Error::unsupported("Legacy QueryFilter"));
    }
    let schema = table.description["KeySchema"].as_array().expect("schema");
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
    let filter = expressions::parse(input, "FilterExpression")?;
    if filter
        .as_ref()
        .is_some_and(|filter| uses(filter, hash) || range.is_some_and(|range| uses(filter, range)))
    {
        return Err(invalid(
            "Query filters cannot reference primary key attributes",
        ));
    }
    projection(input, json!({}))?;
    let select =
        input["Select"]
            .as_str()
            .unwrap_or(if input.get("ProjectionExpression").is_some() {
                "SPECIFIC_ATTRIBUTES"
            } else {
                "ALL_ATTRIBUTES"
            });
    if !matches!(select, "ALL_ATTRIBUTES" | "SPECIFIC_ATTRIBUTES" | "COUNT")
        || (select != "SPECIFIC_ATTRIBUTES" && input.get("ProjectionExpression").is_some())
    {
        return Err(invalid("Invalid Select and projection combination"));
    }
    let limit = limit(input, "Limit", i64::MAX, i64::MAX)?;
    let forward = input["ScanIndexForward"].as_bool().unwrap_or(true);
    let start = if let Some(start) = input.get("ExclusiveStartKey") {
        let mut start = start.clone();
        values::item(&mut start)?;
        key(table, &start, true)?;
        if start[hash] != hash_value {
            return Err(invalid("ExclusiveStartKey is outside the partition"));
        }
        Some(start)
    } else {
        None
    };
    let mut statement=db.prepare("SELECT key,size FROM dynamodb_items WHERE table_id=?1 AND EXISTS(SELECT 1 FROM json_each(dynamodb_items.key) WHERE json_each.key=?2 AND json_each.value=?3)")?;
    let rows = statement.query_map(params![table.id, hash, hash_value.to_string()], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
    })?;
    let mut keys = Vec::new();
    for row in rows {
        let (key, size) = row?;
        let value: Value = serde_json::from_str(&key)?;
        if condition.evaluate(&value) {
            keys.push((key, value, size));
        }
    }
    drop(statement);
    if let Some(range) = range {
        keys.sort_by(|a, b| {
            expressions::compare(&a.1[range], &b.1[range]).expect("validated sort keys")
        });
    }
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
                .unwrap_or(Ordering::Equal);
            if (forward && order != Ordering::Greater) || (!forward && order != Ordering::Less) {
                continue;
            }
        }
        if scanned == limit || (scanned > 0 && size + item_size > 1048576) {
            result["LastEvaluatedKey"] = last.expect("evaluated item");
            break;
        }
        let item = stored(db, table, &key)?.expect("key exists in transaction");
        scanned += 1;
        size += item_size;
        last = Some(value);
        if filter.as_ref().is_none_or(|filter| filter.evaluate(&item)) {
            matched += 1;
            if select != "COUNT" {
                items.push(projection(input, item)?);
            }
        }
    }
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
fn split<'a>(condition: &'a Condition, predicates: &mut Vec<&'a Condition>) {
    match condition {
        Condition::And(left, right) => {
            split(left, predicates);
            split(right, predicates);
        }
        _ => predicates.push(condition),
    }
}
fn uses(condition: &Condition, name: &str) -> bool {
    let operand = |value: &Operand| match value {
        Operand::Path(path) | Operand::Size(path) => {
            matches!(path.first(),Some(Part::Name(root)) if root==name)
        }
        _ => false,
    };
    match condition {
        Condition::And(left, right) | Condition::Or(left, right) => {
            uses(left, name) || uses(right, name)
        }
        Condition::Not(node) => uses(node, name),
        Condition::Compare(left, _, right) => operand(left) || operand(right),
        Condition::Between(value, low, high) => operand(value) || operand(low) || operand(high),
        Condition::In(value, options) => operand(value) || options.iter().any(operand),
        Condition::Function(_, args) => args.iter().any(operand),
    }
}
fn condition(input: &Value) -> Result<Condition, Error> {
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
