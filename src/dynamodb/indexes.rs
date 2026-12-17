use super::{Table, invalid, required, throughput, values};
use crate::Error;
use serde_json::{Map, Value, json};
use std::collections::BTreeSet;

pub(super) fn schema(value: &Value) -> Result<BTreeSet<String>, Error> {
    let keys = value
        .as_array()
        .filter(|keys| (1..=2).contains(&keys.len()))
        .ok_or_else(|| invalid("KeySchema requires a HASH key and optional RANGE key"))?;
    let mut names = BTreeSet::new();
    let mut roles = BTreeSet::new();
    for key in keys {
        let name = required(key, "AttributeName")?;
        let role = required(key, "KeyType")?;
        if name.len() > 255
            || !matches!(role, "HASH" | "RANGE")
            || !names.insert(name.to_owned())
            || !roles.insert(role)
        {
            return Err(invalid("Invalid KeySchema"));
        }
    }
    if !roles.contains("HASH") {
        return Err(invalid("A HASH key is required"));
    }
    Ok(names)
}
fn name(value: &Value) -> Result<&str, Error> {
    let name = required(value, "IndexName")?;
    if !(3..=255).contains(&name.len())
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
    {
        return Err(invalid("Invalid IndexName"));
    }
    Ok(name)
}
fn field<'a>(schema: &'a Value, role: &str) -> Option<&'a str> {
    schema
        .as_array()?
        .iter()
        .find(|key| key["KeyType"] == role)
        .and_then(|key| key["AttributeName"].as_str())
}

/// Validate and describe the indexes represented by the supplied table configuration.
pub(super) fn declare(
    description: &mut Value,
    input: &Value,
    allow_unused_definitions: bool,
) -> Result<(), Error> {
    let primary_names = schema(&description["KeySchema"])?;
    let mut required_names = primary_names.clone();
    for index in description["VectorIndexes"].as_array().into_iter().flatten() {
        for field in index["SearchSchema"].as_array().into_iter().flatten() {
            required_names.insert(required(field,"AttributeName")?.to_owned());
        }
    }
    let mut index_names = BTreeSet::new();
    let mut projected = 0;
    let billing = description["BillingModeSummary"]["BillingMode"]
        .as_str()
        .unwrap_or("PROVISIONED")
        .to_owned();
    for (collection, maximum) in [("GlobalSecondaryIndexes", 20), ("LocalSecondaryIndexes", 5)] {
        let mut result = Vec::new();
        if let Some(indexes) = input.get(collection) {
            let indexes = indexes
                .as_array()
                .filter(|indexes| indexes.len() <= maximum)
                .ok_or_else(|| invalid("Invalid secondary index list"))?;
            for index in indexes {
                let index_name = name(index)?;
                if !index_names.insert(index_name) {
                    return Err(invalid("Index names must be unique"));
                }
                let key_names = schema(&index["KeySchema"])?;
                required_names.extend(key_names.iter().cloned());
                let local = collection == "LocalSecondaryIndexes";
                if local
                    && (field(&description["KeySchema"], "RANGE").is_none()
                        || field(&index["KeySchema"], "HASH")
                            != field(&description["KeySchema"], "HASH")
                        || field(&index["KeySchema"], "RANGE").is_none())
                {
                    return Err(invalid(
                        "Local indexes require the table partition key and a sort key",
                    ));
                }
                let projection = &index["Projection"];
                let kind = required(projection, "ProjectionType")?;
                if !matches!(kind, "ALL" | "KEYS_ONLY" | "INCLUDE") {
                    return Err(invalid("Invalid ProjectionType"));
                }
                let non_key = projection.get("NonKeyAttributes");
                if kind == "INCLUDE" {
                    let attributes = non_key
                        .and_then(Value::as_array)
                        .filter(|values| (1..=20).contains(&values.len()))
                        .ok_or_else(|| invalid("INCLUDE requires 1 to 20 non-key attributes"))?;
                    let mut seen = BTreeSet::new();
                    for attribute in attributes {
                        let name = attribute
                            .as_str()
                            .filter(|name| !name.is_empty() && name.len() <= 255)
                            .ok_or_else(|| invalid("Invalid projection attribute"))?;
                        if !seen.insert(name)
                            || primary_names.contains(name)
                            || key_names.contains(name)
                        {
                            return Err(invalid(
                                "Invalid or duplicate non-key projection attribute",
                            ));
                        }
                    }
                    projected += attributes.len();
                } else if non_key
                    .is_some_and(|value| value.as_array().is_none_or(|value| !value.is_empty()))
                {
                    return Err(invalid("Only INCLUDE accepts NonKeyAttributes"));
                }
                for unsupported in ["OnDemandThroughput", "WarmThroughput"] {
                    // Existing response metadata is carried through table updates; callers cannot set it yet.
                    if !allow_unused_definitions && index.get(unsupported).is_some() {
                        return Err(Error::unsupported(unsupported));
                    }
                }
                let mut value = json!({"IndexName":index_name,"IndexArn":format!("{}/index/{index_name}",description["TableArn"].as_str().expect("table ARN")),"KeySchema":index["KeySchema"],"Projection":projection});
                if !local {
                    if !allow_unused_definitions
                        && billing == "PAY_PER_REQUEST"
                        && index.get("ProvisionedThroughput").is_some()
                    {
                        return Err(invalid(
                            "On-demand indexes do not accept provisioned throughput",
                        ));
                    }
                    let capacity = throughput(&billing, &index["ProvisionedThroughput"])?;
                    value["IndexStatus"] = json!("ACTIVE");
                    value["WarmThroughput"] = json!({"ReadUnitsPerSecond":if billing=="PAY_PER_REQUEST"{json!(12000)}else{capacity["ReadCapacityUnits"].clone()},"WriteUnitsPerSecond":if billing=="PAY_PER_REQUEST"{json!(4000)}else{capacity["WriteCapacityUnits"].clone()},"Status":"ACTIVE"});
                    value["ProvisionedThroughput"] = capacity;
                }
                result.push(value);
            }
        }
        if result.is_empty() {
            description
                .as_object_mut()
                .expect("description")
                .remove(collection);
        } else {
            description[collection] = json!(result);
        }
    }
    if projected > 100 {
        return Err(invalid("Secondary index projections exceed 100 attributes"));
    }
    let mut defined = BTreeSet::new();
    let definitions = description["AttributeDefinitions"]
        .as_array()
        .ok_or_else(|| invalid("AttributeDefinitions is required"))?;
    for definition in definitions {
        if !matches!(definition["AttributeType"].as_str(), Some("S" | "N" | "B"))
            || !defined.insert(required(definition, "AttributeName")?.to_owned())
        {
            return Err(invalid("Invalid AttributeDefinitions"));
        }
    }
    if !required_names.is_subset(&defined)
        || (!allow_unused_definitions && required_names != defined)
    {
        return Err(invalid(
            "AttributeDefinitions must match table and index key schemas",
        ));
    }
    description["AttributeDefinitions"]
        .as_array_mut()
        .expect("definitions")
        .retain(|definition| {
            required_names.contains(
                definition["AttributeName"]
                    .as_str()
                    .expect("definition name"),
            )
        });
    Ok(())
}

pub(super) fn update(table: &mut Table, input: &Value) -> Result<(), Error> {
    let mut configuration = table.description.clone();
    if let Some(definitions) = input.get("AttributeDefinitions") {
        let existing = configuration["AttributeDefinitions"]
            .as_array_mut()
            .expect("definitions");
        for definition in definitions
            .as_array()
            .ok_or_else(|| invalid("AttributeDefinitions must be an array"))?
        {
            let name = required(definition, "AttributeName")?;
            if let Some(old) = existing.iter().find(|old| old["AttributeName"] == name) {
                if old != definition {
                    return Err(invalid("Existing attribute key types cannot change"));
                }
            } else {
                existing.push(definition.clone());
            }
        }
    }
    let mut indexes = configuration["GlobalSecondaryIndexes"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    if let Some(changes) = input.get("GlobalSecondaryIndexUpdates") {
        let changes = changes
            .as_array()
            .filter(|changes| !changes.is_empty())
            .ok_or_else(|| invalid("GlobalSecondaryIndexUpdates must be a nonempty array"))?;
        let mut structural = 0;
        let mut changed = BTreeSet::new();
        for change in changes {
            let fields = change
                .as_object()
                .filter(|fields| fields.len() == 1)
                .ok_or_else(|| invalid("Each index update requires one operation"))?;
            let (action, value) = fields.iter().next().expect("one operation");
            let name = name(value)?;
            if !changed.insert(name) {
                return Err(invalid("An index can be changed only once per request"));
            }
            for field in ["WarmThroughput", "OnDemandThroughput"] {
                if value.get(field).is_some() {
                    return Err(Error::unsupported(field));
                }
            }
            let position = indexes.iter().position(|index| index["IndexName"] == name);
            match action.as_str() {
                "Create" => {
                    structural += 1;
                    if position.is_some() {
                        return Err(invalid("Index already exists"));
                    }
                    indexes.push(value.clone());
                }
                "Delete" => {
                    structural += 1;
                    indexes.remove(position.ok_or_else(|| invalid("Index does not exist"))?);
                }
                "Update" => {
                    if table.description["BillingModeSummary"]["BillingMode"] == "PAY_PER_REQUEST" {
                        return Err(invalid(
                            "On-demand indexes do not accept provisioned throughput",
                        ));
                    }
                    let index =
                        &mut indexes[position.ok_or_else(|| invalid("Index does not exist"))?];
                    if value.get("KeySchema").is_some() || value.get("Projection").is_some() {
                        return Err(invalid("Index keys and projection cannot be updated"));
                    }
                    index["ProvisionedThroughput"] = value
                        .get("ProvisionedThroughput")
                        .cloned()
                        .ok_or_else(|| invalid("ProvisionedThroughput is required"))?;
                }
                _ => return Err(invalid("Invalid index update operation")),
            }
        }
        if structural > 1 {
            return Err(invalid(
                "Only one index can be created or deleted per request",
            ));
        }
    }
    configuration["GlobalSecondaryIndexes"] = json!(indexes);
    table.description["AttributeDefinitions"] = configuration["AttributeDefinitions"].clone();
    declare(&mut table.description, &configuration, true)
}

pub(super) fn selected<'a>(
    table: &'a Table,
    input: &Value,
) -> Result<Option<(&'a Value, bool)>, Error> {
    let Some(name) = input.get("IndexName") else {
        return Ok(None);
    };
    let name = name
        .as_str()
        .ok_or_else(|| invalid("IndexName must be a string"))?;
    for (field, global) in [
        ("GlobalSecondaryIndexes", true),
        ("LocalSecondaryIndexes", false),
    ] {
        if let Some(index) = table.description[field]
            .as_array()
            .and_then(|indexes| indexes.iter().find(|index| index["IndexName"] == name))
        {
            if global && input["ConsistentRead"] == true {
                return Err(invalid(
                    "Global secondary indexes do not support consistent reads",
                ));
            }
            return Ok(Some((index, global)));
        }
    }
    Err(invalid("The table does not have the specified index"))
}
fn validate_attribute(table: &Table, field: &Value, value: &Value) -> Result<(), Error> {
    let name = field["AttributeName"].as_str().expect("name");
    let kind = table.description["AttributeDefinitions"]
        .as_array()
        .expect("definitions")
        .iter()
        .find(|definition| definition["AttributeName"] == name)
        .expect("definition")["AttributeType"]
        .as_str()
        .expect("type");
    values::key_attribute(
        value,
        kind,
        if field["KeyType"] == "HASH" {
            2048
        } else {
            1024
        },
    )
}
pub(super) fn validate_item(table: &Table, item: &Value) -> Result<(), Error> {
    for collection in ["GlobalSecondaryIndexes", "LocalSecondaryIndexes"] {
        for index in table.description[collection]
            .as_array()
            .into_iter()
            .flatten()
        {
            for field in index["KeySchema"].as_array().expect("schema") {
                if let Some(value) = item.get(field["AttributeName"].as_str().expect("name")) {
                    validate_attribute(table, field, value)?;
                }
            }
        }
    }
    super::vectors::validate_item(table,item)?;
    Ok(())
}
pub(super) fn projected(table: &Table, index: &Value, item: &Value) -> Option<Value> {
    for field in index["KeySchema"].as_array()? {
        let value = item.get(field["AttributeName"].as_str()?)?;
        if validate_attribute(table, field, value).is_err() {
            return None;
        }
    }
    let Some(names) = projected_names(table, index) else {
        return Some(item.clone());
    };
    Some(Value::Object(
        names
            .into_iter()
            .filter_map(|name| item.get(&name).map(|value| (name.clone(), value.clone())))
            .collect(),
    ))
}

pub(super) fn cursor(table: &Table, index: &Value, item: &Value) -> Value {
    let mut cursor = Map::new();
    for schema in [&table.description["KeySchema"], &index["KeySchema"]] {
        for field in schema.as_array().expect("schema") {
            let name = field["AttributeName"].as_str().expect("name");
            cursor.insert(name.into(), item[name].clone());
        }
    }
    Value::Object(cursor)
}
pub(super) fn validate_cursor(table: &Table, index: &Value, value: &Value) -> Result<(), Error> {
    let mut names = BTreeSet::new();
    for schema in [&table.description["KeySchema"], &index["KeySchema"]] {
        for field in schema.as_array().expect("schema") {
            let name = field["AttributeName"].as_str().expect("name");
            names.insert(name);
            validate_attribute(table, field, &value[name])?;
        }
    }
    if value
        .as_object()
        .is_none_or(|value| value.len() != names.len())
    {
        return Err(invalid(
            "ExclusiveStartKey does not match the table and index keys",
        ));
    }
    Ok(())
}

pub(super) fn projected_names(table: &Table, index: &Value) -> Option<BTreeSet<String>> {
    if index["Projection"]["ProjectionType"] == "ALL" {
        return None;
    }
    let mut names = BTreeSet::new();
    for schema in [&table.description["KeySchema"], &index["KeySchema"]] {
        for field in schema.as_array().expect("schema") {
            names.insert(field["AttributeName"].as_str().expect("name").to_owned());
        }
    }
    for name in index["Projection"]["NonKeyAttributes"]
        .as_array()
        .into_iter()
        .flatten()
    {
        names.insert(name.as_str().expect("projection name").to_owned());
    }
    Some(names)
}

pub(super) fn scan(
    db: &rusqlite::Connection,
    table: &Table,
    input: &Value,
) -> Result<Value, Error> {
    let (index, global) = selected(table, input)?.expect("IndexName was supplied");
    for field in ["Segment", "TotalSegments"] {
        if input.get(field).is_some() {
            return Err(Error::unsupported(field));
        }
    }
    let projection_names = super::projection_attributes(input)?;
    let select = input["Select"]
        .as_str()
        .unwrap_or(if projection_names.is_some() {
            "SPECIFIC_ATTRIBUTES"
        } else {
            "ALL_PROJECTED_ATTRIBUTES"
        });
    if !matches!(
        select,
        "ALL_ATTRIBUTES" | "ALL_PROJECTED_ATTRIBUTES" | "SPECIFIC_ATTRIBUTES" | "COUNT"
    ) || (select != "SPECIFIC_ATTRIBUTES" && projection_names.is_some())
    {
        return Err(invalid("Invalid Select and projection combination"));
    }
    let filter = super::expressions::parse(input, "FilterExpression")?
        .or(super::legacy::conditions(input, "ScanFilter")?);
    if global && let Some(names) = projected_names(table, index) {
        let mut filter_names = BTreeSet::new();
        if let Some(filter) = &filter {
            super::query::attributes(filter, &mut filter_names);
        }
        if select == "ALL_ATTRIBUTES"
            || projection_names
                .as_ref()
                .is_some_and(|requested| !requested.is_subset(&names))
            || !filter_names.is_subset(&names)
        {
            return Err(invalid(
                "Global secondary indexes can read only projected attributes",
            ));
        }
    }
    let limit = super::limit(input, "Limit", i64::MAX, i64::MAX)?;
    let start = if let Some(start) = input.get("ExclusiveStartKey") {
        let mut start = start.clone();
        values::item(&mut start)?;
        validate_cursor(table, index, &start)?;
        super::key(table, &start, false)?
    } else {
        String::new()
    };
    let mut statement =
        db.prepare("SELECT item FROM dynamodb_items WHERE table_id=?1 AND key>?2 ORDER BY key")?;
    let mut rows = statement.query(rusqlite::params![table.id, start])?;
    let mut result = json!({});
    let mut items = Vec::new();
    let mut scanned = 0;
    let mut matched = 0;
    let mut size = 0;
    let mut last = None;
    while let Some(row) = rows.next()? {
        let item: Value = serde_json::from_str(&row.get::<_, String>(0)?)?;
        let Some(mut projected) = projected(table, index, &item) else {
            continue;
        };
        let item_size = values::item(&mut projected)? as i64;
        if scanned == limit || (scanned > 0 && size + item_size > 1048576) {
            result["LastEvaluatedKey"] = last.expect("evaluated item");
            break;
        }
        scanned += 1;
        size += item_size;
        last = Some(cursor(table, index, &item));
        let filter_item = if global { &projected } else { &item };
        if filter
            .as_ref()
            .is_none_or(|filter| filter.evaluate(filter_item))
        {
            matched += 1;
            if select != "COUNT" {
                items.push(super::projection(
                    input,
                    if global || select == "ALL_PROJECTED_ATTRIBUTES" {
                        projected
                    } else {
                        item
                    },
                )?);
            }
        }
    }
    result["Count"] = json!(matched);
    result["ScannedCount"] = json!(scanned);
    if select != "COUNT" {
        result["Items"] = json!(items);
    }
    super::replica_scaling::observe(db,table,if global{input["IndexName"].as_str().unwrap_or("")}else{""},"read",(size as f64/4096.0).ceil().max(1.0)*if input["ConsistentRead"]==true{1.0}else{0.5})?;
    match input["ReturnConsumedCapacity"].as_str().unwrap_or("NONE") {
        "NONE" => {}
        "TOTAL" | "INDEXES" => {
            result["ConsumedCapacity"] = json!({"TableName":table.description["TableName"],"CapacityUnits":(size as f64/4096.0).ceil().max(1.0)*if input["ConsistentRead"]==true{1.0}else{0.5}})
        }
        _ => return Err(invalid("Invalid ReturnConsumedCapacity")),
    }
    Ok(result)
}
