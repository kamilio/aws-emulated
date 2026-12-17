//! Ingestion-time custom data-source schemas; retention does not erase learned fields.
use super::*;
use std::collections::BTreeMap;

pub(super) fn valid(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value.as_bytes()[0].is_ascii_alphanumeric()
        && value
            .bytes()
            .all(|v| v.is_ascii_lowercase() || v.is_ascii_digit() || v == b'_')
        && !value.contains("__")
}
pub(super) fn validate_tag(key: &str, value: &str) -> Result<(), Error> {
    if matches!(key, "cw:datasource:name" | "cw:datasource:type")
        && (!valid(value)
            || (key == "cw:datasource:name"
                && (value.starts_with("aws") || value.starts_with("amazon"))))
    {
        return Err(invalid(
            "Data-source tags require 1 to 64 lowercase letters, digits or underscores, initial alphanumeric, no double underscores; custom names cannot start aws or amazon",
        ));
    }
    Ok(())
}
fn source(tags: &Value) -> (&str, &str) {
    (
        tags["cw:datasource:name"].as_str().unwrap_or("Unknown"),
        tags["cw:datasource:type"].as_str().unwrap_or("Unknown"),
    )
}
fn object(fields: BTreeMap<String, Value>) -> Value {
    json!({"type":"object","fields":fields.into_iter().map(|(name,kind)|json!({"logFieldName":name,"logFieldType":kind})).collect::<Vec<_>>()})
}
fn members(value: &Value) -> BTreeMap<String, Value> {
    value["fields"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|v| {
            Some((
                v["logFieldName"].as_str()?.to_owned(),
                v["logFieldType"].clone(),
            ))
        })
        .collect()
}
fn infer(value: &Value, depth: usize) -> Value {
    if depth >= 20 {
        return json!({"type":"unknown"});
    }
    match value {
        Value::Null => json!({"type":"null"}),
        Value::Bool(_) => json!({"type":"boolean"}),
        Value::Number(n) => json!({"type":if n.is_i64()||n.is_u64(){"long"}else{"double"}}),
        Value::String(_) => json!({"type":"string"}),
        Value::Object(values) => object(
            values
                .iter()
                .filter(|(key, _)| {
                    !key.is_empty()
                        && key.chars().count()
                            <= if depth == 0 && key.starts_with('@') {
                                255
                            } else {
                                256
                            }
                })
                .take(200)
                .map(|(key, value)| {
                    (
                        if depth == 0 && key.starts_with('@') {
                            format!("@{key}")
                        } else {
                            key.clone()
                        },
                        infer(value, depth + 1),
                    )
                })
                .collect(),
        ),
        Value::Array(values) => {
            let mut element = json!({"type":"null"});
            for value in values {
                merge(&mut element, infer(value, depth + 1));
            }
            json!({"type":"array","element":element})
        }
    }
}
fn merge(existing: &mut Value, mut incoming: Value) -> bool {
    if *existing == incoming || incoming["type"] == "null" || existing["type"] == "unknown" {
        return false;
    }
    if existing["type"] == "null" {
        *existing = incoming;
        return true;
    }
    if existing["type"] != incoming["type"] {
        let kind = if ["long", "double"].contains(&existing["type"].as_str().unwrap_or(""))
            && ["long", "double"].contains(&incoming["type"].as_str().unwrap_or(""))
        {
            "double"
        } else {
            "unknown"
        };
        if existing["type"] == kind {
            return false;
        }
        *existing = json!({"type":kind});
        return true;
    }
    if existing["type"] == "object" {
        let incoming = incoming["fields"].take();
        let Value::Array(incoming) = incoming else {
            return false;
        };
        let fields = existing["fields"].as_array_mut().expect("schema object");
        let mut changed = false;
        for mut field in incoming {
            let name = field["logFieldName"].as_str().expect("field");
            match fields
                .binary_search_by(|old| old["logFieldName"].as_str().expect("field").cmp(name))
            {
                Ok(index) => {
                    changed |= merge(
                        &mut fields[index]["logFieldType"],
                        field["logFieldType"].take(),
                    );
                }
                Err(index) if fields.len() < 200 => {
                    fields.insert(index, field);
                    changed = true;
                }
                _ => {}
            }
        }
        return changed;
    }
    if existing["type"] == "array" {
        return merge(&mut existing["element"], incoming["element"].take());
    }
    false
}
fn bound(value: &mut Value, budget: &mut usize) {
    if let Some(fields) = value.get_mut("fields").and_then(Value::as_array_mut) {
        let mut retained = 0;
        for field in fields.iter_mut() {
            if *budget == 0 {
                break;
            }
            *budget -= 1;
            bound(&mut field["logFieldType"], budget);
            retained += 1;
        }
        fields.truncate(retained);
    }
    if let Some(element) = value.get_mut("element") {
        bound(element, budget);
    }
}
pub(super) fn ingest(
    db: &Connection,
    id: &str,
    accepted: &[(i64, &str)],
    transformed: &[Option<String>],
) -> Result<(), Error> {
    if accepted.is_empty() {
        return Ok(());
    }
    let tags: String = db.query_row("SELECT tags FROM logs_groups WHERE id=?1", [id], |r| {
        r.get(0)
    })?;
    let tags: Value = serde_json::from_str(&tags)?;
    let (name, kind) = source(&tags);
    let saved: Option<String> = db
        .query_row(
            "SELECT document FROM logs_source_schemas WHERE group_id=?1 AND name=?2 AND type=?3",
            params![id, name, kind],
            |r| r.get(0),
        )
        .optional()?;
    let mut schema = saved
        .as_deref()
        .map(serde_json::from_str)
        .transpose()?
        .unwrap_or_else(|| object(BTreeMap::new()));
    for (i, (_, message)) in accepted.iter().enumerate() {
        let message = transformed
            .get(i)
            .and_then(Option::as_deref)
            .unwrap_or(message);
        if let Ok(parsed @ Value::Object(_)) = serde_json::from_str::<Value>(message) {
            if merge(&mut schema, infer(&parsed, 0)) {
                bound(&mut schema, &mut 200);
            }
        }
    }
    let document = schema.to_string();
    if saved.as_deref() != Some(&document) {
        db.execute("INSERT INTO logs_source_schemas(group_id,name,type,document) VALUES(?1,?2,?3,?4) ON CONFLICT(group_id,name,type) DO UPDATE SET document=excluded.document",params![id,name,kind,document])?;
    }
    Ok(())
}
pub(super) fn describe(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let name = required(input, "dataSourceName")?;
    let kind = required(input, "dataSourceType")?;
    if [name, kind].iter().any(|v| *v != "Unknown" && !valid(v)) {
        return Err(invalid("Invalid data-source name or type"));
    }
    let mut statement=db.prepare("SELECT s.document FROM logs_source_schemas s JOIN logs_groups g ON g.id=s.group_id WHERE g.account=?1 AND g.region=?2 AND s.name=?3 AND s.type=?4 ORDER BY g.id")?;
    let documents = statement
        .query_map(params![ctx.account, ctx.region, name, kind], |r| {
            r.get::<_, String>(0)
        })?
        .collect::<Result<Vec<_>, _>>()?;
    if documents.is_empty() {
        let tagged:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM logs_groups WHERE account=?1 AND region=?2 AND coalesce(json_extract(tags,'$.\"cw:datasource:name\"'),'Unknown')=?3 AND coalesce(json_extract(tags,'$.\"cw:datasource:type\"'),'Unknown')=?4)",params![ctx.account,ctx.region,name,kind],|r|r.get(0))?;
        if !tagged {
            return Err(Error::new(
                "ResourceNotFoundException",
                "The data source does not exist",
            ));
        }
        return Ok(json!({"logFields":[]}));
    }
    let mut schema = object(BTreeMap::new());
    for document in documents {
        merge(&mut schema, serde_json::from_str(&document)?);
        bound(&mut schema, &mut 200);
    }
    let mut fields = members(&schema);
    for field in [
        "@timestamp",
        "@ingestionTime",
        "@message",
        "@log",
        "@logStream",
        "@data_source_name",
        "@data_source_type",
        "@data_format",
        "@aws.account",
        "@aws.region",
    ] {
        fields.insert(field.into(),json!({"type":if matches!(field,"@timestamp"|"@ingestionTime"){"timestamp"}else{"string"}}));
    }
    Ok(json!({"logFields":object(fields)["fields"]}))
}
