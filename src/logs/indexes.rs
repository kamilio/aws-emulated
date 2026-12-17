//! Ingestion-time field indexes, retained independently of policy replacement.
use super::*;
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
const DEFAULTS: [&str; 5] = [
    "@logStream",
    "@aws.region",
    "@aws.account",
    "@source.log",
    "traceId",
];
const LIFETIME: i64 = 30 * 86_400_000;

pub(super) fn fields(raw: &str) -> Result<Vec<String>, Error> {
    let value: Value =
        serde_json::from_str(raw).map_err(|_| invalid("Invalid index policy JSON"))?;
    let object = value
        .as_object()
        .ok_or_else(|| invalid("Index policy must be an object"))?;
    if object
        .keys()
        .any(|k| !matches!(k.as_str(), "Fields" | "FieldsV2"))
    {
        return Err(invalid("Unknown index policy property"));
    }
    let mut fields = BTreeSet::new();
    let mut add = |field: &str| -> Result<(), Error> {
        if field.is_empty() || field.chars().count() > 100 || !fields.insert(field.to_owned()) {
            return Err(invalid("Invalid or duplicate indexed field"));
        }
        Ok(())
    };
    if let Some(list) = value.get("Fields") {
        for field in list
            .as_array()
            .ok_or_else(|| invalid("Fields must be an array"))?
        {
            add(field
                .as_str()
                .ok_or_else(|| invalid("Fields must contain strings"))?)?;
        }
    }
    if let Some(list) = value.get("FieldsV2") {
        for (field, config) in list
            .as_object()
            .ok_or_else(|| invalid("FieldsV2 must be an object"))?
        {
            if config["type"] == "FACET" {
                return Err(Error::unsupported("Field index facets"));
            }
            if config["type"] != "FIELD_INDEX" || config.as_object().is_none_or(|v| v.len() != 1) {
                return Err(invalid("Invalid FieldsV2 configuration"));
            }
            add(field)?;
        }
    }
    if fields.is_empty() || fields.len() > 20 {
        return Err(invalid("Specify 1 to 20 indexed fields"));
    }
    Ok(fields.into_iter().collect())
}

fn policy(db: &Connection, ctx: &Context, id: &str, group: &Value) -> Result<Option<Value>, Error> {
    let own: Option<(i64, String)> = db
        .query_row(
            "SELECT modified,document FROM logs_index_policies WHERE group_id=?1",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    if let Some((modified, document)) = own {
        return Ok(Some(
            json!({"logGroupIdentifier":group["logGroupArn"],"lastUpdateTime":modified,"policyDocument":document,"source":"LOG_GROUP"}),
        ));
    }
    for account in account_policies::list(db, ctx, "FIELD_INDEX_POLICY")? {
        let selection = account["selectionCriteria"].as_str();
        let applies = match selection {
            None => true,
            Some(selection) => {
                let pattern = regex::Regex::new(r#"^\s*LogGroupNamePrefix\s+IN\s*(\[.*\])\s*$"#)
                    .expect("prefix selection");
                pattern
                    .captures(selection)
                    .and_then(|c| serde_json::from_str::<Vec<String>>(&c[1]).ok())
                    .is_some_and(|prefixes| {
                        prefixes
                            .iter()
                            .any(|p| group["logGroupName"].as_str().unwrap_or("").starts_with(p))
                    })
            }
        };
        if applies {
            return Ok(Some(
                json!({"logGroupIdentifier":group["logGroupArn"],"lastUpdateTime":account["lastUpdatedTime"],"policyDocument":account["policyDocument"],"policyName":account["policyName"],"source":"ACCOUNT"}),
            ));
        }
    }
    Ok(None)
}

pub(super) fn active(
    db: &Connection,
    ctx: &Context,
    id: &str,
    group: &Value,
) -> Result<Vec<String>, Error> {
    if group["logGroupClass"].as_str().unwrap_or("STANDARD") != "STANDARD" {
        return Ok(vec![]);
    }
    let mut result = DEFAULTS.iter().map(|v| v.to_string()).collect::<Vec<_>>();
    if let Some(policy) = policy(db, ctx, id, group)? {
        result.extend(fields(policy["policyDocument"].as_str().unwrap_or(""))?);
    }
    result.sort();
    result.dedup();
    Ok(result)
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if input.get("nextToken").is_some() {
        return Err(invalid("Invalid nextToken"));
    }
    if matches!(action, "PutIndexPolicy" | "DeleteIndexPolicy") {
        let (id, group) = group(db, ctx, required(input, "logGroupIdentifier")?)?;
        if group["logGroupClass"].as_str().unwrap_or("STANDARD") != "STANDARD" {
            return Err(invalid("Field indexes require STANDARD log groups"));
        }
        if action == "DeleteIndexPolicy" {
            if db.execute("DELETE FROM logs_index_policies WHERE group_id=?1", [&id])? == 0 {
                return Err(Error::new(
                    "ResourceNotFoundException",
                    "Index policy does not exist",
                ));
            }
            return Ok(json!({}));
        }
        let raw = required(input, "policyDocument")?;
        if raw.encode_utf16().count() > 51200 {
            return Err(invalid("Index policy exceeds maximum size"));
        }
        fields(raw)?;
        db.execute("INSERT INTO logs_index_policies(group_id,modified,document) VALUES(?1,?2,?3) ON CONFLICT(group_id) DO UPDATE SET modified=excluded.modified,document=excluded.document",params![id,now(),raw])?;
        return Ok(json!({"indexPolicy":policy(db,ctx,&id,&group)?}));
    }
    let groups = input["logGroupIdentifiers"]
        .as_array()
        .filter(|v| {
            !v.is_empty()
                && v.len()
                    <= if action == "DescribeIndexPolicies" {
                        1
                    } else {
                        100
                    }
        })
        .ok_or_else(|| invalid("Invalid logGroupIdentifiers"))?;
    let categories = if let Some(v) = input.get("indexCategories") {
        let values = v
            .as_array()
            .filter(|v| !v.is_empty() && v.len() <= 4)
            .ok_or_else(|| invalid("Invalid indexCategories"))?;
        if values
            .iter()
            .any(|v| !matches!(v.as_str(), Some("DEFAULT" | "CUSTOM" | "INACTIVE" | "AUTO")))
        {
            return Err(invalid("Invalid indexCategories"));
        }
        values.clone()
    } else {
        vec![json!("DEFAULT"), json!("CUSTOM"), json!("INACTIVE")]
    };
    let mut output = vec![];
    for identifier in groups {
        let (id, group) = group(
            db,
            ctx,
            identifier
                .as_str()
                .ok_or_else(|| invalid("Invalid log group identifier"))?,
        )?;
        if action == "DescribeIndexPolicies" {
            if let Some(p) = policy(db, ctx, &id, &group)? {
                output.push(p);
            }
            continue;
        }
        let active = active(db, ctx, &id, &group)?;
        let mut statement=db.prepare("SELECT field,scanned,first_event,last_event FROM logs_field_indexes WHERE group_id=?1 ORDER BY field")?;
        for row in statement.query_map([&id], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, Option<i64>>(2)?,
                r.get::<_, Option<i64>>(3)?,
            ))
        })? {
            let (field, scanned, first, last) = row?;
            let category = if !active.contains(&field) {
                "INACTIVE"
            } else if DEFAULTS.contains(&field.as_str()) {
                "DEFAULT"
            } else {
                "CUSTOM"
            };
            if categories.contains(&json!(category)) && scanned > now() - LIFETIME {
                output.push(json!({"logGroupIdentifier":group["logGroupArn"],"fieldIndexName":field,"lastScanTime":scanned,"firstEventTime":first,"lastEventTime":last,"type":"FIELD_INDEX","indexCategory":category}));
            }
        }
    }
    Ok(if action == "DescribeIndexPolicies" {
        json!({"indexPolicies":output})
    } else {
        json!({"fieldIndexes":output})
    })
}

pub(super) fn key(value: &str) -> String {
    format!("{:x}", Sha256::digest(value.as_bytes()))
}

pub(super) fn scalar(value: &Value) -> Option<String> {
    match value {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(
            n.to_string()
                .parse::<bigdecimal::BigDecimal>()
                .ok()?
                .normalized()
                .to_string(),
        ),
        Value::Bool(v) => Some(v.to_string()),
        _ => None,
    }
}
pub(super) fn ingest(
    db: &Connection,
    ctx: &Context,
    id: &str,
    fields: &[String],
    event: i64,
    time: i64,
    ingested: i64,
    message: &str,
    stream: &str,
    group: &str,
    statistics: &mut std::collections::BTreeMap<String, (i64, i64)>,
) -> Result<(), Error> {
    let parsed = serde_json::from_str::<Value>(message).unwrap_or(Value::Null);
    for field in fields {
        let value = match field.as_str() {
            "@logStream" => Some(stream.to_owned()),
            "@aws.region" => Some(ctx.region.clone()),
            "@aws.account" => Some(ctx.account.clone()),
            "@source.log" => Some(group.to_owned()),
            _ => {
                let mut value = &parsed;
                for part in field.split('.') {
                    value = &value[part];
                }
                scalar(value)
            }
        };
        if let Some(value) = value {
            db.prepare_cached("INSERT INTO logs_index_entries(event_id,group_id,field,value,expires) VALUES(?1,?2,?3,?4,?5)")?.execute(params![event,id,field,key(&value),ingested+LIFETIME])?;
            statistics
                .entry(field.clone())
                .and_modify(|(first, last)| {
                    *first = (*first).min(time);
                    *last = (*last).max(time);
                })
                .or_insert((time, time));
        }
    }
    Ok(())
}

pub(super) fn statistics(
    db: &Connection,
    id: &str,
    ingested: i64,
    statistics: std::collections::BTreeMap<String, (i64, i64)>,
) -> Result<(), Error> {
    let mut statement=db.prepare_cached("INSERT INTO logs_field_indexes(group_id,field,scanned,first_event,last_event) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(group_id,field) DO UPDATE SET scanned=excluded.scanned,first_event=min(first_event,excluded.first_event),last_event=max(last_event,excluded.last_event)")?;
    for (field, (first, last)) in statistics {
        statement.execute(params![id, field, ingested, first, last])?;
    }
    Ok(())
}
