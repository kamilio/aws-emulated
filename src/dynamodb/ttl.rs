//! TTL settings and atomic item/stream expiration.
use super::*;

pub(super) fn handle(
    db: &Connection,
    table: &Table,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let previous: Option<String> = db
        .query_row(
            "SELECT attribute FROM dynamodb_ttl WHERE table_id=?1",
            [table.id],
            |r| r.get(0),
        )
        .optional()?;
    if action == "DescribeTimeToLive" {
        return Ok(json!({"TimeToLiveDescription":match previous {
            Some(attribute)=>json!({"TimeToLiveStatus":"ENABLED","AttributeName":attribute}),
            None=>json!({"TimeToLiveStatus":"DISABLED"})
        }}));
    }
    let spec = &input["TimeToLiveSpecification"];
    let enabled = spec["Enabled"]
        .as_bool()
        .ok_or_else(|| invalid("TimeToLiveSpecification.Enabled must be a boolean"))?;
    let attribute = required(spec, "AttributeName")?;
    if attribute.chars().count() > 255 {
        return Err(invalid("TTL attribute name must have 1 to 255 characters"));
    }
    if let Some(previous) = &previous {
        if previous != attribute {
            return Err(invalid(format!(
                "TimeToLive is enabled on {previous}; disable that attribute before changing it"
            )));
        }
        if enabled {
            return Err(invalid("TimeToLive is already enabled"));
        }
    } else if !enabled {
        return Err(invalid("TimeToLive is already disabled"));
    }
    if enabled {
        db.execute(
            "INSERT INTO dynamodb_ttl(table_id,attribute) VALUES(?1,?2)",
            params![table.id, attribute],
        )?;
    } else {
        db.execute("DELETE FROM dynamodb_ttl WHERE table_id=?1", [table.id])?;
    }
    Ok(json!({"TimeToLiveSpecification":{"Enabled":enabled,"AttributeName":attribute}}))
}

/// Expire up to 1,000 eligible items, committing each deletion and its stream event together.
/// The standalone server calls this every second. Embedded handlers also sweep on access;
/// library users can call it periodically to expire items without incoming requests.
pub fn expire(store: &Store) -> Result<usize, Error> {
    let at = chrono::Utc::now();
    let oldest = at
        .checked_sub_months(chrono::Months::new(60))
        .expect("five years before current time")
        .timestamp() as f64;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    // json_each treats attribute names literally, including dots, quotes and brackets.
    // Only typed numbers are eligible; timestamps over five years old are ignored.
    let mut stmt = tx.prepare(
        "SELECT t.id,t.description,t.tags,i.key,i.item
         FROM dynamodb_ttl ttl JOIN dynamodb_tables t ON t.id=ttl.table_id
         JOIN dynamodb_items i ON i.table_id=t.id JOIN json_each(i.item) a ON a.key=ttl.attribute
         WHERE json_type(a.value,'$.N')='text'
           AND CAST(json_extract(a.value,'$.N') AS REAL)>=?1
           AND CAST(json_extract(a.value,'$.N') AS REAL)<?2
         ORDER BY t.id,i.key LIMIT 1000",
    )?;
    let items = stmt
        .query_map(
            params![oldest, at.timestamp_millis() as f64 / 1000.0],
            |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                ))
            },
        )?
        .collect::<Result<Vec<_>, _>>()?;
    drop(stmt);
    for (id, description, tags, key, item) in &items {
        let table = Table {
            id: *id,
            description: serde_json::from_str(description)?,
            tags: serde_json::from_str(tags)?,
        };
        let item: Value = serde_json::from_str(item)?;
        streams::emit(&tx, &table, key, Some(&item), None, true)?;
        tx.execute(
            "DELETE FROM dynamodb_items WHERE table_id=?1 AND key=?2",
            params![id, key],
        )?;
    }
    pitr::finish(&tx)?;
    tx.commit()?;
    Ok(items.len())
}
