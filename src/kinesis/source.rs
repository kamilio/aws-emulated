//! Stable service-reader bindings. Public shard iterators remain unchanged.
use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};

/// Private local IPC used by separately running Firehose readers. The source
/// identity survives restarts and cannot bind to another database or replacement
/// stream, even when its name, numeric ID and creation timestamp coincide.
pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    handle_prepared(store, ctx, action, input, None)
}
fn handle_prepared(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    prepared: Option<&encryption::Decryption>,
) -> Result<Value, Error> {
    if !input.is_object() {
        return Err(invalid("Expected an object"));
    }
    if !matches!(action, "GetSource" | "ReadSource") {
        return Err(Error::unsupported(action));
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let stream = load(&tx, ctx, input)?;
    if stream.doc["StreamStatus"] != "ACTIVE" {
        return Err(Error::new(
            "ResourceInUseException",
            "Kinesis source must be active",
        ));
    }
    let result = if action == "GetSource" {
        tx.execute(
            "INSERT OR IGNORE INTO kinesis_source_identities(stream,identity) VALUES(?1,?2)",
            params![stream.id, uuid::Uuid::new_v4().to_string()],
        )?;
        let identity: String = tx.query_row(
            "SELECT identity FROM kinesis_source_identities WHERE stream=?1",
            [stream.id],
            |r| r.get(0),
        )?;
        let after: i64 = tx.query_row(
            "SELECT coalesce(max(seq),0) FROM kinesis_records WHERE stream=?1",
            [stream.id],
            |r| r.get(0),
        )?;
        json!({"Source":identity,"AfterSequenceNumber":after.to_string(),"DeliveryStartTimestamp":now()})
    } else {
        let identity = required(input, "Source")?;
        let matches: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM kinesis_source_identities WHERE stream=?1 AND identity=?2)", params![stream.id,identity], |r| r.get(0))?;
        if !matches {
            return Err(Error::new(
                "ResourceNotFoundException",
                "Kinesis source was deleted or replaced",
            ));
        }
        let after = required(input, "AfterSequenceNumber")?
            .parse::<i64>()
            .ok()
            .filter(|v| *v >= 0)
            .ok_or_else(|| invalid("Invalid source checkpoint"))?;
        let records: Vec<_> = records_prepared(&tx, ctx, stream.id, after, prepared)?.into_iter().map(|(seq,data,arrival)|
            json!({"SequenceNumber":seq.to_string(),"Data":STANDARD.encode(data),"ApproximateArrivalTimestamp":arrival})).collect();
        json!({"Source":identity,"Records":records})
    };
    tx.commit()?;
    Ok(result)
}

// Shared by colocated and independent readers: the same retained records,
// decryption, ordering, and page boundaries, including all descendant shards.
pub(crate) fn records_prepared(
    db: &Connection,
    ctx: &Context,
    source: i64,
    after: i64,
    prepared: Option<&encryption::Decryption>,
) -> Result<Vec<(i64, Vec<u8>, f64)>, Error> {
    let source_info: Option<(f64,String)> = db.query_row(
        "SELECT json_extract(document,'$.RetentionPeriodHours'),json_extract(document,'$.StreamARN') FROM kinesis_streams WHERE id=?1 AND account=?2 AND region=?3",
        params![source,ctx.account,ctx.region], |r| Ok((r.get(0)?,r.get(1)?)),
    ).optional()?;
    let (retention, arn) = source_info.ok_or_else(|| {
        Error::new(
            "ResourceNotFoundException",
            "Kinesis source was deleted or replaced",
        )
    })?;
    let mut stmt = db.prepare("SELECT seq,data,arrival,shard,partition_key,kms_key FROM kinesis_records WHERE stream=?1 AND seq>?2 AND arrival>=?3 ORDER BY seq LIMIT 1000")?;
    let mut rows = stmt.query(params![source, after, now() - retention * 3600.0])?;
    let mut result = Vec::new();
    let mut size = 0;
    while let Some(row) = rows.next()? {
        let seq: i64 = row.get(0)?;
        let data = encryption::decrypt_prepared(
            db,
            ctx,
            &arn,
            &row.get::<_, String>(3)?,
            seq,
            &row.get::<_, String>(4)?,
            row.get(1)?,
            row.get::<_, Option<String>>(5)?.as_deref(),
            prepared,
        )?;
        if size > 0 && size + data.len() > 10 * 1024 * 1024 {
            break;
        }
        size += data.len();
        result.push((seq, data, row.get(2)?));
    }
    Ok(result)
}

#[cfg(feature = "discovery")]
pub async fn handle_discovered(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    if action != "ReadSource" {
        return handle(store, ctx, action, input);
    }
    let source = {
        let db = store.lock()?;
        let stream = load(&db, ctx, input)?;
        let matches:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM kinesis_source_identities WHERE stream=?1 AND identity=?2)",params![stream.id,required(input,"Source")?],|r|r.get(0))?;
        if !matches {
            return Err(Error::new(
                "ResourceNotFoundException",
                "Kinesis source was deleted or replaced",
            ));
        }
        stream.id
    };
    let after = required(input, "AfterSequenceNumber")?
        .parse::<i64>()
        .ok()
        .filter(|v| *v >= 0)
        .ok_or_else(|| invalid("Invalid source checkpoint"))?;
    let prepared = discovered::prepare_decryption(
        store,
        ctx,
        source,
        None,
        after,
        None,
        after,
        &[],
        1000,
        10 * 1024 * 1024,
        services,
    )
    .await?;
    handle_prepared(store, ctx, action, input, Some(&prepared))
}
