use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};

pub(super) fn schema(db: &Connection) -> Result<(), Error> {
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS resolver_firehose_batches(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            account TEXT NOT NULL, region TEXT NOT NULL, stream TEXT NOT NULL,
            message TEXT NOT NULL, retry_at INTEGER NOT NULL DEFAULT 0);
         CREATE INDEX IF NOT EXISTS resolver_firehose_partition
            ON resolver_firehose_batches(account,region,stream,retry_at,id);",
    )?;
    Ok(())
}

pub(super) fn enqueue(
    db: &Connection,
    ctx: &Context,
    arn: &str,
    event: &Value,
) -> Result<(), Error> {
    let stream = arn
        .split_once(":deliverystream/")
        .map(|(_, stream)| stream)
        .filter(|stream| !stream.is_empty())
        .ok_or_else(|| invalid("Invalid Firehose delivery stream ARN"))?;
    let message = format!("{}\n", serde_json::to_string(event)?);
    if message.len() > 1000 * 1024 {
        return Err(invalid("Resolver query log exceeds the Firehose record limit"));
    }
    db.execute(
        "INSERT INTO resolver_firehose_batches(account,region,stream,message) VALUES(?1,?2,?3,?4)",
        params![ctx.account, ctx.region, stream, message],
    )?;
    Ok(())
}

/// Acknowledge only accepted records. Interrupted requests may be delivered again.
pub async fn flush_firehose(store: &Store, services: &Discovery) -> Result<(), Error> {
    let now = chrono::Utc::now().timestamp();
    let partitions = {
        let db = store.lock()?;
        let mut stmt = db.prepare_cached(
            "SELECT DISTINCT account,region,stream FROM resolver_firehose_batches WHERE retry_at<=?1",
        )?;
        stmt.query_map([now], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for (account, region, stream) in partitions {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let rows = {
            let db = store.lock()?;
            let mut stmt = db.prepare_cached(
                "SELECT id,message FROM resolver_firehose_batches
                 WHERE account=?1 AND region=?2 AND stream=?3 AND retry_at<=?4 ORDER BY id LIMIT 500",
            )?;
            let mut rows = Vec::new();
            let mut size = 0;
            for row in stmt.query_map(params![ctx.account, ctx.region, stream, now], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
            })? {
                let row = row?;
                size += row.1.len();
                if size > 4 * 1024 * 1024 {
                    break;
                }
                rows.push(row);
            }
            rows
        };
        if rows.is_empty() {
            continue;
        }
        let records: Vec<_> = rows
            .iter()
            .map(|(_, message)| json!({"Data":STANDARD.encode(message.as_bytes())}))
            .collect();
        let response = services
            .json(
                &ctx,
                "firehose",
                "Firehose_20150804.PutRecordBatch",
                &json!({"DeliveryStreamName":stream,"Records":records}),
            )
            .await;
        if let Err(error) = &response {
            tracing::warn!(%error, %stream, "Resolver Firehose partition will retry");
        }
        let responses = response
            .as_ref()
            .ok()
            .and_then(|value| value["RequestResponses"].as_array())
            .filter(|responses| responses.len() == rows.len());
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        for (index, (id, _)) in rows.iter().enumerate() {
            let accepted = responses.is_some_and(|responses| {
                responses[index]["ErrorCode"].is_null()
                    && responses[index]["RecordId"]
                        .as_str()
                        .is_some_and(|id| !id.is_empty())
            });
            if accepted {
                tx.execute("DELETE FROM resolver_firehose_batches WHERE id=?1", [id])?;
            } else {
                tx.execute(
                    "UPDATE resolver_firehose_batches SET retry_at=?2 WHERE id=?1",
                    params![id, chrono::Utc::now().timestamp() + 5],
                )?;
            }
        }
        tx.commit()?;
    }
    Ok(())
}
