use super::Discovery;
use crate::{Context, Error, Store};
use rusqlite::params;
use serde_json::{Value, json};

/// Deliver captured native output without holding the source database lock.
/// Call from one worker per Store. Lost acknowledgements can replay a batch.
pub async fn deliver(store: &Store, services: &Discovery) -> Result<(), Error> {
    let now = chrono::Utc::now().timestamp_millis();
    let batches = {
        let db = store.lock()?;
        // Preserve each stream's order while allowing other streams past a failed one.
        let mut query = db.prepare("SELECT id,account,region,log_group,log_stream,events,attempts,recreate_destination,create_stream
            FROM native_log_deliveries d WHERE available<=?1 AND NOT EXISTS(
                SELECT 1 FROM native_log_deliveries p WHERE p.account=d.account AND p.region=d.region
                AND p.log_group=d.log_group AND p.log_stream=d.log_stream AND p.id<d.id)
            ORDER BY id LIMIT 32")?;
        query
            .query_map([now], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, String>(5)?,
                    row.get::<_, u32>(6)?,
                    row.get::<_, bool>(7)?,
                    row.get::<_, bool>(8)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    for (id, account, region, group, stream, raw, attempts, recreate_destination, create_stream) in
        batches
    {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let result = async {
            let events: Value = serde_json::from_str(&raw)?;
            for (enabled, action, input) in [
                (recreate_destination, "CreateLogGroup", json!({"logGroupName":group})),
                (recreate_destination || create_stream, "CreateLogStream", json!({"logGroupName":group,"logStreamName":stream})),
            ] {
                if enabled && let Err(error) = services.json(&ctx, "logs", &format!("Logs_20140328.{action}"), &input).await
                    && error.code != "ResourceAlreadyExistsException"
                {
                    return Err(error);
                }
            }
            let result = services.json(&ctx, "logs", "Logs_20140328.PutLogEvents",
                &json!({"logGroupName":group,"logStreamName":stream,"logEvents":events})).await?;
            if result["rejectedLogEventsInfo"]["tooNewLogEventStartIndex"].is_number() {
                return Err(Error::new("InvalidParameterException", "Native logs are ahead of the destination clock; delivery will retry"));
            }
            if result.get("rejectedLogEventsInfo").is_some() {
                tracing::warn!(%group, "Native logs outside the ingestion/retention window were discarded");
            }
            Ok::<_, Error>(())
        }.await;
        match result {
            Ok(()) => {
                // A concurrent monitoring update can retarget this saved batch.
                // An acknowledgement from the old group must not delete it.
                store.lock()?.execute(
                    "DELETE FROM native_log_deliveries WHERE id=?1 AND log_group=?2",
                    params![id, group],
                )?;
            }
            Err(error) => {
                let delay = (1_i64 << attempts.min(5)) * 1000;
                store.lock()?.execute(
                    "UPDATE native_log_deliveries SET attempts=attempts+1,available=?2 WHERE id=?1 AND log_group=?3",
                    params![id, chrono::Utc::now().timestamp_millis() + delay, group],
                )?;
                tracing::warn!(%error, %group, %stream, "Independent native log delivery will retry");
            }
        }
    }
    Ok(())
}
