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
        let mut ids = vec![id];
        let result = async {
            let mut events: Vec<Value> = serde_json::from_str(&raw)?;
            // Viewer traffic can enqueue one record per request. Coalesce adjacent
            // batches of the same stream instead of limiting it to one per tick.
            // Retain row IDs for acknowledgement: concurrent appends are never deleted.
            {
                let db = store.lock()?;
                let mut query = db.prepare("SELECT id,events,available,recreate_destination,create_stream
                    FROM native_log_deliveries WHERE account=?1 AND region=?2 AND log_group=?3 AND log_stream=?4 AND id>?5
                    ORDER BY id LIMIT 9999")?;
                let mut rows = query.query(params![ctx.account, ctx.region, group, stream, id])?;
                let footprint = |events: &[Value]| events.iter().map(|e| e["message"].as_str().unwrap_or_default().len() + 26).sum::<usize>();
                // Do not let a later malformed/future batch prevent an earlier
                // valid batch from being acknowledged, or repeatedly replay it.
                let mergeable = |events: &[Value]| !events.is_empty() && events.iter().all(|e|
                    e["message"].as_str().is_some_and(|message| !message.is_empty())
                    && e["timestamp"].as_i64().is_some_and(|time| (now - 14 * 86_400_000..=now + 7_200_000).contains(&time)));
                let can_merge = mergeable(&events);
                let mut size = footprint(&events);
                let mut first = events.iter().filter_map(|e| e["timestamp"].as_i64()).min().unwrap_or(now);
                let mut last = events.iter().filter_map(|e| e["timestamp"].as_i64()).max().unwrap_or(now);
                while let Some(row) = rows.next()? {
                    if !can_merge || row.get::<_, i64>(2)? > now || row.get::<_, bool>(3)? != recreate_destination || row.get::<_, bool>(4)? != create_stream {
                        break;
                    }
                    let raw: String = row.get(1)?;
                    let Ok(next) = serde_json::from_str::<Vec<Value>>(&raw) else { break };
                    if !mergeable(&next) { break; }
                    let next_size = footprint(&next);
                    let begin = next.iter().filter_map(|e| e["timestamp"].as_i64()).min().unwrap_or(first).min(first);
                    let end = next.iter().filter_map(|e| e["timestamp"].as_i64()).max().unwrap_or(last).max(last);
                    if events.len() + next.len() > 10000 || size + next_size > 1_048_576 || end.saturating_sub(begin) > 86_400_000 {
                        break;
                    }
                    first = begin;
                    last = end;
                    size += next_size;
                    ids.push(row.get::<_, i64>(0)?);
                    events.extend(next);
                }
            }
            events.sort_by_key(|event| event["timestamp"].as_i64());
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
                let db = store.lock()?;
                let tx = db.unchecked_transaction()?;
                for id in ids {
                    tx.execute(
                        "DELETE FROM native_log_deliveries WHERE id=?1 AND log_group=?2",
                        params![id, group],
                    )?;
                }
                tx.commit()?;
            }
            Err(error) => {
                let delay = (1_i64 << attempts.min(5)) * 1000;
                let db = store.lock()?;
                let tx = db.unchecked_transaction()?;
                for id in ids {
                    tx.execute(
                        "UPDATE native_log_deliveries SET attempts=attempts+1,available=?2 WHERE id=?1 AND log_group=?3",
                        params![id, chrono::Utc::now().timestamp_millis() + delay, group],
                    )?;
                }
                tx.commit()?;
                tracing::warn!(%error, %group, %stream, "Independent native log delivery will retry");
            }
        }
    }
    Ok(())
}
