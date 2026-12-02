use super::{Context, Error, invalid, json, now, params};
use crate::{Store, discovery::Discovery};
use base64::{Engine, engine::general_purpose::STANDARD};

/// Deliver remotely bound metric records. Run one worker per store.
/// Firehose acceptance followed by a lost acknowledgement can replay a record.
pub async fn deliver(store: &Store, services: Option<&Discovery>) -> Result<usize, Error> {
    let Some(services) = services else {
        return Ok(0);
    };
    let rows = {
        let db = store.lock()?;
        let mut statement = db.prepare("SELECT r.id,r.account,r.region,r.target,r.payload,r.attempts,r.name FROM cloudwatch_stream_records r WHERE r.id IN (
            SELECT candidate.id FROM cloudwatch_metric_streams s JOIN cloudwatch_stream_records candidate ON candidate.id IN (
                SELECT queued.id FROM cloudwatch_stream_records queued WHERE queued.account=s.account AND queued.region=s.region AND queued.name=s.name AND queued.remote_firehose=1 AND queued.available<=?1 AND NOT EXISTS(
                    SELECT 1 FROM cloudwatch_stream_records older WHERE older.remote_firehose=1 AND older.account=queued.account AND older.region=queued.region AND older.name=queued.name AND older.target=queued.target AND older.id<queued.id AND older.available>?1
                ) ORDER BY queued.id LIMIT 100
            ) WHERE json_extract(s.document,'$.State')='running' ORDER BY candidate.id LIMIT 100
        ) ORDER BY r.id")?;
        statement
            .query_map([now()], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, Vec<u8>>(4)?,
                    r.get::<_, u32>(5)?,
                    r.get::<_, String>(6)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    let mut count = 0;
    let mut blocked = std::collections::BTreeSet::new();
    for (id, account, region, target, payload, attempts, name) in rows {
        if blocked.contains(&(
            account.clone(),
            region.clone(),
            name.clone(),
            target.clone(),
        )) {
            continue;
        }
        // Earlier network calls may have allowed a caller to stop or delete this stream.
        if !store.lock()?.query_row("SELECT EXISTS(SELECT 1 FROM cloudwatch_stream_records r JOIN cloudwatch_metric_streams s ON s.account=r.account AND s.region=r.region AND s.name=r.name WHERE r.id=?1 AND json_extract(s.document,'$.State')='running')", [id], |r|r.get::<_,bool>(0))? {
            continue;
        }
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let prefix = format!(
            "arn:{}:firehose:{}:{}:deliverystream/",
            ctx.partition(),
            ctx.region,
            ctx.account
        );
        let result = match target.strip_prefix(&prefix).filter(|name| !name.is_empty()) {
            Some(name) => services
                .json(
                    &ctx,
                    "firehose",
                    "Firehose_20150804.PutRecord",
                    &json!({"DeliveryStreamName":name,"Record":{"Data":STANDARD.encode(payload)}}),
                )
                .await
                .map(|_| ()),
            None => Err(invalid(
                "Firehose target must belong to this account and region",
            )),
        };
        let db = store.lock()?;
        let result = result.and_then(|()| {
            db.execute("DELETE FROM cloudwatch_stream_records WHERE id=?1", [id])?;
            Ok(())
        });
        match result {
            Ok(()) => count += 1,
            Err(error) => {
                blocked.insert((ctx.account, ctx.region, name, target));
                db.execute("UPDATE cloudwatch_stream_records SET attempts=?2,available=?3,last_error=?4 WHERE id=?1",
                    params![id,attempts.saturating_add(1),now()+((1_u64<<attempts.min(6)).min(60)) as f64,error.to_string()])?;
            }
        }
    }
    Ok(count)
}
