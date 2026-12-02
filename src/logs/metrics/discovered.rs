use super::*;
use crate::discovery::Discovery;

/// Publish immutable samples to a separate CloudWatch database without double counting retries.
pub async fn publish(store: &Store, services: Option<&Discovery>) -> Result<usize, Error> {
    #[cfg(feature = "cloudwatch")]
    super::super::publish_metrics(store)?;
    let Some(services) = services else {
        return Ok(0);
    };
    let rows = {
        let db = store.lock()?;
        let mut stmt = db.prepare("SELECT p.id,p.account,p.region,p.document,p.remote_sample,p.attempts FROM logs_metric_pending p WHERE p.remote_sample IS NOT NULL AND p.available<=?1 AND NOT EXISTS(SELECT 1 FROM logs_metric_pending older WHERE older.remote_sample IS NOT NULL AND older.account=p.account AND older.region=p.region AND older.id<p.id AND older.available>?1) ORDER BY p.id LIMIT 100")?;
        stmt.query_map([now()], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, i64>(5)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    let mut blocked = std::collections::BTreeSet::new();
    let mut count = 0;
    for (id, account, region, raw, sample, attempts) in rows {
        if blocked.contains(&(account.clone(), region.clone())) {
            continue;
        }
        if !store.lock()?.query_row(
            "SELECT EXISTS(SELECT 1 FROM logs_metric_pending WHERE id=?1)",
            [id],
            |r| r.get::<_, bool>(0),
        )? {
            continue;
        }
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let datum: Value = serde_json::from_str(&raw)?;
        let result = services
            .json(
                &ctx,
                "cloudwatch",
                "AwsEmulatedCloudWatch.PublishLogSample",
                &json!({"SampleId":sample,"Datum":datum}),
            )
            .await;
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let result = result.and_then(|_| {
            tx.execute(
                "UPDATE logs_metric_windows SET pending_id=NULL WHERE pending_id=?1",
                [id],
            )?;
            tx.execute("DELETE FROM logs_metric_pending WHERE id=?1", [id])?;
            Ok(())
        });
        match result {
            Ok(()) => {
                tx.commit()?;
                count += 1;
            }
            Err(error) => {
                drop(tx);
                db.execute("UPDATE logs_metric_pending SET attempts=attempts+1,available=?2,last_error=?3 WHERE id=?1",params![id,now()+1000*(1_i64<<attempts.min(6)),error.to_string()])?;
                blocked.insert((ctx.account, ctx.region));
            }
        }
    }
    Ok(count)
}
