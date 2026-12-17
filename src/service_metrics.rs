//! Transactional service metrics, delivered to the original CloudWatch owner.
use crate::{Context, Error, Store};
use rusqlite::{Connection, params};
use serde_json::Value;
#[cfg(feature = "discovery")]
use serde_json::json;

pub fn enqueue(db: &Connection, ctx: &Context, document: &Value) -> Result<(), Error> {
    let namespace = document["Namespace"]
        .as_str()
        .ok_or_else(|| Error::new("InvalidParameterValue", "Service metric namespace required"))?;
    db.execute("INSERT OR IGNORE INTO service_metric_owners(account,region,namespace,remote) VALUES(?1,?2,?3,NOT EXISTS(SELECT 1 FROM sqlite_master WHERE name='cloudwatch_metrics' AND type='table'))", params![ctx.account,ctx.region,namespace])?;
    db.execute("INSERT INTO service_metric_pending(id,account,region,document,remote) SELECT ?1,account,region,?4,remote FROM service_metric_owners WHERE account=?2 AND region=?3 AND namespace=?5",params![uuid::Uuid::new_v4().to_string(),ctx.account,ctx.region,document.to_string(),namespace])?;
    Ok(())
}

/// Run one delivery worker per store. Remote batches deduplicate lost acknowledgements.
pub async fn deliver(
    store: &Store,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<usize, Error> {
    let clock = chrono::Utc::now().timestamp() as f64;
    let rows = {
        let db = store.lock()?;
        let mut stmt = db.prepare("SELECT id,account,region,document,remote,attempts FROM service_metric_pending WHERE available<=?1 ORDER BY rowid LIMIT 100")?;
        stmt.query_map([clock], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, bool>(4)?,
                r.get::<_, u32>(5)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    let mut delivered = 0;
    for (id, account, region, raw, remote, attempts) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let document: Value = serde_json::from_str(&raw)?;
        // CloudWatch rejects observations older than two weeks.
        if document["MetricData"][0]["Timestamp"]
            .as_f64()
            .is_some_and(|time| time < clock - 14.0 * 86400.0)
        {
            store
                .lock()?
                .execute("DELETE FROM service_metric_pending WHERE id=?1", [&id])?;
            continue;
        }
        let result: Result<(), Error> = async {
            if remote {
                #[cfg(feature = "discovery")]
                if let Some(services) = services {
                    services
                        .json(
                            &ctx,
                            "cloudwatch",
                            "AwsEmulatedCloudWatch.PublishMetricBatch",
                            &json!({"Id":id,"Metrics":document}),
                        )
                        .await?;
                    store
                        .lock()?
                        .execute("DELETE FROM service_metric_pending WHERE id=?1", [&id])?;
                    return Ok(());
                }
            } else {
                #[cfg(feature = "cloudwatch")]
                {
                    let mut db = store.lock()?;
                    let tx = db.transaction()?;
                    crate::cloudwatch::put(&tx, &ctx, &document)?;
                    tx.execute("DELETE FROM service_metric_pending WHERE id=?1", [&id])?;
                    tx.commit()?;
                    return Ok(());
                }
            }
            let _ = (&ctx, &document);
            Err(Error::new(
                "ServiceDisabled",
                "CloudWatch metrics destination is unavailable",
            ))
        }
        .await;
        match result {
            Ok(()) => delivered += 1,
            Err(_) => {
                store.lock()?.execute("UPDATE service_metric_pending SET attempts=attempts+1,available=?2 WHERE id=?1",params![id,clock+(1_u64 << attempts.min(6)).min(60) as f64])?;
            }
        }
    }
    Ok(delivered)
}
