//! Capture commits locally; network delivery can outlive the source cluster.
use super::*;
use base64::Engine;
use std::io::Write;

pub(super) fn enqueue(
    db: &Connection,
    ctx: &Context,
    arn: &str,
    broker: usize,
    kind: &str,
    target: &str,
    bytes: &[u8],
) -> Result<(), Error> {
    let (key, data) = if kind == "s3" {
        let destination: Vec<String> = serde_json::from_str(target)?;
        let key = s3_key(ctx, arn, broker, &destination[1])?;
        let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        gzip.write_all(bytes).map_err(super::super::runtime_error)?;
        (key, gzip.finish().map_err(super::super::runtime_error)?)
    } else {
        (String::new(), bytes.to_vec())
    };
    db.execute("INSERT INTO msk_log_deliveries(cluster_arn,broker,kind,account,region,destination,object_key,data) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
        params![arn,broker as i64,kind,ctx.account,ctx.region,target,key,data])?;
    Ok(())
}

pub(crate) async fn monitor(app: std::sync::Weak<App>) {
    let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
    loop {
        interval.tick().await;
        let Some(app) = app.upgrade() else { break };
        if app.services.is_some()
            && let Err(error) = deliver(&app).await
        {
            tracing::warn!(%error, "MSK independent log delivery will retry");
        }
    }
}

async fn deliver(app: &App) -> Result<(), Error> {
    let services = app.services.as_ref().expect("discovery checked");
    let batches = {
        let db = app.store.lock()?;
        let mut query = db.prepare("SELECT id,account,region,kind,destination,object_key,data,attempts FROM msk_log_deliveries d WHERE available<=?1 AND NOT EXISTS(SELECT 1 FROM msk_log_deliveries p WHERE p.cluster_arn=d.cluster_arn AND p.broker=d.broker AND p.kind=d.kind AND p.destination=d.destination AND p.id<d.id) ORDER BY id LIMIT 32")?;
        query
            .query_map([chrono::Utc::now().timestamp_millis()], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, String>(5)?,
                    r.get::<_, Vec<u8>>(6)?,
                    r.get::<_, u32>(7)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    for (id, account, region, kind, target, key, data, attempts) in batches {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let result = async {
            if kind == "s3" {
                let destination: Vec<String> = serde_json::from_str(&target)?;
                services.s3_object(&ctx, &destination[0], &key, data, Some("gzip"), None).await?;
            } else {
                services.json(&ctx, "firehose", "AwsEmulatedFirehose.PutMskLogs",
                    &json!({"DeliveryStreamName":target,"Data":base64::engine::general_purpose::STANDARD.encode(data)})).await?;
            }
            Ok::<_,Error>(())
        }.await;
        // A failed local acknowledgement retries this batch without holding up
        // the other destinations selected for this pass.
        let result = result.and_then(|()| {
            app.store
                .lock()?
                .execute("DELETE FROM msk_log_deliveries WHERE id=?1", [id])?;
            Ok(())
        });
        match result {
            Ok(()) => {}
            Err(error) => {
                let delay = (1_i64 << attempts.min(5)) * 1000;
                app.store.lock()?.execute("UPDATE msk_log_deliveries SET attempts=attempts+1,available=?2,last_error=?3 WHERE id=?1", params![id,chrono::Utc::now().timestamp_millis()+delay,error.to_string()])?;
                tracing::warn!(%error,%kind,%target,"Independent MSK broker logs will retry");
            }
        }
    }
    Ok(())
}
