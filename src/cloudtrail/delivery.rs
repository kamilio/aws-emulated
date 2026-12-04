use super::*;

/// Deliver bounded persisted batches. Local writes and acknowledgements share a transaction.
pub async fn deliver(store: &Store, services: Option<&Discovery>) -> Result<usize, Error> {
    #[cfg(feature = "s3")]
    crate::cloudtrail_capture::configure(store, None)?;
    let rows = {
        let db = store.lock()?;
        let mut stmt=db.prepare("SELECT id,trail,account,region,destination,owner,key,body,attempts,event_region FROM cloudtrail_deliveries WHERE retry_at<=?1 ORDER BY retry_at,rowid LIMIT 100")?;
        stmt.query_map([now()], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, String>(5)?,
                r.get::<_, String>(6)?,
                r.get::<_, Vec<u8>>(7)?,
                r.get::<_, u32>(8)?,
                r.get::<_, String>(9)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    let mut count = 0;
    for (id, trail, account, region, raw, owner, key, body, attempts, event_region) in rows {
        let destination: Value = serde_json::from_str(&raw)?;
        let ctx = context(&account, &region);
        let bucket = destination["S3BucketName"].as_str().expect("bucket");
        let kms = destination["KmsKeyId"].as_str();
        let result: Result<bool, Error> = async {
            if owner == "local" {
                #[cfg(feature = "s3")]
                {
                    let prepared = if let Some(services) = services {
                        Some(
                            crate::s3::prepare_delivery_object(
                                store,
                                services,
                                &ctx,
                                bucket,
                                &key,
                                Some("gzip"),
                                kms,
                            )
                            .await?,
                        )
                    } else {
                        None
                    };
                    let mut db = store.lock()?;
                    let tx = db.transaction()?;
                    if !tx.query_row(
                        "SELECT EXISTS(SELECT 1 FROM cloudtrail_deliveries WHERE id=?1)",
                        [&id],
                        |r| r.get::<_, bool>(0),
                    )? {
                        return Ok(false);
                    }
                    crate::s3::put_delivery_object(
                        &tx,
                        &ctx,
                        bucket,
                        &key,
                        &body,
                        Some("gzip"),
                        kms,
                        prepared.as_ref(),
                    )?;
                    acknowledge(&tx, &id, &trail)?;
                    let event_ctx = context(&account, &event_region);
                    let event = crate::cloudtrail_capture::s3_event(
                        &event_ctx,
                        "PutObject",
                        false,
                        bucket,
                        Some(&key),
                        "cloudtrail.amazonaws.com",
                        None,
                    );
                    crate::cloudtrail_capture::persist(&tx, &event_ctx, &event)?;
                    tx.commit()?;
                    return Ok(true);
                }
                #[cfg(not(feature = "s3"))]
                return Err(Error::new(
                    "ServiceDisabled",
                    "The trail requires its saved local S3 owner",
                ));
            }
            let services = services
                .ok_or_else(|| Error::new("ServiceDisabled", "S3 discovery is unavailable"))?;
            services
                .s3_object_typed(
                    &ctx,
                    bucket,
                    &key,
                    body,
                    Some("gzip"),
                    kms,
                    "application/x-gzip",
                    Some(&event_region),
                )
                .await?;
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            acknowledge(&tx, &id, &trail)?;
            tx.commit()?;
            Ok(true)
        }
        .await;
        match result {
            Ok(delivered) => count += usize::from(delivered),
            Err(error) => {
                let mut db = store.lock()?;
                let tx = db.transaction()?;
                tx.execute(
                    "UPDATE cloudtrail_deliveries SET attempts=attempts+1,retry_at=?2 WHERE id=?1",
                    params![id, now() + (1_u64 << attempts.min(6)).min(60) as f64],
                )?;
                tx.execute("UPDATE cloudtrail_trails SET status=json_set(status,'$.LatestDeliveryError',?2) WHERE id=?1",params![trail,format!("{}: {}",error.code,error.message)])?;
                tx.commit()?;
            }
        }
    }
    Ok(count)
}
fn acknowledge(db: &Connection, id: &str, trail: &str) -> Result<(), Error> {
    db.execute("DELETE FROM cloudtrail_deliveries WHERE id=?1", [id])?;
    db.execute("UPDATE cloudtrail_trails SET status=json_set(status,'$.LatestDeliveryTime',?2,'$.LatestDeliveryError','') WHERE id=?1",params![trail,now()])?;
    Ok(())
}
