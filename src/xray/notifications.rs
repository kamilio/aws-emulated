use super::*;

pub(super) fn emit(db: &Connection, ctx: &Context, insight: &Value) -> Result<(), Error> {
    let mut detail = insight.clone();
    detail
        .as_object_mut()
        .expect("insight")
        .remove("Categories");
    detail["Category"] = json!("FAULT");
    let event = json!({"version":"0","id":uuid::Uuid::new_v4().to_string(),
        "detail-type":"AWS X-Ray Insight Update","source":"aws.xray","account":ctx.account,
        "region":ctx.region,"time":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis,true),
        "resources":[insight["GroupARN"]],"detail":detail});
    #[cfg(feature = "eventbridge")]
    crate::eventbridge::route(db, ctx, "default", &event, false, 0)?;
    #[cfg(not(feature = "eventbridge"))]
    db.execute(
        "INSERT INTO xray_notifications(account,region,insight,document) VALUES(?1,?2,?3,?4)",
        params![
            ctx.account,
            ctx.region,
            required(insight, "InsightId")?,
            event.to_string()
        ],
    )?;
    Ok(())
}

// Keep a stable event ID across retries and admit only the oldest update per incident.
#[cfg(feature = "discovery")]
pub async fn deliver_discovered(
    store: &Store,
    services: &crate::discovery::Discovery,
) -> Result<(), Error> {
    let rows = {
        let db = store.lock()?;
        let mut stmt = db.prepare_cached(
            "SELECT id,account,region,document,attempts FROM xray_notifications n
        WHERE available<=?1 AND NOT EXISTS(SELECT 1 FROM xray_notifications earlier
          WHERE earlier.insight=n.insight AND earlier.id<n.id)
        ORDER BY id LIMIT 100",
        )?;
        stmt.query_map([now()], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                Context {
                    account: row.get(1)?,
                    region: row.get(2)?,
                    endpoint: String::new(),
                    identity: None,
                    access_key: String::new(),
                },
                row.get::<_, String>(3)?,
                row.get::<_, u32>(4)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for (id, ctx, raw, attempts) in rows {
        let event = serde_json::from_str(&raw)?;
        match services
            .json(&ctx, "events", "AwsEmulatedEvents.PutXrayEvent", &event)
            .await
        {
            Ok(_) => {
                store
                    .lock()?
                    .execute("DELETE FROM xray_notifications WHERE id=?1", [id])?;
            }
            Err(error) => {
                tracing::debug!(%error,id,"Retrying X-Ray insight update");
                let delay = (1u32 << attempts.min(6)).min(60);
                store.lock()?.execute(
                    "UPDATE xray_notifications SET attempts=attempts+1,available=?2 WHERE id=?1",
                    params![id, now() + f64::from(delay)],
                )?;
            }
        }
    }
    Ok(())
}
