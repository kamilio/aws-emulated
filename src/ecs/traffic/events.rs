//! Pause-hook state notifications use a durable EventBridge delivery queue.
use super::*;

pub(super) fn emit(
    db: &Connection,
    ctx: &Context,
    service: &Value,
    stage: &str,
    hook: &Value,
) -> Result<(), Error> {
    let time = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    let expires = chrono::DateTime::from_timestamp_millis(
        (hook["expiresAt"].as_f64().expect("hook expiry") * 1000.0) as i64,
    )
    .ok_or_else(|| Error::internal("Invalid pause expiry"))?
    .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    let deployment = format!(
        "{}/{}",
        required(service, "serviceArn")?.replacen(":service/", ":service-deployment/", 1),
        required(&service["deployments"][0], "id")?.trim_start_matches("ecs-svc/")
    );
    let event = json!({"version":"0","id":uuid::Uuid::new_v4().to_string(),"source":"aws.ecs","detail-type":"ECS Hook State Change",
        "account":ctx.account,"region":ctx.region,"time":time,
        "detail":{"eventType":"INFO","eventName":format!("HOOK_{}", required(hook,"status")?),"hookId":hook["hookId"],"hookType":"PAUSE",
            "expiresAt":expires,"lifecycleStage":stage,"clusterArn":service["clusterArn"],"serviceArn":service["serviceArn"],"serviceDeploymentArn":deployment,"updatedAt":time}});
    db.execute(
        "INSERT INTO ecs_deployment_events(account,region,document,available) VALUES(?1,?2,?3,0)",
        params![ctx.account, ctx.region, event.to_string()],
    )?;
    Ok(())
}

pub(in crate::ecs) async fn deliver(tasks: &Tasks) -> Result<(), Error> {
    let rows = {
        let db = tasks.store.lock()?;
        let mut query = db.prepare("SELECT id,account,region,document,available FROM ecs_deployment_events ORDER BY id LIMIT 100")?;
        query
            .query_map([], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, f64>(4)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    for (id, account, region, document, available) in rows {
        if available > now() {
            break;
        }
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            access_key: String::new(),
            identity: None,
        };
        let event: Value = serde_json::from_str(&document)?;
        #[cfg(feature = "eventbridge")]
        {
            let mut db = tasks.store.lock()?;
            let tx = db.transaction()?;
            crate::eventbridge::route(&tx, &ctx, "default", &event, false, 0)?;
            tx.execute("DELETE FROM ecs_deployment_events WHERE id=?1", [id])?;
            tx.commit()?;
            continue;
        }
        #[cfg(all(not(feature = "eventbridge"), feature = "discovery"))]
        {
            let Some(services) = tasks.discovered.as_ref() else {
                return Ok(());
            };
            if services.endpoint("events").is_err() {
                return Ok(());
            }
            match services
                .json(&ctx, "events", "AwsEmulatedEvents.PutEcsHookEvent", &event)
                .await
            {
                Ok(_) => {
                    tasks
                        .store
                        .lock()?
                        .execute("DELETE FROM ecs_deployment_events WHERE id=?1", [id])?;
                }
                Err(error) => {
                    tasks.store.lock()?.execute(
                        "UPDATE ecs_deployment_events SET available=?1 WHERE id=?2",
                        params![now() + 1.0, id],
                    )?;
                    tracing::warn!(%error,"ECS hook notification will retry");
                    break;
                }
            }
        }
        #[cfg(not(any(feature = "eventbridge", feature = "discovery")))]
        {
            let _ = (id, ctx, event);
            return Ok(());
        }
    }
    Ok(())
}
