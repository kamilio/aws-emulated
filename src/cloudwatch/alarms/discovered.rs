use super::*;
use crate::discovery::Discovery;

/// Publish saved state transitions to independent SNS without holding a database lock.
pub async fn deliver(store: &Store, services: Option<&Discovery>) -> Result<usize, Error> {
    let Some(services) = services else {
        return Ok(0);
    };
    let rows = {
        let db = store.lock()?;
        let mut stmt = db.prepare("SELECT p.id,p.account,p.region,p.name,p.target,p.message,p.subject,p.attempts,p.last_error,p.event_id FROM cloudwatch_alarm_actions p WHERE p.remote_sns=1 AND p.available<=?1 AND NOT EXISTS(SELECT 1 FROM cloudwatch_alarm_actions older WHERE older.remote_sns=1 AND older.account=p.account AND older.region=p.region AND older.name=p.name AND older.target=p.target AND older.id<p.id) ORDER BY p.id LIMIT 100")?;
        stmt.query_map([now()], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, String>(5)?,
                r.get::<_, String>(6)?,
                r.get::<_, u32>(7)?,
                r.get::<_, Option<String>>(8)?,
                r.get::<_, String>(9)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    let (autoscaling, application) = tokio::try_join!(
        super::scaling::deliver(store, services, false),
        super::scaling::deliver(store, services, true),
    )?;
    let mut count = autoscaling + application;
    for (id, account, region, name, target, message, subject, attempts, previous_error, event) in
        rows
    {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let payload=serde_json::from_str::<Value>(&message)?;
        let alarm_type = composite::alarm_type(&payload);
        let action_kind=if payload.get("AlarmContributorId").is_some() {"AlarmContributorAction"}else{"Action"};
        let mut input = notification(&ctx, &name, &target, &message, &subject, event);
        input["ChainDepth"] = json!(0);
        let result = services
            .json(&ctx, "sns", "AwsEmulatedSns.PublishServiceEvent", &input)
            .await;
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        if !tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM cloudwatch_alarm_actions WHERE id=?1)",
            [id],
            |r| r.get::<_, bool>(0),
        )? {
            continue;
        }
        let result = result.and_then(|_| {
            tx.execute("DELETE FROM cloudwatch_alarm_actions WHERE id=?1", [id])?;
            history_typed(
                &tx,
                &ctx,
                &name,
                action_kind,
                &format!("Successfully executed action {target}"),
                contributor_history_data(&payload,json!({"version":"1.0","actionState":"Succeeded","notificationResource":target})),
                alarm_type,
            )?;
            Ok(())
        });
        match result {
            Ok(()) => {
                tx.commit()?;
                count += 1;
            }
            Err(error) => {
                drop(tx);
                let tx = db.transaction()?;
                let message = error.to_string();
                if previous_error.as_deref() != Some(&message) {
                    history_typed(
                        &tx,
                        &ctx,
                        &name,
                        action_kind,
                        &format!("Failed to execute action {target}"),
                        contributor_history_data(&payload,json!({"version":"1.0","actionState":"Failed","notificationResource":target,"error":message})),
                        alarm_type,
                    )?;
                }
                tx.execute("UPDATE cloudwatch_alarm_actions SET attempts=?2,available=?3,last_error=?4 WHERE id=?1",params![id,attempts.saturating_add(1),now()+((1_u64<<attempts.min(6)).min(60)) as f64,message])?;
                tx.commit()?;
            }
        }
    }
    Ok(count)
}
