use super::*;
use crate::discovery::Discovery;

/// Keep a scope's batch identity until every action is acknowledged. Otherwise
/// retries could apply a step twice or lose arbitration between competing policies.
pub(super) async fn deliver(
    store: &Store,
    services: &Discovery,
    application: bool,
) -> Result<usize, Error> {
    let column = if application {
        "remote_applicationautoscaling"
    } else {
        "remote_autoscaling"
    };
    let scopes = {
        let db = store.lock()?;
        let mut stmt = db.prepare(&format!("SELECT DISTINCT account,region,scaling_group FROM cloudwatch_alarm_actions WHERE {column}=1 AND available<=?1 ORDER BY account,region,scaling_group LIMIT 100"))?;
        stmt.query_map([now()], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    let mut count = 0;
    for (account, region, group) in scopes {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let (batch, rows) = {
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            let existing: Option<String> = tx.query_row(&format!("SELECT scaling_batch FROM cloudwatch_alarm_actions WHERE {column}=1 AND account=?1 AND region=?2 AND scaling_group=?3 AND scaling_batch IS NOT NULL ORDER BY id LIMIT 1"),params![ctx.account,ctx.region,group],|r|r.get(0)).optional()?;
            let new_batch = existing.is_none();
            let batch = existing.unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
            if new_batch {
                tx.execute(&format!("UPDATE cloudwatch_alarm_actions SET scaling_batch=?3 WHERE id IN (SELECT id FROM cloudwatch_alarm_actions WHERE {column}=1 AND account=?1 AND region=?2 AND scaling_group=?5 AND available<=?4 AND scaling_batch IS NULL ORDER BY id LIMIT 100)"),params![ctx.account,ctx.region,batch,now(),group])?;
            }
            let rows = {
                let mut stmt = tx.prepare(&format!("SELECT id,name,target,message,event_id,attempts,last_error FROM cloudwatch_alarm_actions WHERE {column}=1 AND account=?1 AND region=?2 AND scaling_batch=?3 AND available<=?4 ORDER BY id"))?;
                stmt.query_map(params![ctx.account, ctx.region, batch, now()], |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, String>(4)?,
                        r.get::<_, u32>(5)?,
                        r.get::<_, Option<String>>(6)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?
            };
            tx.commit()?;
            (batch, rows)
        };
        if rows.is_empty() {
            continue;
        }
        let actions = rows.iter().map(|(_,_,target,message,event,_,_)| {
            Ok::<_,Error>(json!({"Id":event,"PolicyARN":target,"Event":serde_json::from_str::<Value>(message)?}))
        }).collect::<Result<Vec<_>,_>>()?;
        let response = services
            .json(
                &ctx,
                if application {
                    "application-autoscaling"
                } else {
                    "autoscaling"
                },
                if application {
                    "AwsEmulatedApplicationAutoScaling.ExecuteAlarmActions"
                } else {
                    "AwsEmulatedAutoScaling.ExecuteAlarmActions"
                },
                &json!({"BatchId":batch,"Actions":actions}),
            )
            .await;
        let response = response.and_then(|response| {
            let results = response["Results"]
                .as_array()
                .filter(|v| v.len() == rows.len())
                .ok_or_else(|| Error::internal("Invalid Auto Scaling acknowledgement"))?;
            let mut by_id = BTreeMap::new();
            for value in results {
                let id = required(value, "Id")?;
                if !rows.iter().any(|r| r.4 == id)
                    || by_id.insert(id.to_owned(), value.clone()).is_some()
                    || (value.get("Error").is_some()
                        && (value["Error"]["Code"].as_str().is_none()
                            || value["Error"]["Message"].as_str().is_none()))
                {
                    return Err(Error::internal("Invalid Auto Scaling acknowledgement"));
                }
            }
            Ok(by_id)
        });
        let unreachable = response.is_err();
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        for (id, name, target, _, event, attempts, previous_error) in rows {
            if !tx.query_row("SELECT EXISTS(SELECT 1 FROM cloudwatch_alarm_actions WHERE id=?1 AND scaling_batch=?2)",params![id,batch],|r|r.get::<_,bool>(0))? { continue; }
            let error = match &response {
                Err(error) => Some(error.to_string()),
                Ok(results) => results[&event].get("Error").map(|e| {
                    format!(
                        "{}: {}",
                        e["Code"].as_str().unwrap_or_default(),
                        e["Message"].as_str().unwrap_or_default()
                    )
                }),
            };
            if let Some(message) = error {
                if previous_error.as_deref() != Some(&message) {
                    history_typed(
                        &tx,
                        &ctx,
                        &name,
                        "Action",
                        &format!("Failed to execute action {target}"),
                        json!({"version":"1.0","actionState":"Failed","notificationResource":target,"error":message}),
                        "MetricAlarm",
                    )?;
                }
                tx.execute("UPDATE cloudwatch_alarm_actions SET attempts=?2,available=?3,last_error=?4 WHERE id=?1",params![id,attempts.saturating_add(1),now()+((1_u64<<attempts.min(6)).min(60)) as f64,message])?;
            } else {
                tx.execute("DELETE FROM cloudwatch_alarm_actions WHERE id=?1", [id])?;
                history_typed(
                    &tx,
                    &ctx,
                    &name,
                    "Action",
                    &format!("Successfully executed action {target}"),
                    json!({"version":"1.0","actionState":"Succeeded","notificationResource":target}),
                    "MetricAlarm",
                )?;
                count += 1;
            }
        }
        tx.commit()?;
        // Every group uses the same discovered endpoint. A stalled destination
        // must not delay unrelated SNS notifications by one timeout per group.
        if unreachable {
            break;
        }
    }
    Ok(count)
}
