use super::*;

async fn call(app: &App, ctx: &Context, action: &str, arn: &str) -> Result<Value, Error> {
    app.services
        .as_ref()
        .ok_or_else(|| Error::unsupported("Policy alarms require discovered CloudWatch"))?
        .json(
            ctx,
            "cloudwatch",
            &format!("AwsEmulatedCloudWatch.{action}"),
            &json!({"PolicyARN":arn}),
        )
        .await
}

pub(super) async fn describe(
    app: &App,
    ctx: &Context,
    mut response: Value,
) -> Result<Value, Error> {
    for policy in response["ScalingPolicies"]
        .as_array_mut()
        .into_iter()
        .flatten()
    {
        let arn = required(policy, "PolicyARN")?.to_owned();
        let remote = app.store.lock()?.query_row("SELECT remote_cloudwatch FROM autoscaling_policies WHERE account=?1 AND region=?2 AND arn=?3",params![ctx.account,ctx.region,arn],|r|r.get::<_,bool>(0)).optional()?.unwrap_or(false);
        if remote {
            let found = call(app, ctx, "GetAutoScalingPolicyAlarms", &arn).await?;
            if !found["Alarms"].is_array() {
                return Err(Error::internal("Invalid CloudWatch policy alarm response"));
            }
            policy["Alarms"] = found["Alarms"].clone();
        }
    }
    Ok(response)
}

async fn cleanup(app: &App) -> Result<(), Error> {
    let Some(_) = &app.services else {
        return Ok(());
    };
    let rows = {
        let db = app.store.lock()?;
        let mut stmt = db.prepare("SELECT account,region,policy FROM autoscaling_alarm_cleanup ORDER BY account,region,policy LIMIT 100")?;
        stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for (account, region, arn) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: app.endpoint.clone(),
            identity: None,
            access_key: String::new(),
        };
        call(app, &ctx, "DeleteAutoScalingPolicyActions", &arn).await?;
        app.store.lock()?.execute(
            "DELETE FROM autoscaling_alarm_cleanup WHERE account=?1 AND region=?2 AND policy=?3",
            params![ctx.account, ctx.region, arn],
        )?;
    }
    Ok(())
}

pub(crate) async fn monitor(app: std::sync::Weak<App>) {
    let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        interval.tick().await;
        let Some(app) = app.upgrade() else {
            return;
        };
        if let Err(error) = cleanup(&app).await {
            tracing::warn!(%error,"Auto Scaling policy alarm cleanup will retry");
        }
    }
}
