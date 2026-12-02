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

/// A pending update prevents scaling until CloudWatch commits both alarms and
/// its replay receipt. Lost replies retry the same token, including after restart.
pub(super) async fn update(app: &App, ctx: &Context, token: &str) -> Result<Value, Error> {
    let raw: Option<String> = app.store.lock()?.query_row("SELECT document FROM autoscaling_alarm_updates WHERE account=?1 AND region=?2 AND token=?3",params![ctx.account,ctx.region,token],|r|r.get(0)).optional()?;
    let raw =
        raw.ok_or_else(|| Error::new("ResourceContention", "Policy update is no longer pending"))?;
    let policy: Value = serde_json::from_str(&raw)?;
    let arn = required(&policy, "PolicyARN")?;
    let input = json!({"PolicyARN":arn,"UpdateId":token,"Alarms":aws_mock::autoscaling_policy::tracking::definitions(&policy)?});
    let response = app
        .services
        .as_ref()
        .ok_or_else(|| Error::unsupported("Policy alarms require discovered CloudWatch"))?
        .json(
            ctx,
            "cloudwatch",
            "AwsEmulatedCloudWatch.PutAutoScalingPolicyAlarms",
            &input,
        )
        .await?;
    if !response["Alarms"].is_array() && response.get("Error").is_none() {
        return Err(Error::internal("Invalid CloudWatch policy update response"));
    }
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    let pending: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM autoscaling_alarm_updates WHERE account=?1 AND region=?2 AND token=?3)",params![ctx.account,ctx.region,token],|r|r.get(0))?;
    if let Some(error) = response.get("Error") {
        let code = required(error, "Code")?;
        let error = Error::new(
            if code == "InvalidParameterValue" {
                "ValidationError"
            } else {
                code
            },
            required(error, "Message")?,
        );
        if pending {
            tx.execute(
                "DELETE FROM autoscaling_alarm_updates WHERE account=?1 AND region=?2 AND token=?3",
                params![ctx.account, ctx.region, token],
            )?;
            tx.commit()?;
        }
        return Err(error);
    }
    if !pending {
        // Another retry can have finalized this exact update while the RPC ran.
        let current: Option<String> = tx.query_row("SELECT document FROM autoscaling_policies WHERE account=?1 AND region=?2 AND arn=?3",params![ctx.account,ctx.region,arn],|r|r.get(0)).optional()?;
        if current.as_deref() == Some(&raw) {
            return Ok(json!({"PolicyARN":arn,"Alarms":response["Alarms"]}));
        }
        return Err(Error::new(
            "ResourceContention",
            "Policy changed during alarm update",
        ));
    }
    tx.execute("INSERT INTO autoscaling_policies(account,region,group_name,name,arn,document,remote_cloudwatch,cloudwatch_revision) VALUES(?1,?2,?3,?4,?5,?6,1,?7) ON CONFLICT(account,region,group_name,name) DO UPDATE SET document=excluded.document,remote_cloudwatch=1,cloudwatch_revision=excluded.cloudwatch_revision",params![ctx.account,ctx.region,required(&policy,"AutoScalingGroupName")?,required(&policy,"PolicyName")?,arn,raw,token])?;
    tx.execute(
        "DELETE FROM autoscaling_alarm_updates WHERE account=?1 AND region=?2 AND token=?3",
        params![ctx.account, ctx.region, token],
    )?;
    tx.commit()?;
    Ok(json!({"PolicyARN":arn,"Alarms":response["Alarms"]}))
}

async fn updates(app: &App) -> Result<(), Error> {
    if app.services.is_none() {
        return Ok(());
    }
    let rows = {
        let db = app.store.lock()?;
        let mut stmt=db.prepare("SELECT account,region,token FROM autoscaling_alarm_updates ORDER BY account,region,group_name LIMIT 100")?;
        stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for (account, region, token) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: app.endpoint.clone(),
            identity: None,
            access_key: String::new(),
        };
        update(app, &ctx, &token).await?;
    }
    Ok(())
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
        if let Err(error) = updates(&app).await {
            tracing::warn!(%error,"Auto Scaling policy alarm update will retry");
        }
        if let Err(error) = cleanup(&app).await {
            tracing::warn!(%error,"Auto Scaling policy alarm cleanup will retry");
        }
    }
}
