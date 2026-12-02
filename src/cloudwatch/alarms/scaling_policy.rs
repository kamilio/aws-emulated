use super::*;

/// Reads and cleanup for policies owned by a separate Auto Scaling service.
pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let arn = required(input, "PolicyARN")?;
    let prefix = format!(
        "arn:{}:autoscaling:{}:{}:scalingPolicy:",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    if !arn.starts_with(&prefix)
        || !arn.contains(":autoScalingGroupName/")
        || !arn.contains(":policyName/")
    {
        return Err(invalid("Invalid scoped Auto Scaling policy ARN"));
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    if action == "DeleteAutoScalingPolicyActions" {
        super::tracking::remove(&tx, ctx, arn)?;
    }
    let rows = {
        let mut stmt = tx.prepare("SELECT name,document FROM cloudwatch_alarms WHERE account=?1 AND region=?2 AND remote_autoscaling=1 ORDER BY name")?;
        stmt.query_map(params![ctx.account, ctx.region], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    let mut alarms = Vec::new();
    for (name, raw) in rows {
        let mut alarm: Value = serde_json::from_str(&raw)?;
        let mut changed = false;
        for field in ["AlarmActions", "OKActions", "InsufficientDataActions"] {
            if let Some(actions) = alarm[field].as_array_mut() {
                if actions.iter().any(|v| v == arn) {
                    changed = true;
                }
                if action == "DeleteAutoScalingPolicyActions" {
                    actions.retain(|v| v != arn);
                }
            }
        }
        if changed {
            alarms.push(json!({"AlarmName":name,"AlarmARN":alarm["AlarmArn"]}));
            if action == "DeleteAutoScalingPolicyActions" {
                alarm["AlarmConfigurationUpdatedTimestamp"] = json!(now());
                save(&tx, ctx, &alarm)?;
            }
        }
    }
    if action == "DeleteAutoScalingPolicyActions" {
        tx.execute("DELETE FROM cloudwatch_alarm_actions WHERE remote_autoscaling=1 AND account=?1 AND region=?2 AND target=?3",params![ctx.account,ctx.region,arn])?;
    } else if action != "GetAutoScalingPolicyAlarms" {
        return Err(Error::unsupported("CloudWatch Auto Scaling operation"));
    }
    tx.commit()?;
    Ok(json!({"Alarms":alarms}))
}
