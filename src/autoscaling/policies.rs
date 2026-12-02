mod tracking;
use super::*;

fn number(input: &Value, key: &str) -> Result<f64, Error> {
    required(input, key)?
        .parse::<f64>()
        .ok()
        .filter(|v| v.is_finite())
        .ok_or_else(|| invalid(format!("Invalid {key}")))
}
fn steps(input: &Value, exact: bool) -> Result<Value, Error> {
    let rows = members(input, "StepAdjustments");
    if rows.is_empty() || rows.len() > 20 {
        return Err(invalid("StepAdjustments must contain 1 to 20 entries"));
    }
    let mut result = Vec::new();
    for row in rows {
        if row.as_object().is_none_or(|v| {
            v.keys().any(|k| {
                ![
                    "ScalingAdjustment",
                    "MetricIntervalLowerBound",
                    "MetricIntervalUpperBound",
                ]
                .contains(&k.as_str())
            })
        }) {
            return Err(invalid("Invalid StepAdjustment"));
        }
        required(&row, "ScalingAdjustment")?;
        let change = integer(
            &row,
            "ScalingAdjustment",
            0,
            if exact { 0 } else { i32::MIN as i64 },
        )?;
        if change > i32::MAX as i64 {
            return Err(invalid("Invalid ScalingAdjustment"));
        }
        let mut step = json!({"ScalingAdjustment":change});
        for key in ["MetricIntervalLowerBound", "MetricIntervalUpperBound"] {
            if row.get(key).is_some() {
                step[key] = json!(number(&row, key)?);
            }
        }
        let lower = step["MetricIntervalLowerBound"]
            .as_f64()
            .unwrap_or(f64::NEG_INFINITY);
        let upper = step["MetricIntervalUpperBound"]
            .as_f64()
            .unwrap_or(f64::INFINITY);
        if lower >= upper || (!lower.is_finite() && !upper.is_finite()) {
            return Err(invalid(
                "Each step requires an ordered interval and at least one finite bound",
            ));
        }
        result.push(step);
    }
    let lower = |s: &Value| {
        s["MetricIntervalLowerBound"]
            .as_f64()
            .unwrap_or(f64::NEG_INFINITY)
    };
    let upper = |s: &Value| {
        s["MetricIntervalUpperBound"]
            .as_f64()
            .unwrap_or(f64::INFINITY)
    };
    result.sort_by(|a, b| lower(a).total_cmp(&lower(b)));
    if result.windows(2).any(|p| upper(&p[0]) != lower(&p[1]))
        || (result.iter().any(|s| lower(s) < 0.0) && lower(&result[0]).is_finite())
        || (result.iter().any(|s| upper(s) > 0.0)
            && upper(result.last().expect("steps")).is_finite())
    {
        return Err(invalid(
            "Step intervals must not overlap or have gaps and must extend to infinity on their applicable side",
        ));
    }
    Ok(json!(result))
}

fn alarms(db: &Connection, ctx: &Context, arn: &str) -> Result<Value, Error> {
    if db.query_row("SELECT remote_cloudwatch FROM autoscaling_policies WHERE account=?1 AND region=?2 AND arn=?3",params![ctx.account,ctx.region,arn],|r|r.get::<_,bool>(0)).optional()?.unwrap_or(false) {
        return Ok(json!([]));
    }
    if !db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='cloudwatch_alarms')",
        [],
        |r| r.get::<_, bool>(0),
    )? {
        return Ok(json!([]));
    }
    let mut statement = db.prepare(
        "SELECT document FROM cloudwatch_alarms WHERE account=?1 AND region=?2 ORDER BY name",
    )?;
    let mut rows = Vec::new();
    for raw in statement.query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))? {
        let alarm: Value = serde_json::from_str(&raw?)?;
        if ["AlarmActions", "OKActions", "InsufficientDataActions"]
            .iter()
            .any(|key| {
                alarm[key]
                    .as_array()
                    .is_some_and(|v| v.iter().any(|v| v == arn))
            })
        {
            rows.push(json!({"AlarmName":alarm["AlarmName"],"AlarmARN":alarm["AlarmArn"]}));
        }
    }
    Ok(json!(rows))
}
fn remove_managed_alarms(db: &Connection, ctx: &Context, arn: &str) -> Result<(), Error> {
    if !db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='autoscaling_policy_alarms')",
        [],
        |r| r.get::<_, bool>(0),
    )? {
        return Ok(());
    }
    db.execute("INSERT INTO cloudwatch_alarm_history(account,region,name,timestamp,kind,summary,data) SELECT account,region,name,?4,'ConfigurationUpdate','Alarm deleted','{\"version\":\"1.0\",\"type\":\"Delete\"}' FROM autoscaling_policy_alarms WHERE account=?1 AND region=?2 AND policy=?3",params![ctx.account,ctx.region,arn,chrono::Utc::now().timestamp_millis() as f64 / 1000.0])?;
    db.execute("DELETE FROM cloudwatch_alarm_actions WHERE account=?1 AND region=?2 AND name IN (SELECT name FROM autoscaling_policy_alarms WHERE account=?1 AND region=?2 AND policy=?3)",params![ctx.account,ctx.region,arn])?;
    db.execute("DELETE FROM cloudwatch_alarms WHERE account=?1 AND region=?2 AND name IN (SELECT name FROM autoscaling_policy_alarms WHERE account=?1 AND region=?2 AND policy=?3)",params![ctx.account,ctx.region,arn])?;
    Ok(())
}

fn remove(db: &Connection, ctx: &Context, arn: &str) -> Result<(), Error> {
    let pending: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM autoscaling_alarm_updates WHERE account=?1 AND region=?2 AND policy=?3)",params![ctx.account,ctx.region,arn],|r|r.get(0))?;
    let remote = db.query_row("SELECT remote_cloudwatch FROM autoscaling_policies WHERE account=?1 AND region=?2 AND arn=?3",params![ctx.account,ctx.region,arn],|r|r.get::<_,bool>(0)).optional()?.unwrap_or(false) || pending;
    db.execute(
        "DELETE FROM autoscaling_alarm_updates WHERE account=?1 AND region=?2 AND policy=?3",
        params![ctx.account, ctx.region, arn],
    )?;
    if remote {
        db.execute("INSERT OR IGNORE INTO autoscaling_alarm_cleanup(account,region,policy) VALUES(?1,?2,?3)",params![ctx.account,ctx.region,arn])?;
    } else {
        remove_managed_alarms(db, ctx, arn)?;
        if db.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='cloudwatch_alarms')",
            [],
            |r| r.get::<_, bool>(0),
        )? {
            let rows = {
                let mut statement = db.prepare(
                    "SELECT name,document FROM cloudwatch_alarms WHERE account=?1 AND region=?2",
                )?;
                statement
                    .query_map(params![ctx.account, ctx.region], |r| {
                        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                    })?
                    .collect::<Result<Vec<_>, _>>()?
            };
            for (name, raw) in rows {
                let mut doc: Value = serde_json::from_str(&raw)?;
                let mut changed = false;
                for key in ["AlarmActions", "OKActions", "InsufficientDataActions"] {
                    if let Some(actions) = doc[key].as_array_mut() {
                        let before = actions.len();
                        actions.retain(|v| v != arn);
                        changed |= before != actions.len();
                    }
                }
                if changed {
                    doc["AlarmConfigurationUpdatedTimestamp"] =
                        json!(chrono::Utc::now().timestamp_millis() as f64 / 1000.0);
                    db.execute("UPDATE cloudwatch_alarms SET document=?4 WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,name,doc.to_string()])?;
                }
            }
            db.execute(
                "DELETE FROM cloudwatch_alarm_actions WHERE account=?1 AND region=?2 AND target=?3",
                params![ctx.account, ctx.region, arn],
            )?;
        }
    }
    db.execute(
        "DELETE FROM autoscaling_policies WHERE account=?1 AND region=?2 AND arn=?3",
        params![ctx.account, ctx.region, arn],
    )?;
    Ok(())
}
pub(super) fn delete_for_group(db: &Connection, ctx: &Context, group: &str) -> Result<(), Error> {
    let rows = {
        let mut statement = db.prepare(
            "SELECT arn FROM autoscaling_policies WHERE account=?1 AND region=?2 AND group_name=?3 UNION SELECT policy FROM autoscaling_alarm_updates WHERE account=?1 AND region=?2 AND group_name=?3",
        )?;
        statement
            .query_map(params![ctx.account, ctx.region, group], |r| {
                r.get::<_, String>(0)
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    for arn in rows {
        remove(db, ctx, &arn)?;
    }
    Ok(())
}
fn lookup(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let name = required(input, "PolicyName")?;
    let group = input["AutoScalingGroupName"].as_str();
    if group.is_none() && !name.starts_with("arn:") {
        return Err(invalid(
            "AutoScalingGroupName is required with a policy name",
        ));
    }
    let raw: Option<String> = db.query_row("SELECT document FROM autoscaling_policies WHERE account=?1 AND region=?2 AND (?3 IS NULL OR group_name=?3) AND (name=?4 OR arn=?4) UNION ALL SELECT document FROM autoscaling_alarm_updates WHERE account=?1 AND region=?2 AND (?3 IS NULL OR group_name=?3) AND (name=?4 OR policy=?4) LIMIT 1",params![ctx.account,ctx.region,group,name],|r|r.get(0)).optional()?;
    Ok(serde_json::from_str(
        &raw.ok_or_else(|| invalid("Scaling policy not found"))?,
    )?)
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    discovery: bool,
) -> Result<Value, Error> {
    if action == "DescribePolicies" {
        let names = strings(input, "PolicyNames");
        if names.len() > 50 {
            return Err(invalid("At most 50 PolicyNames are allowed"));
        }
        let types = strings(input, "PolicyTypes");
        let mut stmt = db.prepare("SELECT group_name,name,document FROM autoscaling_policies WHERE account=?1 AND region=?2 ORDER BY group_name,name")?;
        let mut rows = Vec::new();
        for row in stmt.query_map(params![ctx.account, ctx.region], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })? {
            let (group, name, raw) = row?;
            let mut doc: Value = serde_json::from_str(&raw)?;
            if input["AutoScalingGroupName"]
                .as_str()
                .is_none_or(|g| g == group)
                && (names.is_empty() || names.iter().any(|n| n == &name || doc["PolicyARN"] == *n))
                && (types.is_empty() || types.iter().any(|t| doc["PolicyType"] == *t))
            {
                doc["Alarms"] = alarms(db, ctx, required(&doc, "PolicyARN")?)?;
                rows.push(doc);
            }
        }
        return paginate(ctx, action, input, "ScalingPolicies", rows);
    }
    if matches!(action, "DeletePolicy" | "ExecutePolicy") {
        let doc = match lookup(db, ctx, input) {
            Ok(doc) => doc,
            Err(e) if action == "DeletePolicy" && e.message == "Scaling policy not found" => {
                return Ok(json!({}));
            }
            Err(e) => return Err(e),
        };
        let arn = required(&doc, "PolicyARN")?;
        if action == "DeletePolicy" {
            remove(db, ctx, arn)?;
        } else {
            if doc["PolicyType"] == "TargetTrackingScaling" {
                return Err(invalid("Target tracking cannot be executed manually"));
            }
            let breach = if doc["PolicyType"] == "StepScaling" {
                Some((
                    number(input, "MetricValue")?,
                    number(input, "BreachThreshold")?,
                ))
            } else {
                if input.get("MetricValue").is_some() || input.get("BreachThreshold").is_some() {
                    return Err(invalid("SimpleScaling does not accept metric values"));
                }
                None
            };
            aws_mock::autoscaling_policy::execute(
                db,
                ctx,
                arn,
                boolean(input, "HonorCooldown", false)?,
                breach,
                None,
                None,
            )?;
        }
        return Ok(json!({}));
    }
    let group = required(input, "AutoScalingGroupName")?;
    let name = required(input, "PolicyName")?;
    if name.len() > 255 || name.chars().any(char::is_control) || name.starts_with("arn:") {
        return Err(invalid("Invalid PolicyName"));
    }
    let (_, internal) = load(db, ctx, group)?;
    if internal["deleting"] == true {
        return Err(Error::new(
            "ResourceContention",
            "Group deletion is in progress",
        ));
    }
    if db.query_row("SELECT EXISTS(SELECT 1 FROM autoscaling_alarm_updates WHERE account=?1 AND region=?2 AND group_name=?3)",params![ctx.account,ctx.region,group],|r|r.get::<_,bool>(0))? {
        return Err(Error::new("ResourceContention","A target tracking policy update is pending"));
    }
    let old: Option<String> = db.query_row("SELECT document FROM autoscaling_policies WHERE account=?1 AND region=?2 AND group_name=?3 AND name=?4",params![ctx.account,ctx.region,group,name],|r|r.get(0)).optional()?;
    let was_tracked = old
        .as_deref()
        .map(serde_json::from_str::<Value>)
        .transpose()?
        .is_some_and(|p| p["PolicyType"] == "TargetTrackingScaling");
    let existed = old.is_some();
    let arn = match old {
        Some(raw) => serde_json::from_str::<Value>(&raw)?["PolicyARN"].clone(),
        None => {
            let count: i64 = db.query_row("SELECT count(*) FROM autoscaling_policies WHERE account=?1 AND region=?2 AND group_name=?3",params![ctx.account,ctx.region,group],|r|r.get(0))?;
            if count >= 50 {
                return Err(Error::new(
                    "LimitExceeded",
                    "At most 50 scaling policies per group",
                ));
            }
            json!(format!(
                "arn:{}:autoscaling:{}:{}:scalingPolicy:{}:autoScalingGroupName/{group}:policyName/{name}",
                ctx.partition(),
                ctx.region,
                ctx.account,
                uuid::Uuid::new_v4()
            ))
        }
    };
    let local: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='cloudwatch_alarms')",
        [],
        |r| r.get(0),
    )?;
    // Adding modules must not split one group's tracking policies between two
    // alarm owners; scale-in needs all their current measurements together.
    let group_remote = db.query_row("SELECT EXISTS(SELECT 1 FROM autoscaling_policies WHERE account=?1 AND region=?2 AND group_name=?3 AND remote_cloudwatch=1)",params![ctx.account,ctx.region,group],|r|r.get::<_,bool>(0))?;
    let remote = db.query_row("SELECT remote_cloudwatch FROM autoscaling_policies WHERE account=?1 AND region=?2 AND group_name=?3 AND name=?4",params![ctx.account,ctx.region,group,name],|r|r.get::<_,bool>(0)).optional()?.unwrap_or(false) || (discovery && !local) || (!existed && group_remote);
    let kind = input["PolicyType"].as_str().unwrap_or("SimpleScaling");
    let step = kind == "StepScaling";
    let tracked = kind == "TargetTrackingScaling";
    let mut doc = json!({"AutoScalingGroupName":group,"PolicyName":name,"PolicyARN":arn,"PolicyType":kind,"Enabled":true});
    if !matches!(
        kind,
        "SimpleScaling" | "StepScaling" | "TargetTrackingScaling"
    ) {
        return Err(Error::unsupported("Auto Scaling policy type"));
    }
    for key in input.as_object().expect("input").keys() {
        if (!step && key.starts_with("StepAdjustments."))
            || (!tracked && key.starts_with("TargetTrackingConfiguration."))
            || key.starts_with("PredictiveScalingConfiguration.")
            || (!step && !tracked && key == "EstimatedInstanceWarmup")
            || (!step && key == "MetricAggregationType")
        {
            return Err(Error::unsupported("Non-simple scaling configuration"));
        }
    }
    if tracked {
        if !remote && !cfg!(feature = "cloudwatch") {
            return Err(Error::unsupported(
                "Target tracking requires the CloudWatch module or discovery",
            ));
        }
        doc["TargetTrackingConfiguration"] = tracking::configuration(input)?;
    }

    if !tracked && let Some(value) = input.get("AdjustmentType") {
        doc["AdjustmentType"] = value.clone();
    }
    if !tracked
        && !matches!(
            required(&doc, "AdjustmentType")?,
            "ChangeInCapacity" | "ExactCapacity" | "PercentChangeInCapacity"
        )
    {
        return Err(invalid("Invalid AdjustmentType"));
    }
    for field in [
        "ScalingAdjustment",
        "Cooldown",
        "MinAdjustmentMagnitude",
        "MinAdjustmentStep",
        "EstimatedInstanceWarmup",
    ] {
        if input.get(field).is_some() {
            if ((step || tracked) && matches!(field, "ScalingAdjustment" | "Cooldown"))
                || (tracked && matches!(field, "MinAdjustmentMagnitude" | "MinAdjustmentStep"))
            {
                continue;
            }
            let value = integer(
                input,
                field,
                0,
                if field == "ScalingAdjustment" {
                    i32::MIN as i64
                } else {
                    0
                },
            )?;
            if value > i32::MAX as i64 {
                return Err(invalid(format!("Invalid {field}")));
            }
            doc[field] = json!(value);
        }
    }
    if !step
        && !tracked
        && (doc["ScalingAdjustment"].as_i64().is_none()
            || (doc["AdjustmentType"] == "ExactCapacity"
                && doc["ScalingAdjustment"].as_i64().is_some_and(|v| v < 0)))
    {
        return Err(invalid("Invalid ScalingAdjustment"));
    }
    for field in ["MinAdjustmentMagnitude", "MinAdjustmentStep"] {
        if doc.get(field).is_some()
            && (doc["AdjustmentType"] != "PercentChangeInCapacity"
                || doc[field].as_i64().is_none_or(|v| v <= 0))
        {
            return Err(invalid(
                "Minimum adjustment requires PercentChangeInCapacity and a positive value",
            ));
        }
    }
    if doc["MinAdjustmentMagnitude"]
        .as_i64()
        .zip(doc["MinAdjustmentStep"].as_i64())
        .is_some_and(|(a, b)| a != b)
    {
        return Err(invalid("Minimum adjustment values disagree"));
    }
    if step {
        doc["StepAdjustments"] = steps(input, doc["AdjustmentType"] == "ExactCapacity")?;
        let aggregation = input["MetricAggregationType"].as_str().unwrap_or("Average");
        if !matches!(aggregation, "Average" | "Minimum" | "Maximum") {
            return Err(invalid("Invalid MetricAggregationType"));
        }
        doc["MetricAggregationType"] = json!(aggregation);
    }
    if input.get("Enabled").is_some() {
        doc["Enabled"] = json!(boolean(input, "Enabled", true)?);
    }
    if tracked {
        aws_mock::autoscaling_policy::tracking::validate(db, ctx, &doc)?;
    }
    if remote && (tracked || was_tracked) {
        let token = uuid::Uuid::new_v4().to_string();
        db.execute("INSERT INTO autoscaling_alarm_updates(account,region,group_name,name,policy,token,document) VALUES(?1,?2,?3,?4,?5,?6,?7)",params![ctx.account,ctx.region,group,name,required(&doc,"PolicyARN")?,token,doc.to_string()])?;
        return Ok(json!({"PolicyARN":doc["PolicyARN"],"_AlarmUpdate":token}));
    }
    db.execute("INSERT INTO autoscaling_policies(account,region,group_name,name,arn,document,remote_cloudwatch) VALUES(?1,?2,?3,?4,?5,?6,?7) ON CONFLICT(account,region,group_name,name) DO UPDATE SET document=excluded.document,remote_cloudwatch=excluded.remote_cloudwatch",params![ctx.account,ctx.region,group,name,required(&doc,"PolicyARN")?,doc.to_string(),remote])?;
    if tracked {
        #[cfg(feature = "cloudwatch")]
        aws_mock::autoscaling_policy::tracking::put_alarms(db, ctx, &doc)?;
    } else if !remote {
        remove_managed_alarms(db, ctx, required(&doc, "PolicyARN")?)?;
    }
    Ok(json!({"PolicyARN":doc["PolicyARN"],"Alarms":alarms(db,ctx,required(&doc,"PolicyARN")?)?}))
}
