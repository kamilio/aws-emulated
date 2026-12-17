mod execution;
pub(super) mod tracking;
use super::*;
pub(crate) use execution::execute_policy;

fn name(value: &str) -> Result<(), Error> {
    if value.is_empty() || value.chars().count() > 256 || value.chars().any(char::is_control) {
        return Err(invalid("Invalid PolicyName"));
    }
    Ok(())
}
fn bound(step: &Value, key: &str, default: f64) -> Result<f64, Error> {
    step.get(key).map_or(Ok(default), |v| {
        v.as_f64()
            .filter(|v| v.is_finite())
            .ok_or_else(|| invalid(format!("Invalid {key}")))
    })
}
fn configuration(previous: Option<&Value>, value: Option<&Value>) -> Result<Value, Error> {
    let mut result = previous
        .cloned()
        .unwrap_or(json!({"Cooldown":300,"MetricAggregationType":"Average"}));
    if let Some(value) = value {
        let value = value
            .as_object()
            .ok_or_else(|| invalid("Invalid StepScalingPolicyConfiguration"))?;
        if value.keys().any(|k| {
            ![
                "AdjustmentType",
                "StepAdjustments",
                "Cooldown",
                "MetricAggregationType",
                "MinAdjustmentMagnitude",
            ]
            .contains(&k.as_str())
        }) {
            return Err(invalid("Invalid StepScalingPolicyConfiguration field"));
        }
        result
            .as_object_mut()
            .expect("configuration")
            .extend(value.clone());
    }
    let adjustment = required(&result, "AdjustmentType")?;
    if ![
        "ChangeInCapacity",
        "ExactCapacity",
        "PercentChangeInCapacity",
    ]
    .contains(&adjustment)
    {
        return Err(invalid("Invalid AdjustmentType"));
    }
    if result["Cooldown"]
        .as_u64()
        .is_none_or(|v| v > i32::MAX as u64)
    {
        return Err(invalid("Cooldown must be a nonnegative integer"));
    }
    if !["Average", "Minimum", "Maximum"].contains(&required(&result, "MetricAggregationType")?) {
        return Err(invalid("Invalid MetricAggregationType"));
    }
    if let Some(value) = result.get("MinAdjustmentMagnitude")
        && (adjustment != "PercentChangeInCapacity"
            || value.as_u64().is_none_or(|v| v == 0 || v > i32::MAX as u64))
    {
        return Err(invalid(
            "MinAdjustmentMagnitude requires a positive integer and PercentChangeInCapacity",
        ));
    }
    let steps = result["StepAdjustments"]
        .as_array()
        .filter(|v| !v.is_empty() && v.len() <= 20)
        .ok_or_else(|| invalid("StepAdjustments must contain 1 to 20 entries"))?;
    let mut ranges = Vec::new();
    for step in steps {
        if step.as_object().is_none_or(|v| {
            v.keys().any(|k| {
                ![
                    "MetricIntervalLowerBound",
                    "MetricIntervalUpperBound",
                    "ScalingAdjustment",
                ]
                .contains(&k.as_str())
            })
        }) {
            return Err(invalid("Invalid StepAdjustment"));
        }
        let lower = bound(step, "MetricIntervalLowerBound", f64::NEG_INFINITY)?;
        let upper = bound(step, "MetricIntervalUpperBound", f64::INFINITY)?;
        if lower >= upper || (!lower.is_finite() && !upper.is_finite()) {
            return Err(invalid(
                "Each step needs an ordered interval and at least one finite bound",
            ));
        }
        let change = step["ScalingAdjustment"]
            .as_i64()
            .filter(|v| i32::try_from(*v).is_ok())
            .ok_or_else(|| invalid("Invalid ScalingAdjustment"))?;
        if adjustment == "ExactCapacity" && change < 0 {
            return Err(invalid("ExactCapacity cannot be negative"));
        }
        ranges.push((lower, upper));
    }
    ranges.sort_by(|a, b| a.0.total_cmp(&b.0));
    if ranges.windows(2).any(|pair| pair[0].1 != pair[1].0)
        || (ranges.iter().any(|(lower, _)| *lower < 0.0) && ranges[0].0 != f64::NEG_INFINITY)
        || (ranges.iter().any(|(_, upper)| *upper > 0.0)
            && ranges.last().expect("range").1 != f64::INFINITY)
    {
        return Err(invalid(
            "Step intervals must not overlap or have gaps and must extend to infinity on their applicable side",
        ));
    }
    Ok(result)
}
fn alarms(db: &Connection, ctx: &Context, arn: &str) -> Result<Value, Error> {
    if db.query_row("SELECT remote_cloudwatch FROM application_scaling_policies WHERE account=?1 AND region=?2 AND arn=?3",params![ctx.account,ctx.region,arn],|r|r.get::<_,bool>(0)).optional()?.unwrap_or(false) { return Ok(json!([])); }
    if !db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='cloudwatch_alarms')",[],|r| r.get::<_,bool>(0))? { return Ok(json!([])); }
    let mut stmt = db.prepare(
        "SELECT document FROM cloudwatch_alarms WHERE account=?1 AND region=?2 ORDER BY name",
    )?;
    let mut alarms = Vec::new();
    for row in stmt.query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))? {
        let alarm: Value = serde_json::from_str(&row?)?;
        if ["AlarmActions", "OKActions", "InsufficientDataActions"]
            .iter()
            .any(|k| {
                alarm[k]
                    .as_array()
                    .is_some_and(|v| v.iter().any(|v| v.as_str() == Some(arn)))
            })
        {
            alarms.push(json!({"AlarmName":alarm["AlarmName"],"AlarmARN":alarm["AlarmArn"]}));
        }
    }
    Ok(json!(alarms))
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    discovery: bool,
) -> Result<Value, Error> {
    scope(input, action != "DescribeScalingPolicies")?;
    if action == "DescribeScalingPolicies" {
        let resource = input
            .get("ResourceId")
            .map(|v| v.as_str().ok_or_else(|| invalid("Invalid ResourceId")))
            .transpose()?;
        if let Some(id) = resource {
            validate_resource(required(input, "ServiceNamespace")?, id)?;
        }
        if input.get("ScalableDimension").is_some() && resource.is_none() {
            return Err(invalid("ResourceId is required with ScalableDimension"));
        }
        let mut names = Vec::new();
        if let Some(values) = input.get("PolicyNames") {
            for value in values
                .as_array()
                .filter(|v| v.len() <= 50)
                .ok_or_else(|| invalid("PolicyNames must contain at most 50 names"))?
            {
                let value = value
                    .as_str()
                    .ok_or_else(|| invalid("Invalid PolicyName"))?;
                name(value)?;
                names.push(value);
            }
        }
        let mut stmt = db.prepare("SELECT resource,name,document FROM application_scaling_policies WHERE account=?1 AND region=?2 ORDER BY resource,name")?;
        let mut values = Vec::new();
        for row in stmt.query_map(params![ctx.account, ctx.region], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })? {
            let (id, name, document) = row?;
            if resource.is_none_or(|v| v == id)
                && (names.is_empty() || names.contains(&name.as_str()))
            {
                let mut document: Value = serde_json::from_str(&document)?;
                if document["ServiceNamespace"] != input["ServiceNamespace"] {
                    continue;
                }
                document["Alarms"] = alarms(db, ctx, required(&document, "PolicyARN")?)?;
                values.push(document);
            }
        }
        return page(ctx, action, input, "ScalingPolicies", values);
    }
    let resource = required(input, "ResourceId")?;
    let namespace = required(input, "ServiceNamespace")?;
    validate_resource(namespace, resource)?;
    let policy_name = required(input, "PolicyName")?;
    name(policy_name)?;
    load(db, ctx, resource)?;
    let previous: Option<String> = db.query_row("SELECT document FROM application_scaling_policies WHERE account=?1 AND region=?2 AND resource=?3 AND name=?4 UNION ALL SELECT document FROM application_scaling_alarm_updates WHERE account=?1 AND region=?2 AND resource=?3 AND name=?4 LIMIT 1",params![ctx.account,ctx.region,resource,policy_name],|r|r.get(0)).optional()?;
    if action == "DeleteScalingPolicy" {
        if previous.is_none() {
            return Err(Error::new(
                "ObjectNotFoundException",
                "Scaling policy does not exist",
            ));
        }
        let previous: Value = serde_json::from_str(previous.as_deref().expect("policy"))?;
        remove_actions(db, ctx, &[required(&previous, "PolicyARN")?.to_owned()])?;
        db.execute("DELETE FROM application_scaling_policies WHERE account=?1 AND region=?2 AND resource=?3 AND name=?4",params![ctx.account,ctx.region,resource,policy_name])?;
        return Ok(json!({}));
    }
    if db.query_row("SELECT EXISTS(SELECT 1 FROM application_scaling_alarm_updates WHERE account=?1 AND region=?2 AND resource=?3)",params![ctx.account,ctx.region,resource],|r|r.get::<_,bool>(0))? {
        return Err(Error::new("ResourceContention","A target tracking policy update is pending"));
    }
    let existed = previous.is_some();
    let mut document: Value = match previous {
        Some(previous) => serde_json::from_str(&previous)?,
        None => {
            json!({"PolicyName":policy_name,"PolicyARN":format!("arn:{}:autoscaling:{}:{}:scalingPolicy:{}:resource/{namespace}/{resource}/policyName/{policy_name}",ctx.partition(),ctx.region,ctx.account,uuid::Uuid::new_v4()),"ServiceNamespace":namespace,"ScalableDimension":input["ScalableDimension"],"ResourceId":resource,"PolicyType":"StepScaling","CreationTime":now()})
        }
    };
    let policy_type = input
        .get("PolicyType")
        .unwrap_or(&document["PolicyType"])
        .as_str()
        .ok_or_else(|| invalid("Invalid PolicyType"))?
        .to_owned();
    if !["StepScaling", "TargetTrackingScaling", "PredictiveScaling"].contains(&policy_type.as_str()) {
        return Err(Error::unsupported(
            "Invalid PolicyType",
        ));
    }
    if (document.get("PredictiveScalingPolicyConfiguration").is_some()
        || document.get("StepScalingPolicyConfiguration").is_some()
        || document
            .get("TargetTrackingScalingPolicyConfiguration")
            .is_some())
        && document["PolicyType"] != policy_type
    {
        return Err(invalid(
            "An existing scaling policy cannot change its PolicyType",
        ));
    }
    if namespace == "kafka" && policy_type != "TargetTrackingScaling" {
        return Err(invalid("MSK storage supports only TargetTrackingScaling"));
    }
    document["PolicyType"] = json!(policy_type);
    if policy_type != "PredictiveScaling" && input.get("PredictiveScalingPolicyConfiguration").is_some() {return Err(invalid("Predictive configuration requires PredictiveScaling"));}
    if policy_type == "PredictiveScaling" {
        if input.get("StepScalingPolicyConfiguration").is_some() || input.get("TargetTrackingScalingPolicyConfiguration").is_some() {return Err(invalid("Predictive policies cannot include step or target tracking configuration"));}
        document["PredictiveScalingPolicyConfiguration"]=predictive::configuration(document.get("PredictiveScalingPolicyConfiguration"),input.get("PredictiveScalingPolicyConfiguration"))?;
        predictive::validate(db,ctx,&document)?;
    } else if policy_type == "StepScaling" {
        if input
            .get("TargetTrackingScalingPolicyConfiguration")
            .is_some()
        {
            return Err(invalid(
                "Target tracking configuration requires TargetTrackingScaling",
            ));
        }
        document["StepScalingPolicyConfiguration"] = configuration(
            document.get("StepScalingPolicyConfiguration"),
            input.get("StepScalingPolicyConfiguration"),
        )?;
    } else {
        if input.get("StepScalingPolicyConfiguration").is_some() {
            return Err(invalid("Step configuration requires StepScaling"));
        }
        document["TargetTrackingScalingPolicyConfiguration"] = tracking::configuration(
            document.get("TargetTrackingScalingPolicyConfiguration"),
            input.get("TargetTrackingScalingPolicyConfiguration"),
        )?;
    }
    let arn = required(&document, "PolicyARN")?;
    let local: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='cloudwatch_alarms')",
        [],
        |r| r.get(0),
    )?;
    // Keep all newly created policies for a remotely tracked resource on the same
    // alarm owner after a module upgrade; scale-in requires all their measurements.
    let resource_remote: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM application_scaling_policies WHERE account=?1 AND region=?2 AND resource=?3 AND remote_cloudwatch=1)",params![ctx.account,ctx.region,resource],|r|r.get(0))?;
    let remote = db.query_row("SELECT remote_cloudwatch FROM application_scaling_policies WHERE account=?1 AND region=?2 AND arn=?3",params![ctx.account,ctx.region,arn],|r|r.get::<_,bool>(0)).optional()?.unwrap_or(false) || (discovery && !local) || (!existed && resource_remote);
    if policy_type == "TargetTrackingScaling" {
        tracking::validate(db, ctx, &document)?;
        if remote {
            if !discovery { return Err(Error::unsupported("Target tracking requires discovered CloudWatch")); }
            let token = uuid::Uuid::new_v4().to_string();
            db.execute("INSERT INTO application_scaling_alarm_updates(account,region,resource,name,policy,token,document) VALUES(?1,?2,?3,?4,?5,?6,?7)",params![ctx.account,ctx.region,resource,policy_name,arn,token,document.to_string()])?;
            return Ok(json!({"PolicyARN":arn,"_AlarmUpdate":token}));
        }
        #[cfg(not(feature = "cloudwatch"))]
        return Err(Error::unsupported("Target tracking requires the CloudWatch module"));
    }
    db.execute("INSERT INTO application_scaling_policies(account,region,resource,name,arn,document) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(account,region,resource,name) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.region,resource,policy_name,arn,document.to_string()])?;
    db.execute("UPDATE application_scaling_policies SET remote_cloudwatch=?4 WHERE account=?1 AND region=?2 AND arn=?3",params![ctx.account,ctx.region,arn,remote])?;
    if policy_type == "PredictiveScaling" {
        db.execute("UPDATE application_scaling_policies SET movement='{}',remote_cloudwatch=0 WHERE account=?1 AND region=?2 AND arn=?3",params![ctx.account,ctx.region,arn])?;
    }
    #[cfg(feature = "cloudwatch")]
    if policy_type == "TargetTrackingScaling" {
        tracking::put_alarms(db, ctx, &document)?;
    }
    Ok(json!({"PolicyARN":arn,"Alarms":alarms(db,ctx,arn)?}))
}

fn remove_actions(db: &Connection, ctx: &Context, arns: &[String]) -> Result<(), Error> {
    let mut local_arns = Vec::new();
    for arn in arns {
        let pending: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM application_scaling_alarm_updates WHERE account=?1 AND region=?2 AND policy=?3)",params![ctx.account,ctx.region,arn],|r|r.get(0))?;
        db.execute("DELETE FROM application_scaling_alarm_updates WHERE account=?1 AND region=?2 AND policy=?3",params![ctx.account,ctx.region,arn])?;
        if pending || db.query_row("SELECT remote_cloudwatch FROM application_scaling_policies WHERE account=?1 AND region=?2 AND arn=?3",params![ctx.account,ctx.region,arn],|r|r.get::<_,bool>(0)).optional()?.unwrap_or(false) {
            db.execute("INSERT OR IGNORE INTO application_scaling_alarm_cleanup(account,region,policy) VALUES(?1,?2,?3)",params![ctx.account,ctx.region,arn])?;
        } else { local_arns.push(arn.clone()); }
    }
    let arns = &local_arns;
    if arns.is_empty() || !db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='cloudwatch_alarms')",[],|r|r.get::<_,bool>(0))? {
        return Ok(());
    }
    if db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='application_scaling_alarms')",[],|r|r.get::<_,bool>(0))? {
        for arn in arns {
            db.execute("INSERT INTO cloudwatch_alarm_history(account,region,name,timestamp,kind,summary,data) SELECT account,region,name,?4,'ConfigurationUpdate','Alarm deleted','{\"version\":\"1.0\",\"type\":\"Delete\"}' FROM application_scaling_alarms WHERE account=?1 AND region=?2 AND policy=?3",params![ctx.account,ctx.region,arn,now()])?;
            db.execute("DELETE FROM cloudwatch_alarm_actions WHERE account=?1 AND region=?2 AND name IN (SELECT name FROM application_scaling_alarms WHERE account=?1 AND region=?2 AND policy=?3)",params![ctx.account,ctx.region,arn])?;
            db.execute("DELETE FROM cloudwatch_alarms WHERE account=?1 AND region=?2 AND name IN (SELECT name FROM application_scaling_alarms WHERE account=?1 AND region=?2 AND policy=?3)",params![ctx.account,ctx.region,arn])?;
        }
    }
    let rows = {
        let mut stmt = db.prepare(
            "SELECT name,document FROM cloudwatch_alarms WHERE account=?1 AND region=?2",
        )?;
        stmt.query_map(params![ctx.account, ctx.region], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for (name, document) in rows {
        let mut document: Value = serde_json::from_str(&document)?;
        let mut changed = false;
        for field in ["AlarmActions", "OKActions", "InsufficientDataActions"] {
            if let Some(actions) = document[field].as_array_mut() {
                let before = actions.len();
                actions.retain(|action| !arns.iter().any(|arn| action.as_str() == Some(arn)));
                changed |= actions.len() != before;
            }
        }
        if changed {
            document["AlarmConfigurationUpdatedTimestamp"] = json!(now());
            db.execute("UPDATE cloudwatch_alarms SET document=?4 WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,name,document.to_string()])?;
        }
    }
    for arn in arns {
        db.execute(
            "DELETE FROM cloudwatch_alarm_actions WHERE account=?1 AND region=?2 AND target=?3",
            params![ctx.account, ctx.region, arn],
        )?;
    }
    Ok(())
}

pub(super) fn remove_target_actions(
    db: &Connection,
    ctx: &Context,
    resource: &str,
) -> Result<(), Error> {
    let mut stmt = db.prepare("SELECT arn FROM application_scaling_policies WHERE account=?1 AND region=?2 AND resource=?3 UNION SELECT policy FROM application_scaling_alarm_updates WHERE account=?1 AND region=?2 AND resource=?3")?;
    let arns = stmt
        .query_map(params![ctx.account, ctx.region, resource], |r| {
            r.get::<_, String>(0)
        })?
        .collect::<Result<Vec<_>, _>>()?;
    remove_actions(db, ctx, &arns)
}
