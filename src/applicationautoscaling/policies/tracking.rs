use super::*;

pub(super) fn configuration(
    previous: Option<&Value>,
    value: Option<&Value>,
) -> Result<Value, Error> {
    let mut result = previous
        .cloned()
        .unwrap_or(json!({"ScaleOutCooldown":300,"ScaleInCooldown":300,"DisableScaleIn":false}));
    if let Some(value) = value {
        let value = value
            .as_object()
            .ok_or_else(|| invalid("Invalid TargetTrackingScalingPolicyConfiguration"))?;
        if value.keys().any(|key| {
            ![
                "TargetValue",
                "PredefinedMetricSpecification",
                "CustomizedMetricSpecification",
                "ScaleOutCooldown",
                "ScaleInCooldown",
                "DisableScaleIn",
            ]
            .contains(&key.as_str())
        }) {
            return Err(invalid(
                "Invalid TargetTrackingScalingPolicyConfiguration field",
            ));
        }
        if value.contains_key("PredefinedMetricSpecification") {
            result
                .as_object_mut()
                .expect("configuration")
                .remove("CustomizedMetricSpecification");
        }
        if value.contains_key("CustomizedMetricSpecification") {
            result
                .as_object_mut()
                .expect("configuration")
                .remove("PredefinedMetricSpecification");
        }
        result
            .as_object_mut()
            .expect("configuration")
            .extend(value.clone());
    }
    if result["TargetValue"]
        .as_f64()
        .is_none_or(|v| !v.is_finite() || v <= 0.0 || v > 2_f64.powi(360))
    {
        return Err(invalid("TargetValue must be positive and at most 2^360"));
    }
    for key in ["ScaleOutCooldown", "ScaleInCooldown"] {
        if result[key].as_u64().is_none_or(|v| v > i32::MAX as u64) {
            return Err(invalid(format!("{key} must be a nonnegative integer")));
        }
    }
    if result["DisableScaleIn"].as_bool().is_none() {
        return Err(invalid("DisableScaleIn must be a boolean"));
    }
    if result.get("PredefinedMetricSpecification").is_some()
        == result.get("CustomizedMetricSpecification").is_some()
    {
        return Err(invalid(
            "Specify exactly one predefined or customized metric",
        ));
    }
    Ok(result)
}

pub(super) fn metric(resource: &str, configuration: &Value) -> Result<Value, Error> {
    if resource_scope(resource).0 == "kafka" {
        let specification = &configuration["PredefinedMetricSpecification"];
        if specification["PredefinedMetricType"] != "KafkaBrokerStorageUtilization"
            || specification
                .as_object()
                .is_none_or(|fields| fields.len() != 1)
            || configuration["TargetValue"]
                .as_f64()
                .is_none_or(|value| !(10.0..=80.0).contains(&value))
        {
            return Err(invalid(
                "MSK requires KafkaBrokerStorageUtilization with a target between 10 and 80 percent",
            ));
        }
        return Ok(
            json!({"Namespace":"AWS/Kafka","MetricName":"KafkaDataLogsDiskUsed","Statistic":"Average",
            "Dimensions":[{"Name":"Cluster Name","Value":kafka::name(resource)?}]}),
        );
    }

    if let Some(specification) = configuration.get("PredefinedMetricSpecification") {
        if specification
            .as_object()
            .is_none_or(|v| v.keys().any(|k| k != "PredefinedMetricType"))
        {
            return Err(invalid(
                "ResourceLabel is not valid for ECS CPU or memory metrics",
            ));
        }
        let metric = match required(specification, "PredefinedMetricType")? {
            "ECSServiceAverageCPUUtilization" => "CPUUtilization",
            "ECSServiceAverageMemoryUtilization" => "MemoryUtilization",
            _ => {
                return Err(Error::unsupported(
                    "Target tracking supports standard ECS CPU/memory and simple custom metrics",
                ));
            }
        };
        let (cluster, service) = parts(resource)?;
        return Ok(
            json!({"Namespace":"AWS/ECS","MetricName":metric,"Statistic":"Average","Dimensions":[{"Name":"ClusterName","Value":cluster},{"Name":"ServiceName","Value":service}]}),
        );
    }
    let mut metric = configuration["CustomizedMetricSpecification"].clone();
    let fields = metric
        .as_object_mut()
        .ok_or_else(|| invalid("Invalid CustomizedMetricSpecification"))?;
    if fields.contains_key("Metrics") {
        if fields.len() != 1 {
            return Err(invalid("Metrics cannot be combined with individual metric fields"));
        }
        let queries = fields["Metrics"].as_array().filter(|q| !q.is_empty() && q.len() <= 10)
            .ok_or_else(|| invalid("Target tracking requires one to ten metric queries"))?;
        let mut queries = queries.clone();
        for query in &mut queries {
            let fields = query.as_object_mut().ok_or_else(|| invalid("Invalid metric query"))?;
            if fields.keys().any(|key| !["Id", "Expression", "Label", "MetricStat", "ReturnData"].contains(&key.as_str())) {
                return Err(invalid("Invalid target tracking metric query field"));
            }
            if let Some(stat) = fields.get_mut("MetricStat") {
                let stat = stat.as_object_mut().ok_or_else(|| invalid("Invalid MetricStat"))?;
                if stat.keys().any(|key| !["Metric", "Stat", "Unit"].contains(&key.as_str())) {
                    return Err(invalid("Invalid target tracking MetricStat field"));
                }
                stat.insert("Period".into(), json!(60));
            }
        }
        return Ok(json!({"Metrics":queries}));
    }
    if fields.keys().any(|k| {
        !["Namespace", "MetricName", "Dimensions", "Statistic", "Unit"].contains(&k.as_str())
    }) {
        return Err(invalid("Invalid CustomizedMetricSpecification field"));
    }
    fields.entry("Dimensions").or_insert(json!([]));
    for field in ["Namespace", "MetricName"] {
        if required(&metric, field)?.is_empty() || required(&metric, field)?.chars().count() > 255 {
            return Err(invalid(format!("Invalid {field}")));
        }
    }
    if !["Average", "Minimum", "Maximum", "SampleCount", "Sum"]
        .contains(&required(&metric, "Statistic")?)
    {
        return Err(invalid("Invalid Statistic"));
    }
    let dimensions = metric["Dimensions"]
        .as_array_mut()
        .filter(|v| v.len() <= 30)
        .ok_or_else(|| invalid("Invalid Dimensions"))?;
    for dimension in dimensions.iter() {
        for field in ["Name", "Value"] {
            let value = required(dimension, field)?;
            if value.is_empty() || value.chars().count() > if field == "Name" { 255 } else { 1024 }
            {
                return Err(invalid(format!("Invalid dimension {field}")));
            }
        }
    }
    dimensions.sort_by(|a, b| a["Name"].as_str().cmp(&b["Name"].as_str()));
    if dimensions.windows(2).any(|v| v[0]["Name"] == v[1]["Name"]) {
        return Err(invalid("Duplicate dimension name"));
    }
    Ok(metric)
}

pub(super) fn validate(db: &Connection, ctx: &Context, policy: &Value) -> Result<(), Error> {
    let configuration = &policy["TargetTrackingScalingPolicyConfiguration"];
    let arn = required(policy, "PolicyARN")?;
    let resource = required(policy, "ResourceId")?;
    let metric = metric(resource, configuration)?;
    let mut stmt = db.prepare("SELECT document FROM application_scaling_policies WHERE account=?1 AND region=?2 AND resource=?3 AND arn<>?4 AND json_extract(document,'$.PolicyType')='TargetTrackingScaling'")?;
    for row in stmt.query_map(params![ctx.account, ctx.region, resource, arn], |r| {
        r.get::<_, String>(0)
    })? {
        let other: Value = serde_json::from_str(&row?)?;
        if metric == self::metric(resource, &other["TargetTrackingScalingPolicyConfiguration"])? {
            return Err(invalid(
                "Only one target tracking policy per metric is allowed for a scalable target",
            ));
        }
    }
    Ok(())
}

#[cfg(any(feature = "cloudwatch", feature = "discovery"))]
pub(crate) fn definitions(policy: &Value) -> Result<Value, Error> {
    let configuration = &policy["TargetTrackingScalingPolicyConfiguration"];
    let arn = required(policy, "PolicyARN")?;
    let resource = required(policy, "ResourceId")?;
    let metric = metric(resource, configuration)?;
    let mut result = Vec::new();
    let id = arn
        .split(":scalingPolicy:")
        .nth(1)
        .expect("policy ARN")
        .split(':')
        .next()
        .expect("policy ID");
    for (direction, periods, buffer) in [("High", 3, 1.0), ("Low", 15, 0.9)] {
        let suffix = format!("-Alarm{direction}-{id}");
        let prefix: String = format!("TargetTracking-{resource}")
            .chars()
            .take(255 - suffix.len())
            .collect();
        let name = format!("{prefix}{suffix}");
        if direction == "Low"
            && (configuration["DisableScaleIn"] == true || policy["ServiceNamespace"] == "kafka")
        {
            continue;
        }
        let kafka = policy["ServiceNamespace"] == "kafka";
        let periods = if kafka { 1 } else { periods };
        let mut alarm = metric.clone();
        alarm.as_object_mut().expect("metric").extend(json!({"AlarmName":name,"AlarmDescription":format!("DO NOT EDIT OR DELETE. For TargetTrackingScaling policy {} of scalable target {resource}.",required(policy,"PolicyName")?),"Period":60,"EvaluationPeriods":periods,"Threshold":configuration["TargetValue"].as_f64().expect("target")*buffer,"ComparisonOperator":if kafka {"GreaterThanOrEqualToThreshold"} else if direction=="High" {"GreaterThanThreshold"} else {"LessThanThreshold"},"TreatMissingData":"missing","AlarmActions":[arn]}).as_object().expect("alarm").clone());
        if metric.get("Metrics").is_some() {
            alarm.as_object_mut().expect("alarm").remove("Period");
        }
        result.push(json!({"Direction":direction,"Alarm":alarm}));
    }
    Ok(json!(result))
}

#[cfg(feature = "cloudwatch")]
pub(super) fn put_alarms(db: &Connection, ctx: &Context, policy: &Value) -> Result<(), Error> {
    validate(db, ctx, policy)?;
    let arn = required(policy, "PolicyARN")?;
    let definitions = definitions(policy)?;
    let desired = definitions.as_array().expect("alarm definitions");
    let owned = {
        let mut stmt = db.prepare("SELECT name FROM application_scaling_alarms WHERE account=?1 AND region=?2 AND policy=?3")?;
        stmt.query_map(params![ctx.account,ctx.region,arn], |r|r.get::<_,String>(0))?.collect::<Result<Vec<_>,_>>()?
    };
    for name in owned {
        if !desired.iter().any(|entry|entry["Alarm"]["AlarmName"]==name) {
            crate::cloudwatch::alarms::handle(db,ctx,"DeleteAlarms",&json!({"AlarmNames":[name]}))?;
        }
    }
    for entry in desired {
        let alarm = &entry["Alarm"];
        let name = required(alarm,"AlarmName")?;
        let collision:bool = db.query_row("SELECT EXISTS(SELECT 1 FROM cloudwatch_alarms a WHERE a.account=?1 AND a.region=?2 AND a.name=?3 AND NOT EXISTS(SELECT 1 FROM application_scaling_alarms m WHERE m.account=a.account AND m.region=a.region AND m.name=a.name AND m.policy=?4))",params![ctx.account,ctx.region,name,arn],|r|r.get(0))?;
        if collision { return Err(invalid("A user alarm already uses the target tracking alarm name")); }
        crate::cloudwatch::alarms::handle(db,ctx,"PutMetricAlarm",alarm)?;
        db.execute("INSERT INTO application_scaling_alarms(account,region,name,policy,direction) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(account,region,name) DO UPDATE SET policy=excluded.policy,direction=excluded.direction",params![ctx.account,ctx.region,name,arn,required(entry,"Direction")?])?;
    }
    db.execute("DELETE FROM cloudwatch_alarm_actions WHERE account=?1 AND region=?2 AND target=?3",params![ctx.account,ctx.region,arn])?;
    Ok(())
}

fn measurement(alarm: &Value) -> Option<f64> {
    let data: Value = serde_json::from_str(alarm["StateReasonData"].as_str()?).ok()?;
    let points = data["recentDatapoints"]
        .as_array()
        .filter(|v| !v.is_empty())?;
    points
        .iter()
        .map(|point| {
            point
                .as_f64()
                .filter(|v| v.is_finite() && *v >= 0.0)
                .map(|v| v / points.len() as f64)
        })
        .sum()
}
fn proposed(base: u64, measured: f64, target: f64) -> u64 {
    if base == 0 {
        return u64::from(measured > target);
    }
    (base as f64 * (measured / target)).ceil() as u64
}
fn alarm(
    db: &Connection,
    ctx: &Context,
    policy: &Value,
    direction: &str,
    remote: Option<&Value>,
) -> Result<Option<Value>, Error> {
    let arn = required(policy,"PolicyARN")?;
    let binding: bool = db.query_row("SELECT remote_cloudwatch FROM application_scaling_policies WHERE account=?1 AND region=?2 AND arn=?3",params![ctx.account,ctx.region,arn],|r|r.get(0))?;
    let alarm: Value = if binding {
        let alarm = &remote.ok_or_else(||Error::unsupported("Target tracking requires discovered CloudWatch"))?[arn][direction];
        if !alarm.is_object() { return Ok(None); }
        alarm.clone()
    } else {
        if !db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='application_scaling_alarms')",[],|r|r.get::<_,bool>(0))? { return Ok(None); }
        let saved:Option<String> = db.query_row("SELECT a.document FROM cloudwatch_alarms a JOIN application_scaling_alarms m ON a.account=m.account AND a.region=m.region AND a.name=m.name WHERE m.account=?1 AND m.region=?2 AND m.policy=?3 AND m.direction=?4",params![ctx.account,ctx.region,arn,direction],|r|r.get(0)).optional()?;
        let Some(saved) = saved else { return Ok(None); };
        serde_json::from_str(&saved)?
    };
    let configuration = &policy["TargetTrackingScalingPolicyConfiguration"];
    let expected = metric(required(policy, "ResourceId")?, configuration)?;
    let kafka = policy["ServiceNamespace"] == "kafka";
    if alarm["StateValue"] != "ALARM"
        || alarm["ActionsEnabled"] != true
        || !alarm["AlarmActions"]
            .as_array()
            .is_some_and(|actions| actions.contains(&policy["PolicyARN"]))
        || (expected.get("Metrics").is_none() && alarm["Period"] != 60)
        || alarm["EvaluationPeriods"]
            != if kafka {
                1
            } else if direction == "High" {
                3
            } else {
                15
            }
        || alarm["Threshold"].as_f64()
            != configuration["TargetValue"]
                .as_f64()
                .map(|v| v * if direction == "High" { 1.0 } else { 0.9 })
        || alarm["ComparisonOperator"]
            != if kafka {
                "GreaterThanOrEqualToThreshold"
            } else if direction == "High" {
                "GreaterThanThreshold"
            } else {
                "LessThanThreshold"
            }
        || ["Namespace", "MetricName", "Dimensions", "Statistic", "Unit", "Metrics"]
            .iter()
            .any(|key| alarm[*key] != expected[*key])
    {
        return Ok(None);
    }
    Ok(Some(alarm))
}

pub(super) fn requested(
    db: &Connection,
    ctx: &Context,
    policy: &Value,
    event: &Value,
    base: u64,
    remote: Option<&Value>,
) -> Result<Option<u64>, Error> {
    let mut selected = None;
    for direction in ["High","Low"] {
        if let Some(current) = alarm(db,ctx,policy,direction,remote)? {
            if current["AlarmName"] == event["AlarmName"] { selected=Some((direction,current)); break; }
        }
    }
    let Some((direction,current)) = selected else { return Ok(None); };
    let Some(measured) = measurement(&current) else {
        return Ok(None);
    };
    let configuration = &policy["TargetTrackingScalingPolicyConfiguration"];
    let target = configuration["TargetValue"].as_f64().expect("target");
    if policy["ServiceNamespace"] == "kafka" {
        return Ok((direction == "High" && measured >= target)
            .then(|| base.saturating_add(base.div_ceil(10).max(10))));
    }
    if direction == "High" {
        return Ok((measured > target).then(|| proposed(base, measured, target)));
    }
    if configuration["DisableScaleIn"] == true || measured >= target * 0.9 {
        return Ok(None);
    }
    let mut requested = proposed(base, measured, target);
    let mut stmt=db.prepare("SELECT document FROM application_scaling_policies WHERE account=?1 AND region=?2 AND resource=?3 AND json_extract(document,'$.PolicyType')='TargetTrackingScaling' AND COALESCE(json_extract(document,'$.TargetTrackingScalingPolicyConfiguration.DisableScaleIn'),0)=0")?;
    for row in stmt.query_map(
        params![ctx.account, ctx.region, required(policy, "ResourceId")?],
        |r| r.get::<_, String>(0),
    )? {
        let other: Value = serde_json::from_str(&row?)?;
        let Some(low) = alarm(db, ctx, &other, "Low", remote)? else {
            return Ok(None);
        };
        let Some(measured) = measurement(&low) else {
            return Ok(None);
        };
        let target = other["TargetTrackingScalingPolicyConfiguration"]["TargetValue"]
            .as_f64()
            .expect("target");
        if measured >= target * 0.9 {
            return Ok(None);
        }
        requested = requested.max(proposed(base, measured, target));
    }
    Ok(Some(requested))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn proportional_capacity_rounds_up_and_bootstraps_zero() {
        assert_eq!(proposed(3, 70.0, 50.0), 5);
        assert_eq!(proposed(3, 30.0, 50.0), 2);
        assert_eq!(proposed(3, 0.0, 50.0), 0);
        assert_eq!(proposed(0, 1000.0, 50.0), 1);
        assert_eq!(proposed(0, 0.0, 50.0), 0);
    }
}
