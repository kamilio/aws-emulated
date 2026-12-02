use super::*;

fn required<'a>(value: &'a Value, key: &str) -> Result<&'a str, Error> {
    value[key]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| invalid("Required metric field is missing"))
}
fn metric(group: &str, configuration: &Value) -> Result<Value, Error> {
    if let Some(specification) = configuration.get("PredefinedMetricSpecification") {
        if specification.as_object().is_none_or(|m| {
            m.keys()
                .any(|k| !["PredefinedMetricType", "ResourceLabel"].contains(&k.as_str()))
        }) {
            return Err(invalid("Invalid predefined metric specification"));
        }
        let kind = required(specification, "PredefinedMetricType")?;
        if kind == "ALBRequestCountPerTarget" {
            let label = required(specification, "ResourceLabel")?;
            let parts: Vec<_> = label.split('/').collect();
            if parts.len() != 6
                || parts[0] != "app"
                || parts[3] != "targetgroup"
                || parts.iter().any(|s| s.is_empty())
            {
                return Err(invalid(
                    "ResourceLabel must identify an application load balancer and target group",
                ));
            }
            return Ok(
                json!({"Namespace":"AWS/ApplicationELB","MetricName":"RequestCountPerTarget","Statistic":"Sum","Unit":"Count","Period":60,"Dimensions":[{"Name":"LoadBalancer","Value":parts[..3].join("/")},{"Name":"TargetGroup","Value":parts[3..].join("/")}]}),
            );
        }
        if specification.get("ResourceLabel").is_some() {
            return Err(invalid(
                "ResourceLabel is valid only for ALBRequestCountPerTarget",
            ));
        }
        let (name, unit) = match kind {
            "ASGAverageCPUUtilization" => ("CPUUtilization", "Percent"),
            "ASGAverageNetworkIn" => ("NetworkIn", "Bytes"),
            "ASGAverageNetworkOut" => ("NetworkOut", "Bytes"),
            _ => return Err(Error::unsupported("Predefined target tracking metric")),
        };
        return Ok(
            json!({"Namespace":"AWS/EC2","MetricName":name,"Statistic":"Average","Unit":unit,"Period":60,"Dimensions":[{"Name":"AutoScalingGroupName","Value":group}]}),
        );
    }
    let mut metric = configuration["CustomizedMetricSpecification"].clone();
    let fields = metric
        .as_object_mut()
        .ok_or_else(|| invalid("Invalid customized metric specification"))?;
    if fields.keys().any(|k| {
        ![
            "Namespace",
            "MetricName",
            "Statistic",
            "Unit",
            "Dimensions",
            "Period",
        ]
        .contains(&k.as_str())
    }) {
        return Err(invalid("Invalid customized metric field"));
    }
    fields.entry("Period").or_insert(json!(60));
    if ![10, 30, 60].contains(&metric["Period"].as_u64().unwrap_or(0)) {
        return Err(invalid("Metric period must be 10, 30 or 60 seconds"));
    }
    for key in ["Namespace", "MetricName"] {
        required(&metric, key)?;
    }
    if !["Average", "Minimum", "Maximum", "Sum", "SampleCount"]
        .contains(&required(&metric, "Statistic")?)
    {
        return Err(invalid("Invalid metric statistic"));
    }
    let dimensions = metric["Dimensions"]
        .as_array_mut()
        .ok_or_else(|| invalid("Invalid metric dimensions"))?;
    dimensions.sort_by(|a, b| a["Name"].as_str().cmp(&b["Name"].as_str()));
    Ok(metric)
}

pub fn validate(db: &Connection, ctx: &Context, policy: &Value) -> Result<(), Error> {
    let configuration = &policy["TargetTrackingConfiguration"];
    let group = required(policy, "AutoScalingGroupName")?;
    let arn = required(policy, "PolicyARN")?;
    let metric = metric(group, configuration)?;
    let mut statement = db.prepare("SELECT document FROM autoscaling_policies WHERE account=?1 AND region=?2 AND group_name=?3 AND arn<>?4 AND json_extract(document,'$.PolicyType')='TargetTrackingScaling'")?;
    for raw in statement.query_map(params![ctx.account, ctx.region, group, arn], |r| {
        r.get::<_, String>(0)
    })? {
        let other: Value = serde_json::from_str(&raw?)?;
        if metric == self::metric(group, &other["TargetTrackingConfiguration"])? {
            return Err(invalid(
                "Only one target tracking policy per metric is allowed for an Auto Scaling group",
            ));
        }
    }
    Ok(())
}

/// Desired managed alarms, independent of the process that owns CloudWatch.
pub fn definitions(policy: &Value) -> Result<Value, Error> {
    if policy["PolicyType"] != "TargetTrackingScaling" {
        return Ok(json!([]));
    }
    let configuration = &policy["TargetTrackingConfiguration"];
    let group = required(policy, "AutoScalingGroupName")?;
    let arn = required(policy, "PolicyARN")?;
    let metric = metric(group, configuration)?;
    let mut alarms = Vec::new();
    let id = arn
        .split(":scalingPolicy:")
        .nth(1)
        .expect("ARN")
        .split(':')
        .next()
        .expect("ID");
    for (direction, periods, factor) in [("High", 3, 1.0), ("Low", 15, 0.9)] {
        if direction == "Low" && configuration["DisableScaleIn"] == true {
            continue;
        }
        let suffix = format!("-Alarm{direction}-{id}");
        let prefix: String = format!("TargetTracking-{group}")
            .chars()
            .take(255 - suffix.len())
            .collect();
        let name = format!("{prefix}{suffix}");
        let mut alarm = metric.clone();
        alarm.as_object_mut().expect("metric").extend(json!({"AlarmName":name,"AlarmDescription":format!("DO NOT EDIT OR DELETE. For TargetTrackingScaling policy {} of Auto Scaling group {group}.",required(policy,"PolicyName")?),"EvaluationPeriods":periods,"Threshold":configuration["TargetValue"].as_f64().expect("target")*factor,"ComparisonOperator":if direction=="High"{"GreaterThanThreshold"}else{"LessThanThreshold"},"TreatMissingData":"missing","AlarmActions":[arn]}).as_object().expect("alarm").clone());
        alarms.push(json!({"Direction":direction,"Alarm":alarm}));
    }
    Ok(json!(alarms))
}

#[cfg(feature = "cloudwatch")]
pub fn put_alarms(db: &Connection, ctx: &Context, policy: &Value) -> Result<(), Error> {
    validate(db, ctx, policy)?;
    let arn = required(policy, "PolicyARN")?;
    let definitions = definitions(policy)?;
    let desired = definitions.as_array().expect("alarms");
    let owned = {
        let mut stmt = db.prepare("SELECT name FROM autoscaling_policy_alarms WHERE account=?1 AND region=?2 AND policy=?3")?;
        stmt.query_map(params![ctx.account, ctx.region, arn], |r| {
            r.get::<_, String>(0)
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for name in owned {
        if !desired.iter().any(|v| v["Alarm"]["AlarmName"] == name) {
            crate::cloudwatch::alarms::handle(
                db,
                ctx,
                "DeleteAlarms",
                &json!({"AlarmNames":[name]}),
            )?;
        }
    }
    for entry in desired {
        let alarm = &entry["Alarm"];
        let name = required(alarm, "AlarmName")?;
        let direction = required(entry, "Direction")?;
        let collision:bool = db.query_row("SELECT EXISTS(SELECT 1 FROM cloudwatch_alarms a WHERE a.account=?1 AND a.region=?2 AND a.name=?3 AND NOT EXISTS(SELECT 1 FROM autoscaling_policy_alarms m WHERE m.account=a.account AND m.region=a.region AND m.name=a.name AND m.policy=?4))",params![ctx.account,ctx.region,name,arn],|r|r.get(0))?;
        if collision {
            return Err(invalid(
                "A user alarm already uses the target tracking alarm name",
            ));
        }
        crate::cloudwatch::alarms::handle(db, ctx, "PutMetricAlarm", alarm)?;
        db.execute("INSERT INTO autoscaling_policy_alarms(account,region,name,policy,direction) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(account,region,name) DO UPDATE SET policy=excluded.policy,direction=excluded.direction",params![ctx.account,ctx.region,name,arn,direction])?;
    }
    db.execute(
        "DELETE FROM cloudwatch_alarm_actions WHERE account=?1 AND region=?2 AND target=?3",
        params![ctx.account, ctx.region, arn],
    )?;
    Ok(())
}

fn measurement(alarm: &Value) -> Option<f64> {
    let data: Value = serde_json::from_str(alarm["StateReasonData"].as_str()?).ok()?;
    let points = data["recentDatapoints"]
        .as_array()
        .filter(|p| !p.is_empty())?;
    points
        .iter()
        .map(|v| {
            v.as_f64()
                .filter(|v| v.is_finite() && *v >= 0.0)
                .map(|v| v / points.len() as f64)
        })
        .sum()
}
fn proposed(base: i64, measured: f64, target: f64) -> i64 {
    if base == 0 {
        i64::from(measured > target)
    } else {
        (base as f64 * (measured / target)).ceil() as i64
    }
}
fn alarm(
    db: &Connection,
    ctx: &Context,
    policy: &Value,
    direction: &str,
    remote: Option<&Value>,
) -> Result<Option<Value>, Error> {
    let alarm = if let Some(remote) = remote {
        let value = &remote[required(policy, "PolicyARN")?][direction];
        if !value.is_object() {
            return Ok(None);
        }
        value.clone()
    } else {
        let raw:Option<String> = db.query_row("SELECT a.document FROM cloudwatch_alarms a JOIN autoscaling_policy_alarms m ON a.account=m.account AND a.region=m.region AND a.name=m.name WHERE m.account=?1 AND m.region=?2 AND m.policy=?3 AND m.direction=?4",params![ctx.account,ctx.region,required(policy,"PolicyARN")?,direction],|r|r.get(0)).optional()?;
        let Some(raw) = raw else {
            return Ok(None);
        };
        let alarm: Value = serde_json::from_str(&raw)?;
        alarm
    };
    let configuration = &policy["TargetTrackingConfiguration"];
    let expected = metric(required(policy, "AutoScalingGroupName")?, configuration)?;
    if alarm["StateValue"] != "ALARM"
        || alarm["ActionsEnabled"] != true
        || !alarm["AlarmActions"]
            .as_array()
            .is_some_and(|a| a.contains(&policy["PolicyARN"]))
        || alarm["EvaluationPeriods"] != if direction == "High" { 3 } else { 15 }
        || alarm["Threshold"].as_f64()
            != configuration["TargetValue"]
                .as_f64()
                .map(|v| v * if direction == "High" { 1.0 } else { 0.9 })
        || alarm["ComparisonOperator"]
            != if direction == "High" {
                "GreaterThanThreshold"
            } else {
                "LessThanThreshold"
            }
        || [
            "Namespace",
            "MetricName",
            "Dimensions",
            "Statistic",
            "Unit",
            "Period",
        ]
        .iter()
        .any(|k| alarm[*k] != expected[*k])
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
    base: i64,
    remote: Option<&Value>,
) -> Result<Option<i64>, Error> {
    let direction = if let Some(remote) = remote {
        ["High", "Low"]
            .into_iter()
            .find(|d| {
                remote[policy["PolicyARN"].as_str().expect("ARN")][*d]["AlarmName"]
                    == event["AlarmName"]
            })
            .map(str::to_owned)
    } else {
        let direction:Option<String> = db.query_row("SELECT direction FROM autoscaling_policy_alarms WHERE account=?1 AND region=?2 AND name=?3 AND policy=?4",params![ctx.account,ctx.region,required(event,"AlarmName")?,required(policy,"PolicyARN")?],|r|r.get(0)).optional()?;
        direction
    };
    let Some(direction) = direction else {
        return Ok(None);
    };
    let Some(current) = alarm(db, ctx, policy, &direction, remote)? else {
        return Ok(None);
    };
    // Policy updates clear queued actions, but an RPC may already be in flight.
    // Its immutable event must still describe the current managed metric.
    if remote.is_some()
        && [
            "Namespace",
            "MetricName",
            "Dimensions",
            "Statistic",
            "Unit",
            "Period",
            "EvaluationPeriods",
            "Threshold",
            "ComparisonOperator",
        ]
        .iter()
        .any(|key| event[*key] != current[*key])
    {
        return Ok(None);
    }
    let Some(measured) = measurement(&current) else {
        return Ok(None);
    };
    let configuration = &policy["TargetTrackingConfiguration"];
    let target = configuration["TargetValue"].as_f64().expect("target");
    if direction == "High" {
        return Ok((measured > target).then(|| proposed(base, measured, target)));
    }
    if configuration["DisableScaleIn"] == true || measured >= target * 0.9 {
        return Ok(None);
    }
    let mut requested = proposed(base, measured, target);
    let mut statement = db.prepare("SELECT document FROM autoscaling_policies WHERE account=?1 AND region=?2 AND group_name=?3 AND json_extract(document,'$.PolicyType')='TargetTrackingScaling' AND COALESCE(json_extract(document,'$.Enabled'),1)=1 AND COALESCE(json_extract(document,'$.TargetTrackingConfiguration.DisableScaleIn'),0)=0")?;
    for raw in statement.query_map(
        params![
            ctx.account,
            ctx.region,
            required(policy, "AutoScalingGroupName")?
        ],
        |r| r.get::<_, String>(0),
    )? {
        let other: Value = serde_json::from_str(&raw?)?;
        let Some(low) = alarm(db, ctx, &other, "Low", remote)? else {
            return Ok(None);
        };
        let Some(measured) = measurement(&low) else {
            return Ok(None);
        };
        let target = other["TargetTrackingConfiguration"]["TargetValue"]
            .as_f64()
            .expect("target");
        if measured >= target * 0.9 {
            return Ok(None);
        }
        requested = requested.max(proposed(base, measured, target));
    }
    Ok(Some(requested))
}
