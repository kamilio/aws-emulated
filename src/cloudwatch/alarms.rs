use super::{
    Connection, Context, Error, OptionalExtension, STATISTICS, Store, Value, cursor, dimensions,
    invalid, json, now, number, params, required, scope, text, token, unit,
};
use std::collections::{BTreeMap, HashSet};
#[cfg(feature = "discovery")]
mod discovered;
#[cfg(feature = "discovery")]
mod scaling;
mod scaling_policy;
mod rule;
mod suppression;
pub(super) mod mute;
pub(super) mod composite;
mod tracking;
pub(super) mod log;
pub use tracking::handle as service_tracking;
pub use scaling_policy::handle as service_scaling_policy;
#[cfg(feature = "discovery")]
pub use discovered::deliver as deliver_discovered;
const STATES: [&str; 3] = ["OK", "ALARM", "INSUFFICIENT_DATA"];
const COMPARISONS: [&str; 4] = [
    "GreaterThanThreshold",
    "GreaterThanOrEqualToThreshold",
    "LessThanThreshold",
    "LessThanOrEqualToThreshold",
];

fn public_alarm(mut alarm:Value)->Value {alarm.as_object_mut().expect("alarm").remove("Local");alarm}
fn missing(code: &str) -> Error {
    let mut e = Error::new(code, "The specified alarm does not exist");
    e.status = axum::http::StatusCode::NOT_FOUND;
    e
}
pub(crate) fn load(db: &Connection, ctx: &Context, name: &str) -> Result<Value, Error> {
    let saved: Option<String> = db
        .query_row(
            "SELECT document FROM cloudwatch_alarms WHERE account=?1 AND region=?2 AND name=?3",
            params![ctx.account, ctx.region, name],
            |r| r.get(0),
        )
        .optional()?;
    serde_json::from_str(&saved.ok_or_else(|| missing("ResourceNotFound"))?).map_err(Into::into)
}
fn save(db: &Connection, ctx: &Context, alarm: &Value) -> Result<(), Error> {
    db.execute(
        "UPDATE cloudwatch_alarms SET document=?4 WHERE account=?1 AND region=?2 AND name=?3",
        params![
            ctx.account,
            ctx.region,
            required(alarm, "AlarmName")?,
            alarm.to_string()
        ],
    )?;
    Ok(())
}
fn history(
    db: &Connection,
    ctx: &Context,
    name: &str,
    kind: &str,
    summary: &str,
    data: Value,
) -> Result<(), Error> {
    let alarm_type = match load(db, ctx, name) {
        Ok(alarm) => composite::alarm_type(&alarm),
        Err(error) if error.code == "ResourceNotFound" => "MetricAlarm",
        Err(error) => return Err(error),
    };
    history_typed(db,ctx,name,kind,summary,data,alarm_type)
}
fn contributor_history_data(notification:&Value,mut data:Value)->Value {
    if let Some(id)=notification.get("AlarmContributorId") {data["contributorId"]=id.clone();}
    if let Some(attributes)=notification.get("AlarmContributorAttributes") {data["contributorAttributes"]=attributes.clone();}
    data
}
fn history_typed(db: &Connection, ctx: &Context, name: &str, kind: &str, summary: &str, data: Value, alarm_type: &str) -> Result<(), Error> {
    db.execute("INSERT INTO cloudwatch_alarm_history(account,region,name,timestamp,kind,summary,data,alarm_type) VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",params![ctx.account,ctx.region,name,now(),kind,summary,data.to_string(),alarm_type])?;
    Ok(())
}

fn names(input: &Value) -> Result<Vec<String>, Error> {
    input["AlarmNames"]
        .as_array()
        .filter(|v| !v.is_empty() && v.len() <= 100)
        .ok_or_else(|| invalid("AlarmNames must contain 1 to 100 names"))?
        .iter()
        .map(|v| text(&json!({"AlarmName":v}), "AlarmName", 255))
        .collect()
}
fn page_limit(input: &Value) -> Result<usize, Error> {
    match input.get("MaxRecords") {
        None => Ok(100),
        Some(v) => v
            .as_u64()
            .filter(|v| *v > 0 && *v <= 100)
            .map(|v| v as usize)
            .ok_or_else(|| invalid("MaxRecords must be between 1 and 100")),
    }
}
fn iso(time: f64) -> String {
    chrono::DateTime::from_timestamp_millis((time * 1000.0) as i64)
        .expect("current timestamp")
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}
pub(super) fn put_bound(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    discovery: bool,
) -> Result<Value, Error> {
    let name = text(input, "AlarmName", 255)?;
    for field in [
        "ExtendedStatistic",
        "EvaluationCriteria",
        "EvaluationInterval",
        "WarmUpConfiguration",
        "ActionConfiguration",
    ] {
        if input.get(field).is_some() {
            return Err(Error::unsupported(
                format!("CloudWatch alarm {field}").as_str(),
            ));
        }
    }
    validate_window(input)?;
    let period = if input.get("Metrics").is_some() {
        for key in ["Namespace", "MetricName", "Dimensions", "Period", "Unit", "Statistic", "ExtendedStatistic"] {
            if input.get(key).is_some() { return Err(invalid("Metrics cannot be combined with individual metric fields")); }
        }
        super::math::Plan::for_alarm(input, ctx)?.alarm_period()
    } else {
        input.get("Period").map(|_| super::period(input)).transpose()?.unwrap_or(60)
    };
    if period < 60 && ![10, 20, 30].contains(&period) {
        return Err(invalid("Alarm Period must be 10, 20, 30, or a positive multiple of 60"));
    }
    let periods = input["EvaluationPeriods"]
        .as_i64()
        .filter(|v| *v > 0)
        .ok_or_else(|| invalid("EvaluationPeriods must be positive"))?;
    let max_window = if period < 3600 { 86400 } else { 604800 };
    if period.checked_mul(periods).is_none_or(|v| v > max_window) {
        return Err(invalid(
            "Alarm evaluation window exceeds its supported duration",
        ));
    }
    if input
        .get("DatapointsToAlarm")
        .is_some_and(|v| !v.as_i64().is_some_and(|v| v > 0 && v <= periods))
    {
        return Err(invalid(
            "DatapointsToAlarm must be between 1 and EvaluationPeriods",
        ));
    }
    let anomaly=input.get("ThresholdMetricId").is_some();
    let threshold=if anomaly {
        if input.get("Threshold").is_some() || input.get("Metrics").is_none() {return Err(invalid("Anomaly alarms require Metrics and exclude Threshold"));}
        0.0
    }else{number(&input["Threshold"],"Threshold")?};
    let comparison=required(input,"ComparisonOperator")?;
    if if anomaly {!matches!(comparison,"LessThanLowerThreshold"|"GreaterThanUpperThreshold"|"LessThanLowerOrGreaterThanUpperThreshold")}else{!COMPARISONS.contains(&comparison)} {
        return Err(invalid("ComparisonOperator does not match the alarm threshold type"));
    }
    let missing = input
        .get("TreatMissingData")
        .map(|v| {
            v.as_str()
                .filter(|v| matches!(*v, "breaching" | "notBreaching" | "missing" | "ignore"))
                .ok_or_else(|| invalid("Invalid TreatMissingData"))
        })
        .transpose()?
        .unwrap_or("missing");
    let enabled = input
        .get("ActionsEnabled")
        .map(|v| {
            v.as_bool()
                .ok_or_else(|| invalid("ActionsEnabled must be a boolean"))
        })
        .transpose()?
        .unwrap_or(true);
    if input
        .get("AlarmDescription")
        .is_some_and(|v| !v.as_str().is_some_and(|v| v.len() <= 1024))
    {
        return Err(invalid("AlarmDescription must be at most 1024 characters"));
    }
    if input
        .get("EvaluateLowSampleCountPercentile")
        .is_some_and(|v| {
            !v.as_str()
                .is_some_and(|v| matches!(v, "evaluate" | "ignore"))
        })
    {
        return Err(invalid("Invalid EvaluateLowSampleCountPercentile"));
    }
    let mut alarm = json!({"AlarmName":name,"AlarmArn":format!("arn:{}:cloudwatch:{}:{}:alarm:{name}",ctx.partition(),ctx.region,ctx.account),"AlarmConfigurationUpdatedTimestamp":now(),"ActionsEnabled":enabled,"EvaluationPeriods":periods,"Threshold":threshold,"ComparisonOperator":comparison,"TreatMissingData":missing});
    if anomaly {alarm.as_object_mut().unwrap().remove("Threshold");alarm["ThresholdMetricId"]=input["ThresholdMetricId"].clone();}
    if let Some(queries) = input.get("Metrics") {
        alarm["Metrics"] = queries.clone();
    } else {
        alarm["Namespace"] = json!(text(input, "Namespace", 255)?);
        alarm["MetricName"] = json!(text(input, "MetricName", 255)?);
        let statistic = required(input, "Statistic")?;
        if !STATISTICS.contains(&statistic) { return Err(invalid("Invalid Statistic")); }
        alarm["Statistic"] = json!(statistic);
        alarm["Dimensions"] = dimensions(input)?;
        alarm["Period"] = json!(period);
        unit(input)?;
    }
    if let Some(window)=input.get("EvaluationWindow") {alarm["EvaluationWindow"]=window.clone();}
    for key in [
        "AlarmDescription",
        "Unit",
        "DatapointsToAlarm",
        "EvaluateLowSampleCountPercentile",
    ] {
        if let Some(value) = input.get(key) {
            alarm[key] = value.clone();
        }
    }
    let prefix = format!(
        "arn:{}:sns:{}:",
        ctx.partition(),
        ctx.region
    );
    for field in ["AlarmActions", "OKActions", "InsufficientDataActions"] {
        let actions = input.get(field).cloned().unwrap_or(json!([]));
        for action in actions
            .as_array()
            .filter(|v| v.len() <= 5)
            .ok_or_else(|| invalid("At most 5 actions are allowed per state"))?
        {
            let arn = action
                .as_str()
                .ok_or_else(|| invalid("Alarm actions must be ARNs"))?;
            let scaling_prefix = format!(
                "arn:{}:autoscaling:{}:{}:scalingPolicy:",
                ctx.partition(),
                ctx.region,
                ctx.account
            );
            let scaling = arn.starts_with(&scaling_prefix) && scaling_policy::resource(arn).is_some();
            if anomaly && scaling {return Err(invalid("Anomaly detection alarms cannot have Auto Scaling actions"));}
            let sns = arn.strip_prefix(&prefix).and_then(|v|v.split_once(':'))
                .is_some_and(|(account,name)|account.len()==12 && account.bytes().all(|b|b.is_ascii_digit()) && !name.is_empty() && !name.contains(':'));
            if !sns && !scaling {
                return Err(Error::unsupported(
                    "Only same-region SNS topics and scaling actions in the alarm's account and region are supported",
                ));
            }
        }
        alarm[field] = actions;
    }
    let tags = super::dashboards::tags(input.get("Tags"))?;
    let existing = match load(db, ctx, &name) {
        Ok(value) => Some(value),
        Err(e) if e.code == "ResourceNotFound" => None,
        Err(e) => return Err(e),
    };
    if existing.as_ref().is_some_and(|a| composite::alarm_type(a) != "MetricAlarm") {
        return Err(Error::new("ValidationError", "An alarm of a different type already has this name"));
    }
    if let Some(existing) = &existing {
        for key in [
            "StateValue",
            "StateReason",
            "StateReasonData",
            "StateUpdatedTimestamp",
            "StateTransitionedTimestamp",
        ] {
            if let Some(value) = existing.get(key) {
                alarm[key] = value.clone();
            }
        }
    } else {
        alarm["StateValue"] = json!("INSUFFICIENT_DATA");
        alarm["StateReason"] = json!("Unchecked: Initial alarm creation");
        alarm["StateUpdatedTimestamp"] = json!(now());
        alarm["StateTransitionedTimestamp"] = alarm["StateUpdatedTimestamp"].clone();
    }
    let local_scaling: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='autoscaling_groups')", [], |r|r.get(0))?;
    let local_application_scaling: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='application_scaling_policies')", [], |r|r.get(0))?;
    db.execute("INSERT INTO cloudwatch_alarms(account,region,name,document,tags,remote_sns,remote_autoscaling,remote_applicationautoscaling) VALUES (?1,?2,?3,?4,?5,?6,?7,?8) ON CONFLICT(account,region,name) DO UPDATE SET document=excluded.document,evaluated_boundary=0,evaluated_sample=0",params![ctx.account,ctx.region,name,alarm.to_string(),serde_json::to_string(&tags)?,discovery && !cfg!(feature = "sns"),discovery && !local_scaling,discovery && !local_application_scaling])?;
    history(
        db,
        ctx,
        &name,
        "ConfigurationUpdate",
        if existing.is_some() {
            "Alarm updated"
        } else {
            "Alarm created"
        },
        json!({"version":"1.0","type":if existing.is_some(){"Update"}else{"Create"},"updatedAlarm":alarm}),
    )?;
    if existing.is_none() {
        composite::propagate(db,ctx,HashSet::from([name]),None)?;
    }
    Ok(json!({}))
}

pub(crate) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if matches!(action, "PutMetricAlarm" | "PutCompositeAlarm" | "PutLogAlarm" | "SetAlarmState" | "DeleteAlarms" | "EnableAlarmActions" | "DisableAlarmActions") {
        mute::reconcile(db, ctx)?;
    }
    match action {
        "PutMetricAlarm" => put_bound(db, ctx, input, false),
        "PutLogAlarm" => log::put(db,ctx,input,false),
        "DescribeAlarmContributors" => {let alarm=load(db,ctx,required(input,"AlarmName")?)?;if composite::alarm_type(&alarm)!="LogAlarm" {return Err(Error::unsupported("Contributors require a log alarm locally"));}log::evaluation::contributors(db,ctx,&alarm,input)},
        "PutCompositeAlarm" => composite::put(db, ctx, input, false),
        "DescribeAlarms" | "DescribeAlarmsForMetric" => describe(db, ctx, action, input),
        "DescribeAlarmHistory" => describe_history(db, ctx, input),
        "DeleteAlarms" | "EnableAlarmActions" | "DisableAlarmActions" => {
            let names = names(input)?;
            if action == "DeleteAlarms" { composite::validate_delete(db, ctx, &names)?; }
            for name in names {
                let mut alarm = match load(db, ctx, &name) {
                    Ok(value) => value,
                    Err(e) if e.code == "ResourceNotFound" => continue,
                    Err(e) => return Err(e),
                };
                if action == "DeleteAlarms" {
                    if composite::alarm_type(&alarm)=="LogAlarm" {log::delete(db,ctx,&alarm)?;}
                    history(
                        db,
                        ctx,
                        &name,
                        "ConfigurationUpdate",
                        "Alarm deleted",
                        json!({"version":"1.0","type":"Delete"}),
                    )?;
                    db.execute(
                        "DELETE FROM cloudwatch_alarms WHERE account=?1 AND region=?2 AND name=?3",
                        params![ctx.account, ctx.region, name],
                    )?;
                } else {
                    alarm["ActionsEnabled"] = json!(action == "EnableAlarmActions");
                    alarm["AlarmConfigurationUpdatedTimestamp"] = json!(now());
                    save(db, ctx, &alarm)?;
                    history(
                        db,
                        ctx,
                        &name,
                        "ConfigurationUpdate",
                        "Alarm actions updated",
                        json!({"version":"1.0","type":"Update","updatedAlarm":public_alarm(alarm)}),
                    )?;
                }
            }
            suppression::settle(db,ctx)?;
            Ok(json!({}))
        }
        "SetAlarmState" => {
            let name = required(input, "AlarmName")?;
            let mut alarm = load(db, ctx, name)?;
            let state = required(input, "StateValue")?;
            if !STATES.contains(&state) {
                return Err(invalid("Invalid StateValue"));
            }
            let reason = input["StateReason"].as_str()
                .filter(|v| v.chars().count() <= 1023)
                .ok_or_else(|| invalid("StateReason must be a string of at most 1023 characters"))?;

            let reason_data = input
                .get("StateReasonData")
                .map(|v| {
                    let value = v.as_str().filter(|v| v.chars().count() <= 4000).ok_or_else(|| {
                        Error::new(
                            "InvalidFormat",
                            "StateReasonData must be a JSON string of at most 4000 characters",
                        )
                    })?;
                    serde_json::from_str::<Value>(value).map_err(|_| {
                        Error::new("InvalidFormat", "StateReasonData must be valid JSON")
                    })?;
                    Ok::<_, Error>(value.to_owned())
                })
                .transpose()?;
            transition(db, ctx, &mut alarm, state, reason, reason_data)?;
            if composite::alarm_type(&alarm) != "MetricAlarm" { return Ok(json!({})); }
            let (_, sample) = metric(db, ctx, &alarm)?;
            let cadence = cadence(&alarm, super::math::alarm_period(&alarm, &ctx)?);
            db.execute("UPDATE cloudwatch_alarms SET evaluated_boundary=?4,evaluated_sample=?5 WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,name,(now() as i64/cadence)*cadence,sample])?;
            Ok(json!({}))
        }
        "TagResource" | "UntagResource" | "ListTagsForResource" => {
            let prefix = format!(
                "arn:{}:cloudwatch:{}:{}:alarm:",
                ctx.partition(),
                ctx.region,
                ctx.account
            );
            let name = required(input, "ResourceARN")?
                .strip_prefix(&prefix)
                .filter(|v| !v.is_empty())
                .ok_or_else(|| missing("ResourceNotFoundException"))?;
            let saved: Option<String> = db
                .query_row(
                    "SELECT tags FROM cloudwatch_alarms WHERE account=?1 AND region=?2 AND name=?3",
                    params![ctx.account, ctx.region, name],
                    |r| r.get(0),
                )
                .optional()?;
            let mut tags: BTreeMap<String, String> =
                serde_json::from_str(&saved.ok_or_else(|| missing("ResourceNotFoundException"))?)?;
            if action == "ListTagsForResource" {
                return Ok(
                    json!({"Tags":tags.into_iter().map(|(key,value)|json!({"Key":key,"Value":value})).collect::<Vec<_>>()}),
                );
            }
            if action == "TagResource" {
                if input.get("Tags").is_none() {
                    return Err(invalid("Tags is required"));
                }
                tags.extend(super::dashboards::tags(input.get("Tags"))?);
                if tags.len() > 50 {
                    return Err(invalid("An alarm can have at most 50 tags"));
                }
            } else {
                for key in input["TagKeys"]
                    .as_array()
                    .filter(|v| v.len() <= 50)
                    .ok_or_else(|| invalid("TagKeys must contain at most 50 entries"))?
                {
                    tags.remove(key.as_str().ok_or_else(|| invalid("Invalid tag key"))?);
                }
            }
            db.execute(
                "UPDATE cloudwatch_alarms SET tags=?4 WHERE account=?1 AND region=?2 AND name=?3",
                params![ctx.account, ctx.region, name, serde_json::to_string(&tags)?],
            )?;
            Ok(json!({}))
        }
        _ => Err(Error::unsupported(action)),
    }
}
fn describe(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let related = composite::related(db, ctx, input)?;
    let filter_names = input.get("AlarmNames").map(|_| names(input)).transpose()?;
    if filter_names.is_some() && input.get("AlarmNamePrefix").is_some() {
        return Err(invalid("AlarmNames and AlarmNamePrefix cannot be combined"));
    }
    let prefix = input
        .get("AlarmNamePrefix")
        .map(|v| v.as_str().ok_or_else(|| invalid("Invalid AlarmNamePrefix")))
        .transpose()?
        .unwrap_or("");
    let state = input
        .get("StateValue")
        .map(|v| {
            v.as_str()
                .filter(|v| STATES.contains(v))
                .ok_or_else(|| invalid("Invalid StateValue"))
        })
        .transpose()?;
    let action_prefix = input
        .get("ActionPrefix")
        .map(|v| v.as_str().ok_or_else(|| invalid("Invalid ActionPrefix")))
        .transpose()?;
    let types = alarm_types(input, related.is_some())?;
    let dims = if action == "DescribeAlarmsForMetric" {
        text(input, "Namespace", 255)?;
        text(input, "MetricName", 255)?;
        unit(input)?;
        if input
            .get("Statistic")
            .is_some_and(|v| !v.as_str().is_some_and(|v| STATISTICS.contains(&v)))
        {
            return Err(invalid("Invalid Statistic"));
        }
        if input
            .get("Period")
            .is_some_and(|v| !v.as_i64().is_some_and(|v| v > 0))
        {
            return Err(invalid("Period must be positive"));
        }
        Some(dimensions(input)?)
    } else {
        None
    };
    let mut statement = db.prepare(
        "SELECT document FROM cloudwatch_alarms WHERE account=?1 AND region=?2 ORDER BY name",
    )?;
    let mut alarms = Vec::new();
    for row in statement.query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))? {
        let alarm: Value = serde_json::from_str(&row?)?;
        let name = required(&alarm, "AlarmName")?;
        if !types.contains(&composite::alarm_type(&alarm))
            || related.as_ref().is_some_and(|names| !names.contains(name))
            || !name.starts_with(prefix)
            || filter_names
                .as_ref()
                .is_some_and(|v| !v.iter().any(|v| v == name))
            || state.is_some_and(|v| alarm["StateValue"] != v)
        {
            continue;
        }
        if action_prefix.is_some_and(|prefix| {
            !["OKActions", "AlarmActions", "InsufficientDataActions"]
                .iter()
                .any(|key| {
                    alarm[*key].as_array().is_some_and(|v| {
                        v.iter()
                            .any(|v| v.as_str().is_some_and(|v| v.starts_with(prefix)))
                    })
                })
        }) {
            continue;
        }
        if let Some(dims) = &dims {
            if composite::alarm_type(&alarm) != "MetricAlarm"
                || alarm["Namespace"] != input["Namespace"]
                || alarm["MetricName"] != input["MetricName"]
                || alarm["Dimensions"] != *dims
            {
                continue;
            }
            if ["Statistic", "ExtendedStatistic", "Period", "Unit"]
                .iter()
                .any(|k| input.get(*k).is_some_and(|v| alarm[*k] != *v))
            {
                continue;
            }
        }
        alarms.push(public_alarm(alarm));
    }
    if action == "DescribeAlarmsForMetric" {
        return Ok(json!({"MetricAlarms":alarms}));
    }
    let limit = page_limit(input)?;
    let scope = scope(ctx, action, input);
    let (offset, _) = cursor(input, &scope)?.unwrap_or((0, 0));
    let more = alarms.len().saturating_sub(offset) > limit;
    let mut result = json!({"MetricAlarms":[],"CompositeAlarms":[],"LogAlarms":[]});
    for alarm in alarms.into_iter().skip(offset).take(limit) {
        let field = match composite::alarm_type(&alarm) {"CompositeAlarm"=>"CompositeAlarms","LogAlarm"=>"LogAlarms",_=>"MetricAlarms"};
        result[field].as_array_mut().expect("alarms").push(alarm);
    }
    if more {
        result["NextToken"] = token(&scope, offset + limit, 0);
    }
    Ok(result)
}
fn alarm_types(input: &Value, relationships: bool) -> Result<Vec<&str>, Error> {
    let Some(types) = input.get("AlarmTypes") else {
        return Ok(if relationships { vec!["MetricAlarm", "CompositeAlarm", "LogAlarm"] } else { vec!["MetricAlarm"] });
    };
    let types = types.as_array().ok_or_else(|| invalid("Invalid AlarmTypes"))?;
    if types.is_empty() { return Ok(vec!["MetricAlarm"]); }
    types.iter().map(|v| v.as_str().filter(|v| matches!(*v,"MetricAlarm"|"CompositeAlarm"|"LogAlarm")).ok_or_else(|| invalid("Invalid AlarmTypes"))).collect()
}
fn describe_history(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let contributor=input.get("AlarmContributorId").map(|v|v.as_str().filter(|s|!s.is_empty()&&s.len()<=16).ok_or_else(||invalid("Invalid AlarmContributorId"))).transpose()?;
    let limit = page_limit(input)?;
    let start = input
        .get("StartDate")
        .map(|v| number(v, "StartDate"))
        .transpose()?
        .unwrap_or(now() - 30.0 * 86400.0)
        .max(now() - 30.0 * 86400.0);
    let end = input
        .get("EndDate")
        .map(|v| number(v, "EndDate"))
        .transpose()?
        .unwrap_or(f64::MAX);
    let ascending = match input.get("ScanBy") {
        None => false,
        Some(v) if v == "TimestampDescending" => false,
        Some(v) if v == "TimestampAscending" => true,
        _ => return Err(invalid("Invalid ScanBy")),
    };
    let kind = input
        .get("HistoryItemType")
        .map(|v| {
            v.as_str()
                .filter(|v| {
                    matches!(
                        *v,
                        "ConfigurationUpdate"
                            | "StateUpdate"
                            | "Action"
                            | "AlarmContributorAction"
                            | "AlarmContributorStateUpdate"
                    )
                })
                .ok_or_else(|| invalid("Invalid HistoryItemType"))
        })
        .transpose()?;
    let name = input
        .get("AlarmName")
        .map(|v| v.as_str().ok_or_else(|| invalid("Invalid AlarmName")))
        .transpose()?;
    let types = alarm_types(input, false)?;
    let scope = scope(ctx, "DescribeAlarmHistory", input);
    let (offset, watermark) = cursor(input, &scope)?.unwrap_or((
        0,
        db.query_row(
            "SELECT COALESCE(MAX(id),0) FROM cloudwatch_alarm_history",
            [],
            |r| r.get(0),
        )?,
    ));
    let mut statement=db.prepare(&format!("SELECT name,timestamp,kind,summary,data,alarm_type FROM cloudwatch_alarm_history WHERE account=?1 AND region=?2 AND timestamp>=?3 AND timestamp<=?4 AND (?5 IS NULL OR name=?5) AND (?6 IS NULL OR kind=?6) AND id<=?7 AND alarm_type IN (SELECT value FROM json_each(?10)) AND (?11 IS NULL OR (alarm_type='LogAlarm' AND json_extract(data,'$.contributorId')=?11)) ORDER BY id {} LIMIT ?8 OFFSET ?9",if ascending{"ASC"}else{"DESC"}))?;
    let mut rows=statement.query_map(params![ctx.account,ctx.region,start,end,name,kind,watermark,(limit+1) as i64,offset as i64,serde_json::to_string(&types)?,contributor],|r|Ok(json!({"AlarmName":r.get::<_,String>(0)?,"AlarmType":r.get::<_,String>(5)?,"Timestamp":r.get::<_,f64>(1)?,"HistoryItemType":r.get::<_,String>(2)?,"HistorySummary":r.get::<_,String>(3)?,"HistoryData":r.get::<_,String>(4)?})))?.collect::<Result<Vec<_>,_>>()?;
    for row in &mut rows {
        let data:Value=serde_json::from_str(row["HistoryData"].as_str().expect("history data"))?;
        if let Some(id)=data.get("contributorId") {row["AlarmContributorId"]=id.clone();}
        if let Some(attributes)=data.get("contributorAttributes") {row["AlarmContributorAttributes"]=attributes.clone();}
    }
    let more = rows.len() > limit;
    rows.truncate(limit);
    let mut result = json!({"AlarmHistoryItems":rows});
    if more {
        result["NextToken"] = token(&scope, offset + limit, watermark);
    }
    Ok(result)
}

fn transition(db: &Connection, ctx: &Context, alarm: &mut Value, state: &str, reason: &str, reason_data: Option<String>) -> Result<(), Error> {
    let changed = alarm["StateValue"] != state;
    transition_inner(db,ctx,alarm,state,reason,reason_data)?;
    if changed { composite::propagate(db,ctx,HashSet::from([required(alarm,"AlarmName")?.to_owned()]),None)?; }
    Ok(())
}
fn transition_inner(
    db: &Connection,
    ctx: &Context,
    alarm: &mut Value,
    state: &str,
    reason: &str,
    reason_data: Option<String>,
) -> Result<(), Error> {
    let old = json!({"stateValue":alarm["StateValue"],"stateReason":alarm["StateReason"],"stateReasonData":alarm.get("StateReasonData").and_then(Value::as_str).and_then(|v|serde_json::from_str::<Value>(v).ok())});
    let changed = alarm["StateValue"] != state;
    alarm["StateValue"] = json!(state);
    alarm["StateReason"] = json!(reason);
    alarm["StateUpdatedTimestamp"] = json!(now());
    if let Some(data) = reason_data {
        alarm["StateReasonData"] = json!(data);
    } else {
        alarm
            .as_object_mut()
            .expect("alarm")
            .remove("StateReasonData");
    }
    if changed {
        alarm["StateTransitionedTimestamp"] = alarm["StateUpdatedTimestamp"].clone();
    }
    save(db, ctx, alarm)?;
    if !changed {
        return Ok(());
    }
    let name = required(alarm, "AlarmName")?;
    history(
        db,
        ctx,
        name,
        "StateUpdate",
        &format!(
            "Alarm updated from {} to {state}",
            old["stateValue"].as_str().expect("state")
        ),
        json!({"version":"1.0","oldState":old,"newState":{"stateValue":state,"stateReason":reason,"stateReasonData":alarm.get("StateReasonData").and_then(Value::as_str).and_then(|v|serde_json::from_str::<Value>(v).ok())}}),
    )?;
    if composite::alarm_type(alarm)=="CompositeAlarm" {
        suppression::transition(db,ctx,alarm,&old["stateValue"])
    } else { enqueue(db, ctx, alarm, &old["stateValue"], false) }
}
fn enqueue(
    db: &Connection,
    ctx: &Context,
    alarm: &Value,
    old_state: &Value,
    scaling_only: bool,
) -> Result<(), Error> {
    let name = required(alarm, "AlarmName")?;
    let state = required(alarm, "StateValue")?;
    let reason = alarm["StateReason"].as_str().expect("state reason");
    if alarm["ActionsEnabled"] != true || mute::muted(db, ctx, name)?
        || alarm["Local"]["LogAlarmGrouped"]==true && alarm.get("AlarmContributorId").is_none() {
        return Ok(());
    }
    let field = match state {
        "ALARM" => "AlarmActions",
        "OK" => "OKActions",
        _ => "InsufficientDataActions",
    };
    let mut trigger = json!({});
    for key in [
        "Metrics",
        "ScheduledQueryConfiguration",
        "QueryResultsToEvaluate",
        "QueryResultsToAlarm",
        "EvaluationWindow",
        "MetricName",
        "Namespace",
        "Statistic",
        "Unit",
        "Period",
        "EvaluationPeriods",
        "DatapointsToAlarm",
        "ComparisonOperator",
        "Threshold",
        "TreatMissingData",
        "EvaluateLowSampleCountPercentile",
    ] {
        if let Some(v) = alarm.get(key) {
            trigger[key] = v.clone();
        }
    }
    if composite::alarm_type(alarm)=="MetricAlarm" && alarm.get("Metrics").is_none() {
        trigger["StatisticType"] = json!("Statistic");
        trigger["Dimensions"] = json!(
            alarm["Dimensions"]
                .as_array()
                .unwrap_or(&Vec::new())
                .iter()
                .map(|v| json!({"name":v["Name"],"value":v["Value"]}))
                .collect::<Vec<_>>()
        );
    }
    let mut message=json!({"AlarmName":name,"AlarmDescription":alarm["AlarmDescription"],"AWSAccountId":ctx.account,"AlarmArn":alarm["AlarmArn"],"NewStateValue":state,"NewStateReason":reason,"StateChangeTime":iso(alarm["StateTransitionedTimestamp"].as_f64().unwrap_or_else(now)),"Region":ctx.region,"OldStateValue":old_state,"OKActions":alarm["OKActions"],"AlarmActions":alarm["AlarmActions"],"InsufficientDataActions":alarm["InsufficientDataActions"],"Trigger":trigger});
    if let Some(rule) = alarm.get("AlarmRule") {
        message.as_object_mut().expect("notification").remove("Trigger");
        message["AlarmRule"] = rule.clone();
        message["TriggeringChildren"] = composite::notification_children(db, ctx, alarm)?;
    }
    for key in ["AlarmContributorId","AlarmContributorAttributes"] {if let Some(value)=alarm.get(key) {message[key]=value.clone();}}
    let message = message.to_string();
    let subject = format!("{state}: \"{name}\" in {}", ctx.region)
        .chars()
        .take(100)
        .collect::<String>();
    let (remote_sns, remote_autoscaling, remote_applicationautoscaling): (bool, bool, bool) = db.query_row("SELECT remote_sns,remote_autoscaling,remote_applicationautoscaling FROM cloudwatch_alarms WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,name],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
    let mut targets = HashSet::new();
    let event = uuid::Uuid::new_v4().to_string();
    let mut scaled = false;
    for target in alarm[field].as_array().expect("actions") {
        let target = target.as_str().expect("ARN");
        let scaling = target.split(':').nth(2) == Some("autoscaling");
        if scaling_only && !scaling {
            continue;
        }
        if targets.insert(target) {
            // Scaling actions retain evaluated datapoints without changing SNS's wire payload.
            let payload = if scaling {
                let mut payload=json!({"Alarm":alarm,"EventId":event});
                if remote_autoscaling || remote_applicationautoscaling {
                    let revision:Option<String>=db.query_row("SELECT revision FROM cloudwatch_remote_tracking_alarms WHERE account=?1 AND region=?2 AND name=?3 AND policy=?4",params![ctx.account,ctx.region,name,target],|r|r.get(0)).optional()?;
                    if let Some(revision)=revision.filter(|v|!v.is_empty()) { payload["TrackingRevision"]=json!(revision); }
                }
                payload.to_string()
            } else {
                message.clone()
            };
            let scaling_resource = scaling_policy::resource(target);
            db.execute("INSERT INTO cloudwatch_alarm_actions(account,region,name,target,message,subject,available,remote_sns,event_id,remote_autoscaling,scaling_group,remote_applicationautoscaling) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",params![ctx.account,ctx.region,name,target,payload,subject,now(),remote_sns && !scaling,uuid::Uuid::new_v4().to_string(),remote_autoscaling && scaling_resource.is_some_and(|(application,_)|!application),scaling_resource.map(|(_,group)|group).unwrap_or_default(),remote_applicationautoscaling && scaling_resource.is_some_and(|(application,_)|application)])?;
            scaled |= scaling;
        }
    }
    if scaled {
        db.execute("INSERT INTO cloudwatch_scaling_firings(account,region,name,last) VALUES(?1,?2,?3,?4) ON CONFLICT(account,region,name) DO UPDATE SET last=excluded.last",params![ctx.account,ctx.region,name,now()])?;
    }
    Ok(())
}
fn metric(db: &Connection, ctx: &Context, alarm: &Value) -> Result<(Option<i64>, i64), Error> {
    if alarm.get("Metrics").is_some() {
        return Ok((None, super::math::Plan::for_alarm(alarm, ctx)?.sample(db, ctx)?));
    }
    let spec = alarm;
    let id:Option<i64>=db.query_row("SELECT id FROM cloudwatch_metrics WHERE account=?1 AND region=?2 AND namespace=?3 AND name=?4 AND dimensions=?5",params![ctx.account,ctx.region,required(&spec,"Namespace")?,required(&spec,"MetricName")?,super::dimensions(&spec)?.to_string()],|r|r.get(0)).optional()?;
    let sample=db.query_row("SELECT COALESCE(MAX(id),0) FROM cloudwatch_samples WHERE metric=?1",[id],|r|r.get(0))?;
    Ok((id,sample))
}
fn validate_window(input:&Value)->Result<(),Error> {
    if let Some(window)=input.get("EvaluationWindow") {
        let window=window.as_object().filter(|w|w.len()==1).ok_or_else(||invalid("Specify one evaluation window"))?;
        if let Some(wall)=window.get("WallClockWindow") {
            let fields=wall.as_object().filter(|v|v.len()==1).ok_or_else(||invalid("WallClockWindow requires Timezone"))?;
            if fields.get("Timezone").and_then(Value::as_str)!=Some("UTC") {return Err(Error::unsupported("Wall-clock alarms currently support UTC timezone"));}
        } else if !window.get("SlidingWindow").is_some_and(|v|v.as_object().is_some_and(|o|o.is_empty())) {return Err(invalid("Invalid EvaluationWindow"));}
    }
    Ok(())
}

fn cadence(alarm: &Value, period: i64) -> i64 {
    if alarm["EvaluationWindow"].get("WallClockWindow").is_none()
        && period * alarm["EvaluationPeriods"].as_i64().expect("periods") > 86400 {
        3600
    } else if period < 60 { 10 } else { 60 }
}

fn evaluate(db: &Connection, ctx: &Context, alarm: &mut Value, id: Option<i64>, end: i64) -> Result<(), Error> {
    if let Some((state, reason, data)) = evaluation(db, ctx, alarm, id, end)? {
        transition_inner(db, ctx, alarm, state, &reason, data)?;
    }
    Ok(())
}

/// Evaluate metric data without changing alarm state, history, or notification queues.
#[cfg(feature = "route53")]
pub(crate) fn metric_health(db: &Connection, ctx: &Context, alarm: &Value) -> Result<&'static str, Error> {
    let (id, _) = metric(db, ctx, alarm)?;
    let end = now() as i64 / 60 * 60;
    Ok(evaluation(db, ctx, alarm, id, end)?.map(|result| result.0).unwrap_or("INSUFFICIENT_DATA"))
}

fn evaluation(
    db: &Connection,
    ctx: &Context,
    alarm: &Value,
    id: Option<i64>,
    end: i64,
) -> Result<Option<(&'static str, String, Option<String>)>, Error> {
    let spec = alarm.clone();
    let period = super::math::alarm_period(&spec, ctx)?;
    let n=alarm["EvaluationPeriods"].as_i64().expect("periods");
    let m=alarm["DatapointsToAlarm"].as_i64().unwrap_or(n);
    let wall=alarm["EvaluationWindow"].get("WallClockWindow").is_some();
    let end=if wall {end/period*period}else if cadence(alarm,period)==3600 {end/3600*3600}else{end};
    // DynamoDB metrics always retain state when data is missing, even when
    // the caller explicitly configured another missing-data policy.
    let dynamodb = spec["Namespace"] == "AWS/DynamoDB" || spec["Metrics"].as_array().is_some_and(|queries| {
        queries.iter().any(|query| query["ReturnData"] != false
            && query["MetricStat"]["Metric"]["Namespace"] == "AWS/DynamoDB")
    });
    let missing = if dynamodb { "ignore" } else { spec["TreatMissingData"].as_str().expect("missing policy") };
    let start=end-(n+if wall {0}else{2})*period;
    let statistic = if spec.get("Metrics").is_some() { "Value" } else { required(&spec,"Statistic")? };
    let mut raw = if spec.get("Metrics").is_some() {
        let plan = super::math::Plan::for_alarm(&spec, ctx)?;
        let mut evaluated = plan.evaluate(db, ctx, start as f64, end as f64, i64::MAX, Some(start), i64::MAX)?;
        let bands=plan.threshold.and_then(|index|evaluated[index].list.clone());
        let mut output = evaluated.remove(plan.alarm_index());
        if let Some(bands)=bands {
            output.points.retain_mut(|point|{
                let at=point["Timestamp"].as_i64().expect("bucket");
                if let (Some(lower),Some(upper))=(bands[0].get(&at),bands[1].get(&at)) {
                    point["Lower"]=json!(lower);point["Upper"]=json!(upper);true
                }else{false}
            });
        } else if plan.threshold.is_some() {output.points.clear();}
        if output.ambiguous_units {
            return Ok(Some(("INSUFFICIENT_DATA", "The metric contains multiple units; specify Unit for alarm evaluation".into(), None)));
        }
        output.points
    } else {
        let mut statement=db.prepare("SELECT CAST((timestamp-?1)/?2 AS INTEGER)*?2+?1,unit,SUM(sample_count),SUM(sum),MIN(minimum),MAX(maximum) FROM cloudwatch_samples WHERE metric=?3 AND timestamp>=?1 AND timestamp<?4 AND (?5 IS NULL OR unit=?5) AND (resolution=1 OR ?2>=60) GROUP BY 1,2 ORDER BY 1,2")?;
        statement.query_map(params![start,period,id,end,spec["Unit"].as_str()],|r|{let count:f64=r.get(2)?;let sum:f64=r.get(3)?;Ok(json!({"Timestamp":r.get::<_,i64>(0)?,"Unit":r.get::<_,String>(1)?,"SampleCount":count,"Sum":sum,"Minimum":r.get::<_,f64>(4)?,"Maximum":r.get::<_,f64>(5)?,"Average":sum/count}))})?.collect::<Result<Vec<_>,_>>()?
    };
    raw.reverse();
    let mut units=HashSet::new();let mut points=Vec::new();let mut oldest_age=0;
    for point in raw {
        units.insert(point["Unit"].clone().to_string());
        let timestamp=point["Timestamp"].as_i64().expect("timestamp");
        if points.len()<n as usize {oldest_age=(end-timestamp)/period;}
        let mut evaluated=json!({"timestamp":iso(timestamp as f64),"sampleCount":point["SampleCount"],"value":point[statistic]});
        if spec.get("ThresholdMetricId").is_some() {evaluated["lowerBound"]=point["Lower"].clone();evaluated["upperBound"]=point["Upper"].clone();}
        points.push(evaluated);
    }
    if units.len() > 1 {
        return Ok(Some(("INSUFFICIENT_DATA", "The metric contains multiple units; specify Unit for alarm evaluation".into(), None)));
    }
    points.truncate(n as usize);
    let threshold = alarm["Threshold"].as_f64().unwrap_or(0.0);
    let operator = required(alarm, "ComparisonOperator")?;
    let breaching = points
        .iter()
        .filter(|point| {
            let v = point["value"].as_f64().expect("value");
            match operator {
                "LessThanLowerThreshold"=>v<point["lowerBound"].as_f64().expect("lower band"),
                "GreaterThanUpperThreshold"=>v>point["upperBound"].as_f64().expect("upper band"),
                "LessThanLowerOrGreaterThanUpperThreshold"=>v<point["lowerBound"].as_f64().expect("lower band")||v>point["upperBound"].as_f64().expect("upper band"),
                "GreaterThanThreshold" => v > threshold,
                "GreaterThanOrEqualToThreshold" => v >= threshold,
                "LessThanThreshold" => v < threshold,
                _ => v <= threshold,
            }
        })
        .count() as i64;
    let absent = n - points.len() as i64;
    let not_breaching = points.len() as i64 - breaching;
    // Sparse metrics can breach without M real samples once the oldest breach
    // is M periods old and all newer observations also breach (or are missing).
    // A new isolated breach must first age; ignore/notBreaching do not use this rule.
    let aged_breach = missing == "missing"
        && absent > 0
        && breaching > 0
        && not_breaching == 0
        && oldest_age >= m;
    let state = if breaching >= m {
        "ALARM"
    } else if n - absent - breaching > n - m {
        "OK"
    } else {
        match missing {
            "breaching" => {
                if breaching + absent >= m {
                    "ALARM"
                } else {
                    "OK"
                }
            }
            "notBreaching" => "OK",
            "missing" | "ignore" if not_breaching > 0 => "OK",
            "missing" if aged_breach => "ALARM",
            "ignore" => return Ok(None),
            _ => "INSUFFICIENT_DATA",
        }
    };
    let threshold_label=if spec.get("ThresholdMetricId").is_some(){"anomaly detection band".to_owned()}else{threshold.to_string()};
    let reason = if aged_breach {
        format!(
            "The oldest breach is {oldest_age} periods old (required: {m}); all newer datapoints breached or were missing; {breaching} real breaches and {absent} missing datapoints"
        )
    } else {
        format!(
            "{breaching} of {n} evaluated datapoints breached threshold {threshold_label}; {absent} datapoints were missing (required: {m})"
        )
    };
    let data=json!({"version":"1.0","queryDate":iso(now()),"startDate":iso(start as f64),"statistic":statistic,"period":period,"threshold":alarm["Threshold"],"thresholdMetricId":alarm["ThresholdMetricId"],"recentDatapoints":points.iter().map(|p|p["value"].clone()).collect::<Vec<_>>(),"evaluatedDatapoints":points}).to_string();
    Ok(Some((state, reason, Some(data))))
}

/// Evaluate due alarms and atomically transfer pending notifications into SNS's outbox.
pub fn tick(store: &Store) -> Result<(), Error> {
    tick_at(store, now() as i64)
}

fn tick_at(store: &Store, at: i64) -> Result<(), Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    // Release expired mutes before evaluation can admit a new state transition.
    mute::tick(&tx)?;
    let rows = {
        let mut statement=tx.prepare("SELECT account,region,document,evaluated_boundary,evaluated_sample FROM cloudwatch_alarms ORDER BY account,region,name")?;
        statement
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, i64>(3)?,
                    r.get::<_, i64>(4)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    let mut changed = BTreeMap::<(String, String), HashSet<String>>::new();
    for (account, region, document, evaluated_boundary, evaluated_sample) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let mut alarm: Value = serde_json::from_str(&document)?;
        if composite::alarm_type(&alarm) == "CompositeAlarm" { continue; }
        if composite::alarm_type(&alarm) == "LogAlarm" {
            log::evaluation::evaluate(&tx,&ctx,&mut alarm)?;
            continue;
        }
        let period = super::math::alarm_period(&alarm, &ctx)?;
        let cadence = cadence(&alarm, period);
        let boundary = (at / cadence) * cadence;
        let (id, sample) = metric(&tx, &ctx, &alarm)?;
        if boundary != evaluated_boundary || (cadence != 3600 && sample != evaluated_sample) {
            let previous = alarm["StateValue"].clone();
            evaluate(&tx, &ctx, &mut alarm, id, boundary)?;
            if previous != alarm["StateValue"] {
                changed.entry((ctx.account.clone(),ctx.region.clone())).or_default().insert(required(&alarm,"AlarmName")?.to_owned());
            }
            tx.execute("UPDATE cloudwatch_alarms SET evaluated_boundary=?4,evaluated_sample=?5 WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,required(&alarm,"AlarmName")?,boundary,sample])?;
        }
        let actions = match alarm["StateValue"].as_str().expect("state") {
            "ALARM" => "AlarmActions",
            "OK" => "OKActions",
            _ => "InsufficientDataActions",
        };
        if alarm["ActionsEnabled"] == true
            && alarm[actions].as_array().expect("actions").iter().any(|v| {
                v.as_str()
                    .is_some_and(|v| v.split(':').nth(2) == Some("autoscaling"))
            })
        {
            let last: Option<f64> = tx.query_row("SELECT last FROM cloudwatch_scaling_firings WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,required(&alarm,"AlarmName")?],|r|r.get(0)).optional()?;
            if last.is_none_or(|last| now() >= last + 60.0) {
                enqueue(&tx, &ctx, &alarm, &alarm["StateValue"], true)?;
            }
        }
    }
    for ((account,region), names) in changed {
        let ctx = Context { account,region,endpoint:String::new(),identity:None,access_key:String::new() };
        composite::propagate(&tx,&ctx,names,None)?;
    }
    suppression::tick(&tx)?;
    #[cfg(any(
        feature = "sns",
        feature = "applicationautoscaling",
        feature = "autoscaling"
    ))]
    deliver(&tx)?;
    tx.commit()?;
    Ok(())
}
#[cfg(any(
    feature = "sns",
    feature = "applicationautoscaling",
    feature = "autoscaling"
))]
fn deliver(db: &Connection) -> Result<(), Error> {
    let rows = {
        let mut statement=db.prepare("SELECT id,account,region,name,target,message,subject,attempts,last_error,event_id FROM cloudwatch_alarm_actions WHERE remote_sns=0 AND remote_autoscaling=0 AND remote_applicationautoscaling=0 AND available<=?1 ORDER BY id LIMIT 100")?;
        statement
            .query_map([now()], |r| {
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
    #[cfg(any(feature = "applicationautoscaling", feature = "autoscaling"))]
    let batch = uuid::Uuid::new_v4().to_string();
    for (id, account, region, name, target, message, subject, attempts, previous_error, _event_id) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let alarm_type = composite::alarm_type(&serde_json::from_str::<Value>(&message)?);
        db.execute_batch("SAVEPOINT cloudwatch_action")?;
        let result = if target.split(':').nth(2) == Some("autoscaling")
            && scaling_policy::resource(&target).is_some_and(|(application,_)|!application)
        {
            #[cfg(feature = "autoscaling")]
            {
                let event: Value = serde_json::from_str(&message)?;
                crate::autoscaling_policy::execute(
                    db,
                    &ctx,
                    &target,
                    true,
                    None,
                    Some(&event),
                    Some(&batch),
                )
            }
            #[cfg(not(feature = "autoscaling"))]
            {
                Err(Error::new(
                    "ServiceDisabled",
                    "EC2 Auto Scaling is not enabled",
                ))
            }
        } else if target.split(':').nth(2) == Some("autoscaling") {
            #[cfg(feature = "applicationautoscaling")]
            {
                crate::applicationautoscaling::execute_policy(
                    db,
                    &ctx,
                    &target,
                    &serde_json::from_str(&message)?,
                    &batch,
                    false,
                    None,
                )
            }
            #[cfg(not(feature = "applicationautoscaling"))]
            {
                Err(Error::new(
                    "ServiceDisabled",
                    "Application Auto Scaling is not enabled",
                ))
            }
        } else {
            #[cfg(feature = "sns")]
            {
                let input = notification(
                    &ctx, &name, &target, &message, &subject,
                    if _event_id.is_empty() { format!("cloudwatch-alarm-{id}") } else { _event_id },
                );
                crate::sns::publish_service(db, &ctx, &input, 0).map(|_| ())
            }
            #[cfg(not(feature = "sns"))]
            {
                let _ = (&message, &subject);
                Err(Error::new("ServiceDisabled", "SNS is not enabled"))
            }
        };
        let notification=serde_json::from_str::<Value>(&message).unwrap_or(Value::Null);
        let action_kind=if notification.get("AlarmContributorId").is_some() {"AlarmContributorAction"}else{"Action"};
        match result {
            Ok(_) => {
                db.execute_batch("RELEASE cloudwatch_action")?;
                db.execute("DELETE FROM cloudwatch_alarm_actions WHERE id=?1", [id])?;
                history_typed(
                    db,
                    &ctx,
                    &name,
                    action_kind,
                    &format!("Successfully executed action {target}"),
                    contributor_history_data(&notification,json!({"version":"1.0","actionState":"Succeeded","notificationResource":target})),
                    alarm_type,
                )?;
            }
            Err(error) => {
                db.execute_batch("ROLLBACK TO cloudwatch_action; RELEASE cloudwatch_action")?;
                let message = error.to_string();
                if previous_error.as_deref() != Some(&message) {
                    history_typed(
                        db,
                        &ctx,
                        &name,
                        action_kind,
                        &format!("Failed to execute action {target}"),
                        contributor_history_data(&notification,json!({"version":"1.0","actionState":"Failed","notificationResource":target,"error":message})),
                        alarm_type,
                    )?;
                }
                db.execute("UPDATE cloudwatch_alarm_actions SET attempts=?2,available=?3,last_error=?4 WHERE id=?1",params![id,attempts.saturating_add(1),now()+((1_u64<<attempts.min(6)).min(60)) as f64,message])?;
            }
        }
    }
    Ok(())
}

#[cfg(any(feature = "sns", feature = "discovery"))]
fn notification(
    ctx: &Context,
    name: &str,
    target: &str,
    message: &str,
    subject: &str,
    event: String,
) -> Value {
    use sha2::{Digest, Sha256};
    let mut input = json!({"TopicArn":target,"Message":message,"Subject":subject,"Service":"cloudwatch",
        "SourceArn":format!("arn:{}:cloudwatch:{}:{}:alarm:{name}",ctx.partition(),ctx.region,ctx.account)});
    if target.ends_with(".fifo") {
        input["MessageGroupId"] = json!(format!(
            "{:x}",
            Sha256::digest(format!("{}:{}:{name}", ctx.account, ctx.region).as_bytes())
        ));
        input["MessageDeduplicationId"] = json!(event);
    }
    input
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dynamodb_missing_policy_and_multi_day_hourly_evaluation() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join(".work/cloudwatch-hourly-units").join(uuid::Uuid::new_v4().to_string());
        let store = Store::open(&root.join("state.sqlite")).unwrap();
        let ctx = Context { account:"000000000000".into(), region:"us-east-1".into(),
            endpoint:String::new(), identity:None, access_key:String::new() };
        let base = chrono::Utc::now().timestamp()/3600*3600;
        {
            let db = store.lock().unwrap();
            for policy in ["missing","ignore","breaching","notBreaching"] {
                for initial in ["OK","ALARM","INSUFFICIENT_DATA"] {
                    for query in [false,true] {
                        let name = format!("ddb-{policy}-{initial}-{query}");
                        let mut input = json!({"AlarmName":name,"Namespace":"AWS/DynamoDB","MetricName":"ThrottledRequests","Statistic":"Sum","Period":60,"EvaluationPeriods":1,"Threshold":0,"ComparisonOperator":"GreaterThanThreshold","TreatMissingData":policy});
                        if query {
                            for field in ["Namespace","MetricName","Statistic","Period"] {input.as_object_mut().unwrap().remove(field);}
                            input["Metrics"] = json!([{"Id":"m1","MetricStat":{"Metric":{"Namespace":"AWS/DynamoDB","MetricName":"ThrottledRequests"},"Period":60,"Stat":"Sum"},"ReturnData":true}]);
                        }
                        handle(&db,&ctx,"PutMetricAlarm",&input).unwrap();
                        let mut alarm=load(&db,&ctx,&name).unwrap();
                        alarm["StateValue"]=json!(initial);
                        let (id,_) = metric(&db,&ctx,&alarm).unwrap();
                        evaluate(&db,&ctx,&mut alarm,id,base).unwrap();
                        assert_eq!(alarm["StateValue"],initial,"{name}");
                        assert_eq!(alarm["TreatMissingData"],policy);
                    }
                }
            }
            // The documented ignore policy resolves to OK when the sparse
            // evaluation includes a real good sample. DynamoDB uses that policy.
            handle(&db,&ctx,"PutMetricAlarm",&json!({"AlarmName":"ddb-mixed","Namespace":"AWS/DynamoDB","MetricName":"Mixed","Statistic":"Sum","Period":60,"EvaluationPeriods":3,"DatapointsToAlarm":2,"Threshold":0,"ComparisonOperator":"GreaterThanThreshold","TreatMissingData":"notBreaching"})).unwrap();
            crate::cloudwatch::put(&db,&ctx,&json!({"Namespace":"AWS/DynamoDB","MetricData":[{"MetricName":"Mixed","Timestamp":base-30,"Value":0}]})).unwrap();
            let mut mixed=load(&db,&ctx,"ddb-mixed").unwrap();
            mixed["StateValue"]=json!("ALARM");
            let (id,_)=metric(&db,&ctx,&mixed).unwrap();
            evaluate(&db,&ctx,&mut mixed,id,base).unwrap();
            assert_eq!(mixed["StateValue"],"OK");
            for (name,period,count) in [("hourly",3600,25),("ordinary",60,1)] {
                handle(&db,&ctx,"PutMetricAlarm",&json!({"AlarmName":name,"Namespace":"Hourly","MetricName":name,"Statistic":"Sum","Period":period,"EvaluationPeriods":count,"DatapointsToAlarm":1,"Threshold":0,"ComparisonOperator":"GreaterThanThreshold","TreatMissingData":"notBreaching"})).unwrap();
            }
            // A point in the incomplete hour must not affect the multi-day alarm.
            crate::cloudwatch::put(&db,&ctx,&json!({"Namespace":"Hourly","MetricData":[{"MetricName":"hourly","Timestamp":base+60,"Value":1}]})).unwrap();
        }
        tick_at(&store,base+1800).unwrap();
        {
            let db=store.lock().unwrap();
            assert_eq!(load(&db,&ctx,"hourly").unwrap()["StateValue"],"OK");
            crate::cloudwatch::put(&db,&ctx,&json!({"Namespace":"Hourly","MetricData":[{"MetricName":"hourly","Timestamp":base-60,"Value":1},{"MetricName":"ordinary","Timestamp":base+1790,"Value":1}]})).unwrap();
        }
        tick_at(&store,base+1810).unwrap();
        {
            let db=store.lock().unwrap();
            assert_eq!(load(&db,&ctx,"hourly").unwrap()["StateValue"],"OK","late points cannot trigger intra-hour evaluation");
            assert_eq!(load(&db,&ctx,"ordinary").unwrap()["StateValue"],"ALARM","ordinary alarms still react to samples within a minute");
        }
        tick_at(&store,base+3600).unwrap();
        {
            let db=store.lock().unwrap();
            assert_eq!(load(&db,&ctx,"hourly").unwrap()["StateValue"],"ALARM");
        }
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn documented_sparse_data_decisions_and_breach_age() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join(".work/cloudwatch-missing-units")
            .join(uuid::Uuid::new_v4().to_string());
        let store = Store::open(&root.join("state.sqlite")).unwrap();
        let ctx = Context {
            account: "000000000000".into(),
            region: "us-east-1".into(),
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let end = chrono::Utc::now().timestamp() / 300 * 300;
        // AWS's missing-data tables: oldest to newest, X breaches, 0 does not,
        // '-' is absent. Retained state starts ALARM to distinguish it from OK.
        // https://docs.aws.amazon.com/AmazonCloudWatch/latest/monitoring/alarms-and-missing-data.html
        let cases = [
            (3, "0-X-X", ["OK", "OK", "OK", "OK"]),
            (3, "0----", ["OK", "OK", "OK", "OK"]),
            (3, "-----", ["INSUFFICIENT_DATA", "ALARM", "ALARM", "OK"]),
            (3, "0XX-X", ["ALARM", "ALARM", "ALARM", "ALARM"]),
            (3, "--X--", ["ALARM", "ALARM", "ALARM", "OK"]),
            (2, "0-X-X", ["ALARM", "ALARM", "ALARM", "ALARM"]),
            (2, "00X0X", ["ALARM", "ALARM", "ALARM", "ALARM"]),
            (2, "0-X--", ["OK", "OK", "ALARM", "OK"]),
            (2, "----0", ["OK", "OK", "ALARM", "OK"]),
            (2, "---X-", ["ALARM", "ALARM", "ALARM", "OK"]),
            (3, "----X", ["INSUFFICIENT_DATA", "ALARM", "ALARM", "OK"]),
            (3, "---X-", ["INSUFFICIENT_DATA", "ALARM", "ALARM", "OK"]),
            (3, "-X---", ["ALARM", "ALARM", "ALARM", "OK"]),
            (3, "X----", ["ALARM", "ALARM", "ALARM", "OK"]),
        ];
        let mut failures = Vec::new();
        for (index, (m, pattern, states)) in cases.into_iter().enumerate() {
            for (missing, expected) in ["missing", "ignore", "breaching", "notBreaching"]
                .into_iter()
                .zip(states)
            {
                let name = format!("case-{index}-{missing}");
                let mut data = Vec::new();
                for (slot, kind) in pattern.chars().enumerate() {
                    if kind != '-' {
                        data.push(json!({"MetricName":name,"Timestamp":end-(5-slot as i64)*300+1,"Value":if kind=='X' {10} else {0}}));
                    }
                }
                let db = store.lock().unwrap();
                if !data.is_empty() {
                    crate::cloudwatch::put(
                        &db,
                        &ctx,
                        &json!({"Namespace":"SparseAlarms","MetricData":data}),
                    )
                    .unwrap();
                }
                handle(&db, &ctx, "PutMetricAlarm", &json!({"AlarmName":name,"Namespace":"SparseAlarms","MetricName":name,"Statistic":"Average","Period":300,"EvaluationPeriods":3,"DatapointsToAlarm":m,"Threshold":5,"ComparisonOperator":"GreaterThanThreshold","TreatMissingData":missing})).unwrap();
                let mut alarm = load(&db, &ctx, &name).unwrap();
                alarm["StateValue"] = json!("ALARM");
                let (id, _) = metric(&db, &ctx, &alarm).unwrap();
                evaluate(&db, &ctx, &mut alarm, id, end).unwrap();
                if alarm["StateValue"] != expected {
                    failures.push(format!(
                        "M={m}, {pattern}, {missing}: expected {expected}, got {}",
                        alarm["StateValue"]
                    ));
                }
            }
        }
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }
}
