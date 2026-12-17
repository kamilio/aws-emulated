//! Log alarms share alarm state/actions and own one managed Logs scheduled query.
use super::*;
pub(super) mod evaluation;

pub(in crate::cloudwatch) fn put(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    discovery: bool,
) -> Result<Value, Error> {
    #[cfg(not(feature = "logs"))]
    {
        let _ = (db, ctx, input, discovery);
        return Err(Error::unsupported("Log alarms require the Logs feature"));
    }
    #[cfg(feature = "logs")]
    {
        let name = text(input, "AlarmName", 255)?;
        for key in input
            .as_object()
            .ok_or_else(|| invalid("Expected alarm object"))?
            .keys()
        {
            if !matches!(
                key.as_str(),
                "AlarmName"
                    | "AlarmDescription"
                    | "ScheduledQueryConfiguration"
                    | "ActionLogLineCount"
                    | "ActionLogLineRoleArn"
                    | "ActionsEnabled"
                    | "OKActions"
                    | "AlarmActions"
                    | "InsufficientDataActions"
                    | "QueryResultsToEvaluate"
                    | "QueryResultsToAlarm"
                    | "Threshold"
                    | "ComparisonOperator"
                    | "TreatMissingData"
                    | "Tags"
                    | "WarmUpConfiguration"
                    | "ActionConfiguration"
            ) {
                return Err(invalid(format!("Invalid log alarm field {key}")));
            }
        }
        if input.get("ActionConfiguration").is_some() {
            return Err(Error::unsupported("Log alarm action tag propagation"));
        }
        let count = input
            .get("ActionLogLineCount")
            .map(|v| {
                v.as_u64()
                    .filter(|n| *n <= 50)
                    .ok_or_else(|| invalid("ActionLogLineCount must be 0 to 50"))
            })
            .transpose()?
            .unwrap_or(0);
        if count > 0 {
            return Err(Error::unsupported(
                "Including log lines in alarm notifications",
            ));
        }
        let n = input["QueryResultsToEvaluate"]
            .as_u64()
            .filter(|n| (1..=100).contains(n))
            .ok_or_else(|| invalid("QueryResultsToEvaluate must be 1 to 100"))?;
        let m = input["QueryResultsToAlarm"]
            .as_u64()
            .filter(|m| *m > 0 && *m <= n)
            .ok_or_else(|| invalid("QueryResultsToAlarm must be 1 to QueryResultsToEvaluate"))?;
        let threshold = number(&input["Threshold"], "Threshold")?;
        let comparison = required(input, "ComparisonOperator")?;
        if !COMPARISONS.contains(&comparison) {
            return Err(invalid("Unsupported log alarm ComparisonOperator"));
        }
        let missing = input
            .get("TreatMissingData")
            .map(|v| {
                v.as_str()
                    .filter(|v| matches!(*v, "missing" | "ignore" | "breaching" | "notBreaching"))
                    .ok_or_else(|| invalid("Invalid TreatMissingData"))
            })
            .transpose()?
            .unwrap_or("missing");
        let enabled = input
            .get("ActionsEnabled")
            .map(|v| {
                v.as_bool()
                    .ok_or_else(|| invalid("ActionsEnabled must be Boolean"))
            })
            .transpose()?
            .unwrap_or(true);
        if input
            .get("AlarmDescription")
            .is_some_and(|v| v.as_str().is_none_or(|v| v.chars().count() > 1024))
        {
            return Err(invalid("AlarmDescription must be at most 1024 characters"));
        }
        let existing = match load(db, ctx, &name) {
            Ok(value) => Some(value),
            Err(e) if e.code == "ResourceNotFound" => None,
            Err(e) => return Err(e),
        };
        if existing
            .as_ref()
            .is_some_and(|a| composite::alarm_type(a) != "LogAlarm")
        {
            return Err(Error::new(
                "ValidationError",
                "An alarm of a different type already has this name",
            ));
        }
        let previous_arn = existing
            .as_ref()
            .and_then(|a| a["ScheduledQueryConfiguration"]["QueryARN"].as_str());
        let mut configuration = input
            .get("ScheduledQueryConfiguration")
            .filter(|v| v.is_object())
            .cloned()
            .ok_or_else(|| invalid("ScheduledQueryConfiguration is required"))?;
        for key in configuration.as_object().unwrap().keys() {
            if !matches!(
                key.as_str(),
                "QueryString"
                    | "LogGroupIdentifiers"
                    | "QueryARN"
                    | "ScheduledQueryRoleARN"
                    | "ScheduleConfiguration"
                    | "AggregationExpression"
                    | "Tags"
            ) {
                return Err(invalid(format!("Invalid scheduled query field {key}")));
            }
        }
        if configuration
            .get("QueryARN")
            .is_some_and(|v| v.as_str() != previous_arn)
        {
            return Err(invalid(
                "QueryARN must identify this alarm's managed scheduled query",
            ));
        }
        let expression = required(&configuration, "AggregationExpression")?;
        if expression.chars().count() > 2048 {
            return Err(invalid("AggregationExpression exceeds 2048 characters"));
        }
        evaluation::validate(expression)?;
        let schedule = configuration
            .get_mut("ScheduleConfiguration")
            .and_then(Value::as_object_mut)
            .ok_or_else(|| invalid("ScheduleConfiguration is required"))?;
        if schedule.keys().any(|key| {
            !matches!(
                key.as_str(),
                "ScheduleExpression" | "StartTimeOffset" | "EndTimeOffset"
            )
        }) {
            return Err(invalid("Unknown ScheduleConfiguration member"));
        }
        if schedule
            .get("ScheduleExpression")
            .and_then(Value::as_str)
            .is_none_or(|value| !(1..=256).contains(&value.chars().count()))
        {
            return Err(invalid(
                "ScheduleExpression must contain 1 to 256 characters",
            ));
        }
        let start = schedule
            .get("StartTimeOffset")
            .and_then(Value::as_u64)
            .filter(|value| (1..=2592000).contains(value))
            .ok_or_else(|| invalid("StartTimeOffset must be 1 to 2592000 seconds"))?;
        let end = schedule.entry("EndTimeOffset").or_insert(json!(0));
        if end.as_u64().is_none_or(|value| value >= start) {
            return Err(invalid(
                "EndTimeOffset must be nonnegative and less than StartTimeOffset",
            ));
        }
        if let Some(arn) = previous_arn {
            configuration["QueryARN"] = json!(arn);
        }
        let query_changed = existing.as_ref().is_none_or(|old| {
            [
                "QueryString",
                "LogGroupIdentifiers",
                "ScheduleConfiguration",
                "AggregationExpression",
            ]
            .iter()
            .any(|key| old["ScheduledQueryConfiguration"][*key] != configuration[*key])
        });
        let mut alarm = json!({"AlarmName":name,"AlarmArn":format!("arn:{}:cloudwatch:{}:{}:alarm:{name}",ctx.partition(),ctx.region,ctx.account),"AlarmConfigurationUpdatedTimestamp":now(),"ActionsEnabled":enabled,"QueryResultsToEvaluate":n,"QueryResultsToAlarm":m,"Threshold":threshold,"ComparisonOperator":comparison,"TreatMissingData":missing,"ActionLogLineCount":0});
        for key in ["AlarmDescription", "ActionLogLineRoleArn"] {
            if let Some(value) = input.get(key) {
                alarm[key] = value.clone();
            }
        }
        for field in ["AlarmActions", "OKActions", "InsufficientDataActions"] {
            let actions = input.get(field).cloned().unwrap_or(json!([]));
            for action in actions
                .as_array()
                .filter(|a| a.len() <= 5)
                .ok_or_else(|| invalid("At most five actions are allowed per state"))?
            {
                let prefix = format!("arn:{}:sns:{}:", ctx.partition(), ctx.region);
                let valid = action
                    .as_str()
                    .and_then(|arn| arn.strip_prefix(&prefix))
                    .and_then(|tail| tail.split_once(':'))
                    .is_some_and(|(account, name)| {
                        account.len() == 12
                            && account.bytes().all(|b| b.is_ascii_digit())
                            && !name.is_empty()
                            && !name.contains(':')
                    });
                if !valid {
                    return Err(Error::unsupported(
                        "Log alarm actions support same-region SNS topics",
                    ));
                }
            }
            alarm[field] = actions;
        }
        if let Some(warmup) = input.get("WarmUpConfiguration") {
            let fields = warmup
                .as_object()
                .ok_or_else(|| invalid("Invalid WarmUpConfiguration"))?;
            if fields.keys().any(|key| {
                !matches!(
                    key.as_str(),
                    "WarmUpPeriodDurationInMinutes" | "OnlyStartEvaluatingAfterWarmUpPeriodEnds"
                )
            }) || warmup["WarmUpPeriodDurationInMinutes"]
                .as_u64()
                .is_none_or(|n| !(1..=2880).contains(&n))
            {
                return Err(invalid("Warm-up duration must be 1 to 2880 minutes"));
            }
            if warmup
                .get("OnlyStartEvaluatingAfterWarmUpPeriodEnds")
                .is_some_and(|v| !v.is_boolean())
            {
                return Err(invalid(
                    "OnlyStartEvaluatingAfterWarmUpPeriodEnds must be Boolean",
                ));
            }
            alarm["WarmUpConfiguration"] = warmup.clone();
        }
        let tags = super::super::dashboards::tags(input.get("Tags"))?;
        if let Some(old) = &existing {
            for key in [
                "StateValue",
                "StateReason",
                "StateReasonData",
                "StateUpdatedTimestamp",
                "StateTransitionedTimestamp",
                "Local",
                "EvaluationState",
            ] {
                if let Some(value) = old.get(key) {
                    alarm[key] = value.clone();
                }
            }
        }
        if alarm["Local"].get("LogAlarmCreated").is_none() {
            alarm["Local"]["LogAlarmCreated"] = json!(now());
        }
        if query_changed {
            alarm["Local"]
                .as_object_mut()
                .expect("alarm local state")
                .retain(|key, _| matches!(key.as_str(), "LogAlarmCreated" | "LogAlarmWarmUpEnded"));
            alarm.as_object_mut().unwrap().remove("EvaluationState");
            alarm["Local"]["LogAlarmSince"] = json!(now());
            alarm["StateValue"] = json!("INSUFFICIENT_DATA");
            alarm["StateReason"] = json!("Unchecked: log alarm query configuration changed");
            alarm["StateUpdatedTimestamp"] = json!(now());
            alarm["StateTransitionedTimestamp"] = alarm["StateUpdatedTimestamp"].clone();
            alarm.as_object_mut().unwrap().remove("StateReasonData");
        }
        let query_arn = if existing
            .as_ref()
            .is_some_and(|old| old["ScheduledQueryConfiguration"] == configuration)
        {
            previous_arn.expect("existing managed query").to_owned()
        } else {
            crate::logs::upsert_log_alarm_query(db, ctx, &name, &configuration, previous_arn)?
        };
        configuration["QueryARN"] = json!(query_arn);
        alarm["ScheduledQueryConfiguration"] = configuration;
        db.execute("INSERT INTO cloudwatch_alarms(account,region,name,document,tags,remote_sns) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(account,region,name) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.region,name,alarm.to_string(),serde_json::to_string(&tags)?,discovery&&!cfg!(feature="sns")])?;
        history(
            db,
            ctx,
            &name,
            "ConfigurationUpdate",
            if existing.is_some() {
                "Log alarm updated"
            } else {
                "Log alarm created"
            },
            json!({"version":"1.0","type":if existing.is_some(){"Update"}else{"Create"},"updatedAlarm":public_alarm(alarm)}),
        )?;
        if query_changed {
            composite::propagate(db, ctx, HashSet::from([name]), None)?;
        }
        Ok(json!({}))
    }
}
pub(super) fn delete(db: &Connection, ctx: &Context, alarm: &Value) -> Result<(), Error> {
    #[cfg(feature = "logs")]
    {
        crate::logs::delete_log_alarm_query(
            db,
            ctx,
            required(&alarm["ScheduledQueryConfiguration"], "QueryARN")?,
        )
    }
    #[cfg(not(feature = "logs"))]
    {
        let _ = (db, ctx, alarm);
        Err(Error::unsupported(
            "Deleting managed log queries requires the Logs feature",
        ))
    }
}
