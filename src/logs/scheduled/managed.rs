//! CloudWatch owns the lifecycle; executions use the ordinary persisted Insights queue.
use super::*;

pub(super) fn customer_edit(document: &Value) -> Result<(), Error> {
    if document["scheduleType"] == "AWS_MANAGED" {
        return Err(invalid(
            "AWS-managed queries must be updated or deleted through their CloudWatch log alarm",
        ));
    }
    Ok(())
}

pub(crate) fn upsert_log_alarm_query(
    db: &Connection,
    ctx: &Context,
    alarm_name: &str,
    configuration: &Value,
    previous_arn: Option<&str>,
) -> Result<String, Error> {
    let aggregation = required(configuration, "AggregationExpression")?;
    let execution = query(
        configuration["QueryString"]
            .as_str()
            .ok_or_else(|| invalid("QueryString must be a string"))?,
        aggregation,
    )?;
    super::super::insights::validate_managed_query(db, ctx, &execution)?;
    let schedule = &configuration["ScheduleConfiguration"];
    let mut input = json!({"queryLanguage":"CWLI","queryString":configuration["QueryString"],
        "executionRoleArn":configuration["ScheduledQueryRoleARN"],"scheduleExpression":schedule["ScheduleExpression"],
        "startTimeOffset":schedule["StartTimeOffset"],"endTimeOffset":schedule.get("EndTimeOffset").cloned().unwrap_or(json!(0))});
    if let Some(groups) = configuration.get("LogGroupIdentifiers") {
        input["logGroupIdentifiers"] = groups.clone();
    }
    let action = if let Some(arn) = previous_arn {
        let (_, previous) = load(db, ctx, arn)?;
        if previous["scheduleType"] != "AWS_MANAGED" || previous["_logAlarmName"] != alarm_name {
            return Err(invalid("Scheduled query is not managed by this log alarm"));
        }
        input["identifier"] = json!(arn);
        "UpdateScheduledQuery"
    } else {
        input["name"] = json!(format!("aws-cloudwatch-{}", uuid::Uuid::new_v4()));
        if let Some(tags) = configuration.get("Tags") {
            let mut mapped = serde_json::Map::new();
            for tag in tags
                .as_array()
                .ok_or_else(|| invalid("Scheduled query Tags must be a list"))?
            {
                mapped.insert(
                    required(tag, "Key")?.to_owned(),
                    json!(
                        tag["Value"]
                            .as_str()
                            .ok_or_else(|| invalid("Tag Value must be a string"))?
                    ),
                );
            }
            input["tags"] = Value::Object(mapped);
        }
        "CreateScheduledQuery"
    };
    let result = put(db, ctx, action, &input, Some((alarm_name, aggregation)))?;
    Ok(required(&result, "scheduledQueryArn")?.to_owned())
}

pub(crate) fn delete_log_alarm_query(
    db: &Connection,
    ctx: &Context,
    query_arn: &str,
) -> Result<(), Error> {
    let (id, document) = match load(db, ctx, query_arn) {
        Ok(value) => value,
        Err(error) if error.code == "ResourceNotFoundException" => return Ok(()),
        Err(error) => return Err(error),
    };
    if document["scheduleType"] != "AWS_MANAGED" {
        return Err(invalid(
            "Cannot delete a customer-managed query through a log alarm",
        ));
    }
    db.execute("DELETE FROM logs_scheduled_queries WHERE id=?1", [id])?;
    Ok(())
}

pub(super) fn query(source: &str, aggregation: &str) -> Result<String, Error> {
    static AGGREGATION: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(
        r"(?i)^\s*(count\(\s*\*\s*\)|(?:avg|sum|min|max)\(\s*[@A-Za-z_][A-Za-z0-9_.]*\s*\))(?:\s+by\s+([@A-Za-z_][A-Za-z0-9_.]*(?:\s*,\s*[@A-Za-z_][A-Za-z0-9_.]*)*))?(?:\s*\|\s*sort\s+(asc|desc))?\s*$"
    ).expect("aggregation expression")
    });
    let capture = AGGREGATION
        .captures(aggregation)
        .ok_or_else(|| invalid("Unsupported log alarm aggregation expression"))?;
    let source = source.trim_end().trim_end_matches('|').trim_end();
    let mut expression = if source.is_empty() {
        format!("stats {} as alarmValue", &capture[1])
    } else {
        format!("{source} | stats {} as alarmValue", &capture[1])
    };
    if let Some(groups) = capture.get(2) {
        expression.push_str(" by ");
        expression.push_str(groups.as_str());
    }
    // CloudWatch applies contributor sorting after grouping and before its 500-contributor cutoff.
    Ok(expression)
}
