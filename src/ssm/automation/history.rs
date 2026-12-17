use super::*;

fn public(mut value: Value) -> Value {
    if let Some(object) = value.as_object_mut() {
        object.retain(|key, _| !key.starts_with('_'));
        if let Some(steps) = object
            .get_mut("StepExecutions")
            .and_then(Value::as_array_mut)
        {
            for step in steps {
                *step = public(step.take());
            }
        }
    }
    value
}

fn filter_field(key: &str, steps: bool) -> Option<&str> {
    match (steps, key) {
        (_, "StartTimeBefore" | "StartTimeAfter") => Some("ExecutionStartTime"),
        (true, "StepExecutionStatus") => Some("StepStatus"),
        (true, "StepExecutionId" | "StepName" | "Action") => Some(key),
        (true, "ParentStepExecutionId" | "ParentStepIteration" | "ParentStepIteratorValue") => {
            Some(key)
        }
        (false, "DocumentNamePrefix") => Some("DocumentName"),
        (false, "ExecutionStatus") => Some("AutomationExecutionStatus"),
        (false, "ExecutionId") => Some("AutomationExecutionId"),
        (false, "ParentExecutionId") => Some("ParentAutomationExecutionId"),
        (false, "CurrentAction" | "AutomationType" | "AutomationSubtype" | "OpsItemId") => {
            Some(key)
        }
        (false, "TagKey") => Some("_tags"),
        (false, "TargetResourceGroup") => Some("Targets"),
        _ => None,
    }
}

fn filtered(input: &Value, mut values: Vec<Value>, steps: bool) -> Result<Vec<Value>, Error> {
    let Some(filters) = input.get("Filters") else {
        return Ok(values);
    };
    let filters = filters
        .as_array()
        .filter(|v| !v.is_empty() && v.len() <= if steps { 6 } else { 10 })
        .ok_or_else(|| invalid("Invalid Filters"))?;
    for filter in filters {
        let key = required(filter, "Key")?;
        let field = filter_field(key, steps).ok_or_else(|| invalid("Unsupported filter key"))?;
        let entries = filter["Values"]
            .as_array()
            .filter(|v| !v.is_empty() && v.len() <= 10)
            .ok_or_else(|| invalid("Invalid filter values"))?;
        let mut dates = Vec::new();
        for entry in entries {
            let text = entry
                .as_str()
                .filter(|v| !v.is_empty())
                .ok_or_else(|| invalid("Invalid filter value"))?;
            if matches!(key, "StartTimeBefore" | "StartTimeAfter") {
                dates.push(
                    chrono::DateTime::parse_from_rfc3339(text)
                        .map_err(|_| invalid("Invalid filter date"))?
                        .timestamp_millis() as f64
                        / 1000.0,
                );
            }
        }
        values.retain(|value| {
            if !dates.is_empty() {
                return value[field].as_f64().is_some_and(|time| {
                    dates.iter().any(|date| {
                        if key == "StartTimeBefore" {
                            time < *date
                        } else {
                            time > *date
                        }
                    })
                });
            }
            entries.iter().any(|entry| match key {
                "DocumentNamePrefix" => value[field]
                    .as_str()
                    .is_some_and(|name| name.starts_with(entry.as_str().unwrap())),
                "TagKey" => value[field]
                    .as_array()
                    .or_else(|| value["Tags"].as_array())
                    .is_some_and(|tags| tags.iter().any(|tag| tag["Key"] == *entry)),
                "TargetResourceGroup" => value[field].as_array().is_some_and(|targets| {
                    targets.iter().any(|target| {
                        target["Key"] == "ResourceGroup"
                            && target["Values"]
                                .as_array()
                                .is_some_and(|v| v.contains(entry))
                    })
                }),
                "ParentStepExecutionId" => value["ParentStepDetails"]["StepExecutionId"] == *entry,
                "ParentStepIteration" => value["ParentStepDetails"]["Iteration"]
                    .as_u64()
                    .is_some_and(|v| entry.as_str().unwrap().parse::<u64>().ok() == Some(v)),
                "ParentStepIteratorValue" => value["ParentStepDetails"]["IteratorValue"] == *entry,
                _ => value[field] == *entry,
            })
        });
    }
    Ok(values)
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "GetAutomationExecution" {
        return Ok(
            json!({"AutomationExecution":public(super::load(db, ctx, required(input, "AutomationExecutionId")?)?)}),
        );
    }
    let steps = action == "DescribeAutomationStepExecutions";
    let values = if steps {
        let execution = super::load(db, ctx, required(input, "AutomationExecutionId")?)?;
        let mut values = execution["StepExecutions"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        if let Some(reverse) = input.get("ReverseOrder") {
            if reverse
                .as_bool()
                .ok_or_else(|| invalid("Invalid ReverseOrder"))?
            {
                values.reverse();
            }
        }
        filtered(input, values, true)?
            .into_iter()
            .map(public)
            .collect()
    } else {
        let mut stmt = db.prepare("SELECT document FROM ssm_automations WHERE account=?1 AND region=?2 ORDER BY json_extract(document,'$.ExecutionStartTime') DESC,id")?;
        let rows = stmt.query_map(params![ctx.account, ctx.region], |row| {
            row.get::<_, String>(0)
        })?;
        let mut values = Vec::new();
        for row in rows {
            values.push(serde_json::from_str(&row?)?);
        }
        filtered(input, values, false)?
            .into_iter()
            .map(|value| {
                let mut metadata = json!({});
                for key in [
                    "AutomationExecutionId",
                    "DocumentName",
                    "DocumentVersion",
                    "AutomationExecutionStatus",
                    "ExecutionStartTime",
                    "ExecutionEndTime",
                    "ExecutedBy",
                    "LogFile",
                    "Outputs",
                    "Mode",
                    "ParentAutomationExecutionId",
                    "CurrentStepName",
                    "CurrentAction",
                    "FailureMessage",
                    "TargetParameterName",
                    "Targets",
                    "TargetMaps",
                    "ResolvedTargets",
                    "MaxConcurrency",
                    "MaxErrors",
                    "Target",
                    "AutomationType",
                    "AlarmConfiguration",
                    "TriggeredAlarms",
                    "AutomationSubtype",
                    "ScheduledTime",
                    "Runbooks",
                    "OpsItemId",
                    "AssociationId",
                    "ChangeRequestName",
                ] {
                    if let Some(field) = value.get(key) {
                        metadata[key] = field.clone();
                    }
                }
                metadata
            })
            .collect()
    };
    let mut result = crate::ssm::page(ctx, action, input, values, 50)?;
    let values = result
        .as_object_mut()
        .unwrap()
        .remove("Parameters")
        .unwrap();
    result[if steps {
        "StepExecutions"
    } else {
        "AutomationExecutionMetadataList"
    }] = values;
    Ok(result)
}
