use super::*;

const FIELDS: &[&str] = &[
    "Targets",
    "TaskArn",
    "ServiceRoleArn",
    "TaskParameters",
    "TaskInvocationParameters",
    "Priority",
    "MaxConcurrency",
    "MaxErrors",
    "LoggingInfo",
    "Name",
    "Description",
    "CutoffBehavior",
    "AlarmConfiguration",
];

pub(super) fn is_action(action: &str) -> bool {
    matches!(
        action,
        "RegisterTaskWithMaintenanceWindow"
            | "GetMaintenanceWindowTask"
            | "DescribeMaintenanceWindowTasks"
            | "UpdateMaintenanceWindowTask"
            | "DeregisterTaskFromMaintenanceWindow"
    )
}

pub(super) fn references(window: &Value, target: &str) -> bool {
    window["_Tasks"].as_array().is_some_and(|tasks| {
        tasks.iter().any(|task| {
            task["Targets"].as_array().is_some_and(|targets| {
                targets.iter().any(|t| {
                    t["Key"] == "WindowTargetIds"
                        && t["Values"]
                            .as_array()
                            .is_some_and(|v| v.iter().any(|v| v == target))
                })
            })
        })
    })
}

fn string(value: &Value, min: usize, max: usize) -> Result<&str, Error> {
    value
        .as_str()
        .filter(|s| (min..=max).contains(&s.chars().count()))
        .ok_or_else(|| invalid("Invalid task string"))
}
fn choice(value: &Value, choices: &[&str]) -> Result<(), Error> {
    if value.as_str().is_some_and(|v| choices.contains(&v)) {
        Ok(())
    } else {
        Err(invalid("Invalid task enum value"))
    }
}
fn strings(value: &Value, min: usize, max: usize, count: usize) -> Result<(), Error> {
    let values = value
        .as_array()
        .filter(|v| v.len() <= count)
        .ok_or_else(|| invalid("Invalid task parameter values"))?;
    for v in values {
        string(v, min, max)?;
    }
    Ok(())
}
fn parameters(value: &Value, automation: bool, legacy: bool) -> Result<(), Error> {
    let map = value
        .as_object()
        .ok_or_else(|| invalid("Invalid task parameters"))?;
    if automation && !(1..=200).contains(&map.len()) {
        return Err(invalid("Invalid automation parameters"));
    }
    for (key, values) in map {
        if (automation && !(1..=50).contains(&key.len()))
            || (legacy && !(1..=255).contains(&key.len()))
        {
            return Err(invalid("Invalid parameter name"));
        }
        if legacy {
            let fields = values
                .as_object()
                .ok_or_else(|| invalid("Invalid task parameter"))?;
            if let Some(v) = fields.get("Values") {
                strings(v, 1, 255, usize::MAX)?;
            }
        } else {
            strings(
                values,
                usize::from(automation),
                if automation { 512 } else { usize::MAX },
                if automation { 50 } else { usize::MAX },
            )?;
        }
    }
    Ok(())
}
fn structure(value: &Value, kind: &str) -> Result<(), Error> {
    let fields = value
        .as_object()
        .ok_or_else(|| invalid(format!("Invalid {kind}")))?;
    for key in match kind {
        "LoggingInfo" => &["S3BucketName", "S3Region"][..],
        "AlarmConfiguration" => &["Alarms"][..],
        _ => &[],
    } {
        if !fields.contains_key(*key) {
            return Err(invalid(format!("Missing {key}")));
        }
    }
    for (key, value) in fields {
        match key.as_str() {
            "Parameters" => parameters(value, kind == "Automation", false)?,
            "CloudWatchOutputConfig" | "NotificationConfig" => structure(value, key)?,
            "CloudWatchOutputEnabled" | "IgnorePollAlarmFailure" => {
                if !value.is_boolean() {
                    return Err(invalid("Invalid task boolean"));
                }
            }
            "Alarms" => {
                let alarms = value
                    .as_array()
                    .filter(|v| v.len() == 1)
                    .ok_or_else(|| invalid("Exactly one alarm is required"))?;
                let name = string(&alarms[0]["Name"], 1, 255)?;
                if name.trim().is_empty() {
                    return Err(invalid("Invalid alarm name"));
                }
            }
            "TimeoutSeconds" => {
                if !value.as_u64().is_some_and(|n| (30..=2592000).contains(&n)) {
                    return Err(invalid("Invalid TimeoutSeconds"));
                }
            }
            "DocumentHashType" => choice(value, &["Sha256", "Sha1"])?,
            "NotificationType" => choice(value, &["Command", "Invocation"])?,
            "NotificationEvents" => {
                for event in value
                    .as_array()
                    .ok_or_else(|| invalid("Invalid NotificationEvents"))?
                {
                    choice(
                        event,
                        &[
                            "All",
                            "InProgress",
                            "Success",
                            "TimedOut",
                            "Cancelled",
                            "Failed",
                        ],
                    )?;
                }
            }
            "DocumentVersion" => {
                let version = string(value, 1, usize::MAX)?;
                if !["$LATEST", "$DEFAULT"].contains(&version)
                    && !(version.bytes().all(|v| v.is_ascii_digit()) && !version.starts_with('0'))
                {
                    return Err(invalid("Invalid DocumentVersion"));
                }
            }
            "Payload" => {
                let payload = string(value, 0, usize::MAX)?;
                if STANDARD
                    .decode(payload)
                    .map_err(|_| invalid("Invalid Lambda Payload"))?
                    .len()
                    > 4096
                {
                    return Err(invalid("Invalid Lambda Payload"));
                }
            }
            _ => {
                let (min, max) = match key.as_str() {
                    "Comment" => (0, 100),
                    "DocumentHash" => (0, 256),
                    "S3BucketName" | "OutputS3BucketName" => (3, 63),
                    "S3KeyPrefix" | "OutputS3KeyPrefix" => (0, 500),
                    "S3Region" => (3, 20),
                    "CloudWatchLogGroupName" => (1, 512),
                    "Input" => (0, 4096),
                    "Name" => (1, 80),
                    "ClientContext" => (1, 8000),
                    "Qualifier" => (1, 128),
                    _ => (0, usize::MAX),
                };
                string(value, min, max)?;
            }
        }
    }
    Ok(())
}
fn validate_task(window: &Value, task: &Value) -> Result<(), Error> {
    string(&task["TaskArn"], 1, 1600)?;
    choice(
        &task["TaskType"],
        &["RUN_COMMAND", "AUTOMATION", "STEP_FUNCTIONS", "LAMBDA"],
    )?;
    if !task["Priority"]
        .as_u64()
        .is_some_and(|n| n <= i32::MAX as u64)
    {
        return Err(invalid("Invalid Priority"));
    }
    for key in ["MaxConcurrency", "MaxErrors"] {
        if task.get(key).is_none() {
            return Err(invalid(format!("Missing {key}")));
        }
        if let Some(value) = task.get(key) {
            let text = string(value, 1, 7)?;
            let digits = text.strip_suffix('%').unwrap_or(text);
            let number = digits
                .parse::<u64>()
                .map_err(|_| invalid(format!("Invalid {key}")))?;
            if !digits.bytes().all(|v| v.is_ascii_digit())
                || (digits.len() > 1 && digits.starts_with('0'))
                || (key == "MaxConcurrency" && number == 0)
                || (text.ends_with('%') && number > 100)
            {
                return Err(invalid(format!("Invalid {key}")));
            }
        }
    }
    if let Some(v) = task.get("ServiceRoleArn") {
        string(v, 0, usize::MAX)?;
    }
    if let Some(v) = task.get("CutoffBehavior") {
        choice(v, &["CONTINUE_TASK", "CANCEL_TASK"])?;
    }
    if let Some(v) = task.get("TaskParameters") {
        parameters(v, false, true)?;
    }
    for key in ["LoggingInfo", "AlarmConfiguration"] {
        if let Some(v) = task.get(key) {
            structure(v, key)?;
        }
    }
    if let Some(v) = task.get("TaskInvocationParameters") {
        let fields = v
            .as_object()
            .ok_or_else(|| invalid("Invalid TaskInvocationParameters"))?;
        let expected = match task["TaskType"].as_str().expect("type") {
            "RUN_COMMAND" => "RunCommand",
            "AUTOMATION" => "Automation",
            "STEP_FUNCTIONS" => "StepFunctions",
            _ => "Lambda",
        };
        if fields.keys().any(|k| k != expected) {
            return Err(invalid("Invocation parameters do not match TaskType"));
        }
        for (kind, value) in fields {
            structure(value, kind)?;
        }
    }
    let targets = task.get("Targets").and_then(Value::as_array);
    if task["TaskType"] == "RUN_COMMAND" && targets.is_none_or(|t| t.is_empty()) {
        return Err(invalid("RUN_COMMAND tasks require Targets"));
    }
    if let Some(targets) = targets {
        for target in targets {
            let key = required(target, "Key")?;
            if key == "WindowTargetIds" {
                for id in target["Values"].as_array().expect("validated targets") {
                    if !window["_Targets"]
                        .as_array()
                        .expect("targets")
                        .iter()
                        .any(|t| t["WindowTargetId"] == *id)
                    {
                        return Err(missing());
                    }
                }
            } else if window["AllowUnassociatedTargets"] != true {
                return Err(invalid("Window does not allow unassociated targets"));
            }
        }
    }
    Ok(())
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    window: &mut Value,
) -> Result<Value, Error> {
    let window_id = required(input, "WindowId")?;
    if window.get("_Tasks").is_none() {
        window["_Tasks"] = json!([]);
    }
    if action == "DescribeMaintenanceWindowTasks" {
        let filters = input.get("Filters").cloned().unwrap_or(json!([]));
        let filters = filters
            .as_array()
            .filter(|f| f.len() <= 5)
            .ok_or_else(|| invalid("Invalid Filters"))?;
        for filter in filters {
            choice(
                &filter["Key"],
                &["WindowTaskId", "TaskArn", "Priority", "TaskType"],
            )?;
            strings(&filter["Values"], 1, usize::MAX, usize::MAX)?;
            if filter["Values"].as_array().expect("values").is_empty() {
                return Err(invalid("Missing filter values"));
            }
        }
        let tasks = window["_Tasks"]
            .as_array()
            .expect("tasks")
            .iter()
            .filter(|task| {
                filters.iter().all(|f| {
                    let actual = &task[f["Key"].as_str().expect("key")];
                    f["Values"].as_array().expect("values").iter().any(|v| {
                        v == actual
                            || (f["Key"] == "Priority"
                                && v.as_str() == Some(actual.to_string().as_str()))
                    })
                })
            })
            .map(|task| {
                let mut result = task.clone();
                result["Type"] = result
                    .as_object_mut()
                    .expect("task")
                    .remove("TaskType")
                    .expect("type");
                result
                    .as_object_mut()
                    .expect("task")
                    .remove("TaskInvocationParameters");
                result
            })
            .collect();
        return paginate(ctx, action, input, tasks, "Tasks");
    }
    if action == "RegisterTaskWithMaintenanceWindow" {
        let mut task = project(input, FIELDS);
        task["TaskType"] = json!(required(input, "TaskType")?);
        task["WindowId"] = json!(window_id);
        let task_id = uuid::Uuid::new_v4().to_string();
        task["WindowTaskId"] = json!(task_id);
        validate_targetless_input(input, &task)?;
        defaults(&mut task);
        validate_task(window, &task)?;
        window["_Tasks"].as_array_mut().expect("tasks").push(task);
        save(db, ctx, window)?;
        return Ok(json!({"WindowTaskId":task_id}));
    }
    let task_id = required(input, "WindowTaskId")?;
    let index = window["_Tasks"]
        .as_array()
        .expect("tasks")
        .iter()
        .position(|t| t["WindowTaskId"] == task_id)
        .ok_or_else(missing)?;
    let mut task = window["_Tasks"][index].clone();
    match action {
        "GetMaintenanceWindowTask" => Ok(task),
        "DeregisterTaskFromMaintenanceWindow" => {
            window["_Tasks"]
                .as_array_mut()
                .expect("tasks")
                .remove(index);
            save(db, ctx, window)?;
            Ok(json!({"WindowId":window_id,"WindowTaskId":task_id}))
        }
        "UpdateMaintenanceWindowTask" => {
            merge(&mut task, input, FIELDS, input["Replace"] == true);
            validate_targetless_input(input, &task)?;
            defaults(&mut task);
            validate_task(window, &task)?;
            window["_Tasks"][index] = task.clone();
            save(db, ctx, window)?;
            task.as_object_mut().expect("task").remove("TaskType");
            Ok(task)
        }
        _ => Err(Error::unsupported(action)),
    }
}
fn validate_targetless_input(input: &Value, task: &Value) -> Result<(), Error> {
    if task["Targets"].as_array().is_none_or(|v| v.is_empty())
        && (input.get("MaxConcurrency").is_some() || input.get("MaxErrors").is_some())
    {
        return Err(invalid(
            "Targetless tasks cannot specify MaxConcurrency or MaxErrors",
        ));
    }
    Ok(())
}
fn defaults(task: &mut Value) {
    for (key, value) in [
        ("Priority", json!(1)),
        ("MaxConcurrency", json!("1")),
        ("MaxErrors", json!("1")),
        ("CutoffBehavior", json!("CONTINUE_TASK")),
    ] {
        if ["MaxConcurrency", "MaxErrors"].contains(&key)
            && task["Targets"].as_array().is_some_and(|v| !v.is_empty())
        {
            continue;
        }
        if task.get(key).is_none() {
            task[key] = value;
        }
    }
}
