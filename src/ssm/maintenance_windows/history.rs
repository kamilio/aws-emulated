use super::*;

const EXECUTION: &[&str] = &[
    "WindowExecutionId",
    "TaskIds",
    "Status",
    "StatusDetails",
    "StartTime",
    "EndTime",
];
const TASK: &[&str] = &[
    "WindowExecutionId",
    "TaskExecutionId",
    "TaskArn",
    "ServiceRole",
    "Type",
    "TaskParameters",
    "Priority",
    "MaxConcurrency",
    "MaxErrors",
    "Status",
    "StatusDetails",
    "StartTime",
    "EndTime",
    "AlarmConfiguration",
    "TriggeredAlarms",
];
const INVOCATION: &[&str] = &[
    "WindowExecutionId",
    "TaskExecutionId",
    "InvocationId",
    "ExecutionId",
    "TaskType",
    "Parameters",
    "Status",
    "StatusDetails",
    "StartTime",
    "EndTime",
    "OwnerInformation",
    "WindowTargetId",
];

fn identifier<'a>(input: &'a Value, key: &str) -> Result<&'a str, Error> {
    let id = required(input, key)?;
    if id.len() != 36 || uuid::Uuid::parse_str(id).is_err() {
        return Err(invalid(format!("Invalid {key}")));
    }
    Ok(id)
}

fn filtered(input: &Value, values: Vec<Value>, executions: bool) -> Result<Vec<Value>, Error> {
    let Some(filters) = input.get("Filters") else {
        return Ok(values);
    };
    let filters = filters
        .as_array()
        .filter(|f| f.len() <= 5)
        .ok_or_else(|| invalid("Invalid Filters"))?;
    for filter in filters {
        let key = required(filter, "Key")?;
        if !(if executions {
            ["ExecutedBefore", "ExecutedAfter"].contains(&key)
        } else {
            key == "STATUS"
        }) {
            return Err(invalid("Unsupported filter key"));
        }
        let entries = filter["Values"]
            .as_array()
            .filter(|v| !v.is_empty())
            .ok_or_else(|| invalid("Missing filter values"))?;
        for entry in entries {
            let value = entry
                .as_str()
                .filter(|s| !s.is_empty() && s.len() <= 256)
                .ok_or_else(|| invalid("Invalid filter value"))?;
            if executions {
                chrono::DateTime::parse_from_rfc3339(value)
                    .map_err(|_| invalid("Invalid filter date"))?;
            } else if ![
                "PENDING",
                "IN_PROGRESS",
                "SUCCESS",
                "FAILED",
                "TIMED_OUT",
                "CANCELLING",
                "CANCELLED",
                "SKIPPED_OVERLAPPING",
            ]
            .contains(&value)
            {
                return Err(invalid("Invalid status filter"));
            }
        }
    }
    Ok(values
        .into_iter()
        .filter(|value| {
            filters.iter().all(|filter| {
                filter["Values"]
                    .as_array()
                    .expect("values")
                    .iter()
                    .any(|entry| {
                        if !executions {
                            return value["Status"] == *entry;
                        }
                        let time =
                            chrono::DateTime::parse_from_rfc3339(entry.as_str().expect("date"))
                                .expect("validated date")
                                .timestamp_millis() as f64
                                / 1000.0;
                        value["StartTime"].as_f64().is_some_and(|start| {
                            if filter["Key"] == "ExecutedBefore" {
                                start < time
                            } else {
                                start > time
                            }
                        })
                    })
            })
        })
        .collect())
}

pub(crate) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "DescribeMaintenanceWindowExecutions" {
        validate(action, input)?;
        let window_id = required(input, "WindowId")?;
        load(db, ctx, window_id)?;
        let mut stmt = db.prepare("SELECT document FROM ssm_window_executions WHERE account=?1 AND region=?2 AND window_id=?3 ORDER BY json_extract(document,'$.StartTime') DESC, execution_id")?;
        let rows = stmt.query_map(params![ctx.account, ctx.region, window_id], |row| {
            row.get::<_, String>(0)
        })?;
        let mut values = Vec::new();
        for row in rows {
            let doc: Value = serde_json::from_str(&row?)?;
            values.push(project(
                &doc,
                &[
                    "WindowId",
                    "WindowExecutionId",
                    "Status",
                    "StatusDetails",
                    "StartTime",
                    "EndTime",
                ],
            ));
        }
        return paginate(
            ctx,
            action,
            input,
            filtered(input, values, true)?,
            "WindowExecutions",
        );
    }
    let execution_id = identifier(input, "WindowExecutionId")?;
    let row: Option<String> = db.query_row("SELECT document FROM ssm_window_executions WHERE account=?1 AND region=?2 AND execution_id=?3", params![ctx.account, ctx.region, execution_id], |row| row.get(0)).optional()?;
    let mut execution: Value = serde_json::from_str(&row.ok_or_else(missing)?)?;
    match action {
        "GetMaintenanceWindowExecution" => return Ok(project(&execution, EXECUTION)),
        "CancelMaintenanceWindowExecution" => {
            if !["PENDING", "IN_PROGRESS", "CANCELLING"]
                .contains(&execution["Status"].as_str().unwrap_or(""))
            {
                return Err(Error::new(
                    "DoesNotExistException",
                    "Maintenance window execution is not running",
                ));
            }
            execution["Status"] = json!("CANCELLING");
            db.execute("UPDATE ssm_window_executions SET document=?1 WHERE account=?2 AND region=?3 AND execution_id=?4", params![execution.to_string(), ctx.account, ctx.region, execution_id])?;
            return Ok(json!({"WindowExecutionId":execution_id}));
        }
        "DescribeMaintenanceWindowExecutionTasks" => {
            let mut values = Vec::new();
            for task in execution["_Tasks"].as_array().into_iter().flatten() {
                let mut value = project(
                    task,
                    &[
                        "WindowExecutionId",
                        "TaskExecutionId",
                        "Status",
                        "StatusDetails",
                        "StartTime",
                        "EndTime",
                        "TaskArn",
                        "AlarmConfiguration",
                        "TriggeredAlarms",
                    ],
                );
                value["TaskType"] = task["Type"].clone();
                values.push(value);
            }
            return paginate(
                ctx,
                action,
                input,
                filtered(input, values, false)?,
                "WindowExecutionTaskIdentities",
            );
        }
        _ => {}
    }
    let task_id = identifier(input, "TaskId")?;
    let task = execution["_Tasks"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|task| task["TaskExecutionId"] == task_id)
        .ok_or_else(missing)?;
    match action {
        "GetMaintenanceWindowExecutionTask" => Ok(project(task, TASK)),
        "DescribeMaintenanceWindowExecutionTaskInvocations" => {
            let values = task["_Invocations"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|v| project(v, INVOCATION))
                .collect();
            paginate(
                ctx,
                action,
                input,
                filtered(input, values, false)?,
                "WindowExecutionTaskInvocationIdentities",
            )
        }
        "GetMaintenanceWindowExecutionTaskInvocation" => {
            let id = identifier(input, "InvocationId")?;
            let invocation = task["_Invocations"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|v| v["InvocationId"] == id)
                .ok_or_else(missing)?;
            Ok(project(invocation, INVOCATION))
        }
        _ => Err(Error::unsupported(action)),
    }
}
