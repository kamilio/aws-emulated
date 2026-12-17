use super::*;

fn task_error(error: Error, sdk: bool) -> Error {
    if error.status.is_server_error() || error.code.starts_with("States.") {
        return error;
    }
    let suffix = if error.code.ends_with("Exception") {
        ""
    } else {
        "Exception"
    };
    Error::new(
        &format!(
            "{}.{}{suffix}",
            if sdk { "Sfn" } else { "StepFunctions" },
            error.code
        ),
        error.message,
    )
}
#[allow(clippy::too_many_arguments)]
pub(super) fn invoke(
    db: &Connection,
    ctx: &Context,
    parent: &str,
    resource: &str,
    input: &Value,
    parameters: &Value,
    trace: Option<&str>,
    deadline: f64,
) -> Result<(Value, Option<String>), Error> {
    let (service, action, sdk) = definition::task(resource)?;
    debug_assert!(matches!(service, "states" | "sfn"));
    if !input.is_object() {
        return Err(Error::new(
            "States.Runtime",
            "Task parameters must be an object",
        ));
    }
    if sdk
        && matches!(
            action,
            "sendTaskSuccess" | "sendTaskFailure" | "sendTaskHeartbeat"
        )
    {
        let mut request = json!({});
        for (parameter, field) in [
            ("TaskToken", "taskToken"),
            ("Error", "error"),
            ("Cause", "cause"),
        ] {
            if let Some(value) = input.get(parameter) {
                request[field] = value.clone();
            }
        }
        if action == "sendTaskSuccess" {
            request["output"] = json!(match input.get("Output") {
                None | Some(Value::Null) => "{}".to_owned(),
                Some(Value::String(value)) => value.clone(),
                Some(value) => value.to_string(),
            });
        }
        let action = format!("{}{}", action[..1].to_ascii_uppercase(), &action[1..]);
        let response = callbacks::handle(db, ctx, &action, &request)
            .map_err(|error| task_error(error, true))?;
        return Ok((response, None));
    }
    let machine = input["StateMachineArn"]
        .as_str()
        .filter(|value| !value.is_empty())
        .ok_or_else(|| task_error(Error::new("InvalidArn", "StateMachineArn is required"), sdk))?;
    if matches!(action, "startExecution.sync" | "startExecution.sync:2")
        && versions::resolve(db, ctx, machine, true)
            .map_err(|error| task_error(error, sdk))?
            .0["type"]
            == "EXPRESS"
    {
        return Err(task_error(
            Error::new(
                "NotImplemented",
                "Synchronous nested Express integration is not supported",
            ),
            sdk,
        ));
    }
    let payload = match input.get("Input") {
        None => "{}".to_owned(),
        Some(Value::Null) if sdk => "{}".to_owned(),
        Some(Value::String(value)) if sdk || data::json_to_string_input(parameters) => {
            value.clone()
        }
        Some(value) => value.to_string(),
    };
    let mut request = json!({"stateMachineArn":machine,"input":payload});
    if let Some(name) = input.get("Name") {
        if name.as_str().is_none_or(|value| value.trim().is_empty()) {
            return Err(Error::new(
                "States.Runtime",
                "Nested execution Name must be a nonempty string",
            ));
        }
        request["name"] = name.clone();
    }
    if let Some(header) = trace {
        request["traceHeader"] = json!(header);
    } else if let Some(trace) = input.get("TraceHeader") {
        request["traceHeader"] = trace.clone();
    }
    if action == "startSyncExecution" {
        express::included(input.get("IncludedData")).map_err(|error| task_error(error, sdk))?;
    }
    let response = executions::handle(
        db,
        ctx,
        if action == "startSyncExecution" {
            "StartSyncExecution"
        } else {
            "StartExecution"
        },
        &request,
    )
    .map_err(|error| task_error(error, sdk))?;
    let child = required(&response, "executionArn")?;
    let clock = response["startDate"]
        .as_f64()
        .ok_or_else(|| Error::internal("Missing child start date"))?;
    let response = json!({"ExecutionArn":child,"StartDate":if sdk {json!(executions::stamp(clock))}else{json!((clock*1000.0).round() as i64)}});
    if action == "startExecution" || callbacks::is_callback(resource) {
        return Ok((response, None));
    }
    let cyclic: bool = db.query_row("WITH RECURSIVE descendants(arn) AS (SELECT ?1 UNION SELECT t.child FROM stepfunctions_tasks t JOIN descendants d ON t.execution=d.arn WHERE t.child IS NOT NULL) SELECT EXISTS(SELECT 1 FROM descendants WHERE arn=?2)",params![child,parent],|row|row.get(0))?;
    if cyclic {
        return Err(Error::new(
            "States.TaskFailed",
            "Nested execution would create a cyclic wait",
        ));
    }
    let id = tasks::schedule(db, parent, resource, input, deadline)?;
    db.execute(
        "UPDATE stepfunctions_tasks SET child=?2 WHERE id=?1",
        params![id, child],
    )?;
    Ok((response, Some(id)))
}
fn envelope(doc: &Value, json_payloads: bool) -> Result<Value, Error> {
    let mut output = json!({});
    for field in [
        "executionArn",
        "stateMachineArn",
        "stateMachineVersionArn",
        "stateMachineAliasArn",
        "name",
        "status",
        "error",
        "cause",
        "redriveCount",
        "redriveStatus",
        "redriveStatusReason",
        "traceHeader",
    ] {
        if let Some(value) = doc.get(field) {
            output[format!("{}{}", field[..1].to_ascii_uppercase(), &field[1..])] = value.clone();
        }
    }
    for field in ["input", "output"] {
        if let Some(value) = doc[field].as_str() {
            let key = format!("{}{}", field[..1].to_ascii_uppercase(), &field[1..]);
            output[&key] = if json_payloads {
                serde_json::from_str(value)?
            } else {
                json!(value)
            };
            output[format!("{key}Details")] = json!({"Included":true});
        }
    }
    for field in ["startDate", "stopDate"] {
        if let Some(value) = doc[field].as_f64() {
            output[format!("{}{}", field[..1].to_ascii_uppercase(), &field[1..])] =
                json!((value * 1000.0).round() as i64);
        }
    }
    Ok(output)
}
pub(super) fn poll(
    db: &Connection,
    parent: &str,
    resource: &str,
    input: &Value,
    child: &str,
    deadline: f64,
    clock: f64,
) -> Result<tasks::Poll, Error> {
    let raw: Option<String> = db
        .query_row(
            "SELECT document FROM stepfunctions_executions WHERE arn=?1",
            [child],
            |row| row.get(0),
        )
        .optional()?;
    let Some(raw) = raw else {
        return Ok(tasks::Poll::Finished(Err(task_error(
            Error::new("ExecutionDoesNotExist", "Child execution does not exist"),
            false,
        ))));
    };
    let doc: Value = serde_json::from_str(&raw)?;
    if doc["status"] != "RUNNING"
        && doc["stopDate"]
            .as_f64()
            .is_some_and(|stopped| stopped <= deadline)
    {
        if resource.ends_with(":aws-sdk:sfn:startSyncExecution") {
            let doc = express::response(doc, express::included(input.get("IncludedData"))?);
            let mut output = json!({});
            for (field, value) in doc.as_object().expect("execution") {
                let key = format!("{}{}", field[..1].to_ascii_uppercase(), &field[1..]);
                output[key] = match field.as_str() {
                    "startDate" | "stopDate" => {
                        json!(executions::stamp(value.as_f64().expect("timestamp")))
                    }
                    "inputDetails" | "outputDetails" => json!({"Included":value["included"]}),
                    _ => value.clone(),
                };
            }
            return Ok(tasks::Poll::Finished(Ok(output)));
        }
        return Ok(tasks::Poll::Finished(if doc["status"] == "SUCCEEDED" {
            Ok(envelope(&doc, resource.ends_with(".sync:2"))?)
        } else {
            Err(Error::new(
                "States.TaskFailed",
                envelope(&doc, false)?.to_string(),
            ))
        }));
    }
    if clock >= deadline {
        executions::stop_child(db, child, parent)?;
        return Ok(tasks::Poll::Finished(Err(Error::new(
            "States.Timeout",
            "Nested execution task exceeded its timeout",
        ))));
    }
    Ok(tasks::Poll::Pending(deadline))
}
