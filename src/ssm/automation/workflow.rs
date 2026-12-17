use super::*;

pub(super) fn execute(
    db: &Connection,
    ctx: &Context,
    run: &mut Value,
    inputs: &Value,
) -> Result<Option<String>, Error> {
    if run.get("_Child").is_none() {
        let mut request = json!({"stateMachineArn":required(inputs, "stateMachineArn")?});
        for key in ["input", "name"] {
            if let Some(value) = inputs.get(key) {
                if !value.is_string() {
                    return Err(invalid(format!("{key} must be a string")));
                }
                request[key] = value.clone();
            }
        }
        let machine = crate::stepfunctions::request(
            db,
            ctx,
            "DescribeStateMachine",
            &json!({"stateMachineArn":request["stateMachineArn"]}),
        )?;
        if machine["type"] == "EXPRESS" {
            return Err(Error::unsupported("Automation Express workflows"));
        }
        let started = crate::stepfunctions::request(db, ctx, "StartExecution", &request)?;
        run["_Child"] = started["executionArn"].clone();
    }
    let execution = crate::stepfunctions::request(
        db,
        ctx,
        "DescribeExecution",
        &json!({"executionArn":run["_Child"]}),
    )?;
    let step = run["StepExecutions"]
        .as_array_mut()
        .and_then(|steps| steps.last_mut())
        .ok_or_else(|| Error::internal("Missing automation step execution"))?;
    let mut outputs = json!({});
    for key in [
        "executionArn",
        "name",
        "status",
        "startDate",
        "stopDate",
        "input",
        "output",
    ] {
        if let Some(value) = execution.get(key) {
            outputs[key] = json!([value
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| value.to_string())]);
        }
    }
    step["Outputs"] = outputs;
    match execution["status"].as_str() {
        Some("RUNNING") => Ok(Some(String::new())),
        Some("SUCCEEDED") => {
            run.as_object_mut()
                .expect("automation execution")
                .remove("_Child");
            Ok(None)
        }
        Some("FAILED" | "TIMED_OUT" | "ABORTED" | "PENDING_REDRIVE") => {
            run.as_object_mut()
                .expect("automation execution")
                .remove("_Child");
            Err(Error::new(
                "AutomationStepFailure",
                format!(
                    "State machine execution {}: {} {}",
                    execution["status"].as_str().unwrap(),
                    execution["error"].as_str().unwrap_or(""),
                    execution["cause"].as_str().unwrap_or("")
                ),
            ))
        }
        _ => Err(Error::internal("Unknown state machine execution status")),
    }
}

pub(super) fn stop(db: &Connection, ctx: &Context, run: &mut Value) -> Result<(), Error> {
    if let Some(child) = run.get("_Child") {
        crate::stepfunctions::request(
            db,
            ctx,
            "StopExecution",
            &json!({
                "executionArn":child,
                "error":"AutomationExecutionStopped",
                "cause":"The parent automation execution stopped or timed out"
            }),
        )?;
        run.as_object_mut()
            .expect("automation execution")
            .remove("_Child");
    }
    Ok(())
}
