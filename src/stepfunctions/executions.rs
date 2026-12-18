use super::*;
fn payload(raw: &str) -> Result<Value, Error> {
    if raw.len() > 262144 {
        return Err(Error::new(
            "InvalidExecutionInput",
            "Execution input exceeds 256 KiB",
        ));
    }
    serde_json::from_str(raw).map_err(|e| Error::new("InvalidExecutionInput", e.to_string()))
}
pub(super) fn size(value: &Value) -> Result<(), Error> {
    if value.to_string().len() > 262144 {
        Err(Error::new(
            "States.DataLimitExceeded",
            "Workflow data exceeds 256 KiB",
        ))
    } else {
        Ok(())
    }
}
pub(super) fn stamp(clock: f64) -> String {
    chrono::DateTime::from_timestamp_millis((clock * 1000.0) as i64)
        .expect("timestamp")
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}
pub(super) fn history(
    db: &Connection,
    execution: &str,
    kind: &str,
    details: Value,
) -> Result<(), Error> {
    if express::is_execution(execution) {
        return logging::record(db, execution, kind, &details, now());
    }
    let previous: i64 = db.query_row(
        "SELECT COALESCE(max(id),0) FROM stepfunctions_history WHERE execution=?1",
        [execution],
        |r| r.get(0),
    )?;
    if previous >= 24999
        && !matches!(
            kind,
            "ExecutionSucceeded" | "ExecutionFailed" | "ExecutionTimedOut" | "ExecutionAborted"
        )
    {
        if kind.ends_with("Aborted") {
            return Ok(());
        }
        return Err(Error::new(
            "States.HistoryLimitExceeded",
            "Execution history exceeded its local limit",
        ));
    }
    let mut event =
        json!({"timestamp":now(),"type":kind,"id":previous+1,"previousEventId":previous});
    if !details.is_null() {
        let detail_kind = if kind.ends_with("StateEntered") {
            "StateEntered"
        } else if kind.ends_with("StateExited") {
            "StateExited"
        } else {
            kind
        };
        let key = format!(
            "{}{}EventDetails",
            detail_kind[..1].to_ascii_lowercase(),
            &detail_kind[1..]
        );
        event[key] = details.clone();
    }
    db.execute(
        "INSERT INTO stepfunctions_history(execution,id,document) VALUES(?1,?2,?3)",
        params![execution, previous + 1, event.to_string()],
    )?;
    logging::record(db, execution, kind, &details, event["timestamp"].as_f64().expect("timestamp"))
}
pub(super) fn task_history(
    db: &Connection,
    execution: &str,
    resource: &str,
    phase: &str,
    mut details: Value,
    ctx: &Context,
) -> Result<(), Error> {
    let direct = resource.split(':').nth(2) == Some("lambda");
    let activity = activities::is_activity(resource);
    if direct || activity {
        if phase == "Scheduled" {
            details["resource"] = json!(resource);
            details["input"] = details["parameters"].clone();
            details["inputDetails"] = json!({"truncated": false});
            details
                .as_object_mut()
                .expect("details")
                .remove("parameters");
        } else if phase == "Started" && direct {
            details = Value::Null;
        }
        history(
            db,
            execution,
            &format!(
                "{}{phase}",
                if activity {
                    "Activity"
                } else {
                    "LambdaFunction"
                }
            ),
            details,
        )
    } else {
        let (service, operation, sdk) = definition::task(resource)?;
        details["resourceType"] = json!(if sdk {
            format!("aws-sdk:{service}")
        } else {
            service.into()
        });
        details["resource"] = json!(if sdk { resource.rsplit(':').next().unwrap_or(operation) } else { operation });
        if phase == "Scheduled" {
            details["region"] = json!(ctx.region);
        }
        history(db, execution, &format!("Task{phase}"), details)
    }
}

fn execution(db: &Connection, ctx: &Context, resource_arn: &str) -> Result<Value, Error> {
    resource(ctx, resource_arn, if express::is_execution(resource_arn) { "express" } else { "execution" })?;
    let raw:String=db.query_row("SELECT document FROM stepfunctions_executions WHERE account=?1 AND region=?2 AND arn=?3",params![ctx.account,ctx.region,resource_arn],|r|r.get(0)).optional()?.ok_or_else(||Error::new("ExecutionDoesNotExist","Execution does not exist"))?;
    Ok(serde_json::from_str(&raw)?)
}
fn complete(
    db: &Connection,
    doc: &mut Value,
    status: &str,
    output: Option<&Value>,
    error: Option<&Error>,
) -> Result<(), Error> {
    doc["status"] = json!(status);
    doc["stopDate"] = json!(now());
    let mut details = json!({});
    if let Some(output) = output {
        doc["output"] = json!(output.to_string());
        doc["outputDetails"] = json!({"included":true});
        details = json!({"output":output.to_string(),"outputDetails":{"truncated":false}});
    }
    if let Some(error) = error {
        if !error.code.is_empty() {
            doc["error"] = json!(error.code);
            details["error"] = json!(error.code);
        }
        if !error.message.is_empty() {
            doc["cause"] = json!(error.message);
            details["cause"] = json!(error.message);
        }
    }
    if status == "SUCCEEDED" && !express::is_execution(required(doc, "executionArn")?) {
        doc["redriveStatusReason"] = json!("Execution is SUCCEEDED and cannot be redriven");
    }
    db.execute("UPDATE stepfunctions_executions SET available=?2 WHERE arn IN (SELECT execution FROM stepfunctions_tasks WHERE child=?1) AND status='RUNNING'",params![required(doc,"executionArn")?,now()])?;
    let kind = match status {
        "SUCCEEDED" => "ExecutionSucceeded",
        "ABORTED" => "ExecutionAborted",
        "TIMED_OUT" => "ExecutionTimedOut",
        _ => "ExecutionFailed",
    };
    db.execute(
        "DELETE FROM stepfunctions_tasks WHERE execution=?1",
        [required(doc, "executionArn")?],
    )?;
    history(db, required(doc, "executionArn")?, kind, details)?;
    metrics::emit(db, doc)?;
    events::emit(db, doc)
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if matches!(action, "StartExecution" | "StartSyncExecution") {
        if let Some(trace) = input.get("traceHeader")
            && trace.as_str().is_none_or(|s| !s.is_ascii() || s.len() > 256)
        {
            return Err(invalid("traceHeader must contain at most 256 ASCII characters"));
        }
        let resource_arn = required(input, "stateMachineArn")?;
        let (snapshot, version, alias) = versions::resolve(db, ctx, resource_arn, true)?;
        let express = snapshot["type"] == "EXPRESS";
        if action == "StartSyncExecution" && !express {
            return Err(Error::new(
                "StateMachineTypeNotSupported",
                "StartSyncExecution requires an Express state machine",
            ));
        }
        let machine_name = required(&snapshot, "name")?;
        let generated = uuid::Uuid::new_v4().to_string();
        let n = input
            .get("name")
            .map(|v| v.as_str().ok_or_else(|| invalid("Invalid execution name")))
            .transpose()?
            .unwrap_or(&generated);
        name(n)?;
        let raw = input
            .get("input")
            .map(|v| {
                v.as_str()
                    .ok_or_else(|| invalid("input must be a JSON string"))
            })
            .transpose()?
            .unwrap_or("{}");
        let data = payload(raw)?;
        let base = arn(ctx, "stateMachine", machine_name);
        let execution_arn = if express {
            arn(
                ctx,
                "express",
                &format!("{machine_name}:{n}:{}", uuid::Uuid::new_v4()),
            )
        } else {
            arn(ctx, "execution", &format!("{machine_name}:{n}"))
        };
        let previous: Option<String> = db
            .query_row(
                "SELECT document FROM stepfunctions_executions WHERE arn=?1",
                [&execution_arn],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(previous) = previous {
            let doc: Value = serde_json::from_str(&previous)?;
            if doc["status"] == "RUNNING" && doc["input"] == raw {
                return Ok(
                    json!({"executionArn":doc["executionArn"],"startDate":doc["startDate"]}),
                );
            }
            return Err(Error::new(
                "ExecutionAlreadyExists",
                "Execution name has already been used",
            ));
        }
        let clock = now();
        let definition: Value = serde_json::from_str(required(&snapshot, "definition")?)?;
        let mut doc = json!({"executionArn":execution_arn,"stateMachineArn":base,"name":n,"status":"RUNNING","startDate":clock,"input":raw,"inputDetails":{"included":true},"redriveCount":0,"redriveStatus":"NOT_REDRIVABLE","redriveStatusReason":"Execution is RUNNING and cannot be redriven"});
        if express {
            for field in ["redriveCount", "redriveStatus", "redriveStatusReason"] {
                doc.as_object_mut().expect("execution").remove(field);
            }
        }
        if let Some(version) = version {
            doc["stateMachineVersionArn"] = json!(version);
        }
        if let Some(alias) = alias {
            doc["stateMachineAliasArn"] = json!(alias);
        }
        if let Some(trace) = input.get("traceHeader") {
            doc["traceHeader"] = trace.clone();
        }
        let runtime = json!({"state":definition["StartAt"],"data":data,"entered":false,"attempts":{},"retryCount":0});
        db.execute("INSERT INTO stepfunctions_executions(arn,account,region,machine,name,document,snapshot,runtime,status,available,created,event_remote) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,'RUNNING',?9,?9,?10)",params![execution_arn,ctx.account,ctx.region,base,n,doc.to_string(),snapshot.to_string(),runtime.to_string(),clock,cfg!(feature="eventbridge").then_some(false)])?;
        logging::start(db, ctx, &execution_arn, &snapshot)?;
        history(
            db,
            &execution_arn,
            "ExecutionStarted",
            json!({"input":raw,"inputDetails":{"truncated":false},"roleArn":snapshot["roleArn"]}),
        )?;
        metrics::emit(db, &doc)?;
        events::emit(db, &doc)?;
        return Ok(json!({"executionArn":execution_arn,"startDate":clock}));
    }
    if action == "ListExecutions" {
        if let Some(status) = input.get("statusFilter")
            && !matches!(status.as_str(), Some("SUCCEEDED" | "TIMED_OUT" | "PENDING_REDRIVE" | "ABORTED" | "FAILED" | "RUNNING"))
        {
            let value = status.as_str().map(str::to_owned).unwrap_or_else(|| status.to_string());
            return Err(invalid(format!("1 validation error detected: Value '{value}' at 'statusFilter' failed to satisfy constraint: Member must satisfy enum value set: [SUCCEEDED, TIMED_OUT, PENDING_REDRIVE, ABORTED, FAILED, RUNNING]")));
        }
        if input.get("redriveFilter").is_some_and(|value| !matches!(value.as_str(), Some("REDRIVEN" | "NOT_REDRIVEN"))) {
            return Err(invalid("redriveFilter must be REDRIVEN or NOT_REDRIVEN"));
        }
        if input.get("mapRunArn").is_some() {
            return super::map_runs::handle(db,ctx,action,input);
        }
        if input["statusFilter"] == "PENDING_REDRIVE" {
            return Err(invalid("PENDING_REDRIVE requires mapRunArn"));
        }
        let resource_arn = required(input, "stateMachineArn")?;
        let selected = resource(ctx, resource_arn, "stateMachine")?;
        let n = selected.split(':').next().expect("name");
        if machine(db, ctx, n)?["type"] == "EXPRESS" {
            return Err(Error::new(
                "StateMachineTypeNotSupported",
                "ListExecutions does not support Express workflows",
            ));
        }
        let mut stmt=db.prepare("SELECT document FROM stepfunctions_executions WHERE account=?1 AND region=?2 AND machine=?3 AND json_extract(snapshot,'$.type')='STANDARD' ORDER BY created DESC,arn")?;
        let mut values = Vec::new();
        for row in stmt.query_map(
            params![ctx.account, ctx.region, arn(ctx, "stateMachine", n)],
            |r| r.get::<_, String>(0),
        )? {
            let mut doc: Value = serde_json::from_str(&row?)?;
            if selected.contains(':')
                && doc["stateMachineVersionArn"] != resource_arn
                && doc["stateMachineAliasArn"] != resource_arn
            {
                continue;
            }
            if input
                .get("statusFilter")
                .is_some_and(|v| v != &doc["status"])
            {
                continue;
            }
            if input["redriveFilter"] == "REDRIVEN" && doc["redriveCount"].as_u64().unwrap_or(0) == 0
                || input["redriveFilter"] == "NOT_REDRIVEN" && doc["redriveCount"].as_u64().unwrap_or(0) > 0 { continue; }
            doc.as_object_mut().expect("execution").retain(|k, _| {
                [
                    "executionArn",
                    "stateMachineArn",
                    "name",
                    "status",
                    "startDate",
                    "stopDate",
                    "stateMachineVersionArn",
                    "stateMachineAliasArn",
                    "redriveCount",
                    "redriveDate",
                ]
                .contains(&k.as_str())
            });
            values.push(doc);
        }
        return page(ctx, action, input, values, "executions");
    }
    let resource_arn = required(input, "executionArn")?;
    if express::is_execution(resource_arn) {
        resource(ctx, resource_arn, "express")?;
        let map_child = action == "DescribeExecution" && db.query_row(
            "SELECT EXISTS(SELECT 1 FROM stepfunctions_executions WHERE account=?1 AND region=?2 AND arn=?3 AND json_type(document,'$.mapRunArn')='text')",
            params![ctx.account,ctx.region,resource_arn],
            |row| row.get::<_, bool>(0),
        )?;
        if !map_child {
            return Err(
                if matches!(
                    action,
                    "DescribeExecution" | "DescribeStateMachineForExecution"
                ) {
                    Error::new(
                        "ExecutionDoesNotExist",
                        "Express execution details are not available",
                    )
                } else {
                    Error::new(
                        "InvalidArn",
                        "This action does not support Express execution ARNs",
                    )
                },
            );
        }
    }
    let mut doc = execution(db, ctx, resource_arn)?;
    match action {
        "DescribeExecution" => {
            redrive::describe(db, &mut doc)?;
            let succeeded = doc["status"] == "SUCCEEDED";
            let fields = doc.as_object_mut().expect("execution");
            fields.remove("itemCount");
            if express::is_execution(resource_arn) {
                fields.remove("redriveDate");
                if !succeeded {
                    fields.remove("redriveStatusReason");
                }
            }
            Ok(doc)
        },
        "RedriveExecution" => redrive::handle(db, &mut doc, input),
        "DescribeStateMachineForExecution" => {
            let snapshot: String = db.query_row(
                "SELECT snapshot FROM stepfunctions_executions WHERE arn=?1",
                [resource_arn],
                |r| r.get(0),
            )?;
            let mut snapshot = public(serde_json::from_str(&snapshot)?);
            snapshot["stateMachineArn"] = doc["stateMachineArn"].clone();
            snapshot["updateDate"] = doc["startDate"].clone();
            Ok(snapshot)
        }
        "StopExecution" => {
            if doc["status"] == "RUNNING" {
                let error = Error::new(
                    input["error"].as_str().unwrap_or(""),
                    input["cause"].as_str().unwrap_or(""),
                );
                let runtime: String = db.query_row(
                    "SELECT runtime FROM stepfunctions_executions WHERE arn=?1",
                    [resource_arn],
                    |row| row.get(0),
                )?;
                branches::cancel(db, resource_arn, &serde_json::from_str::<Value>(&runtime)?)?;
                complete(db, &mut doc, "ABORTED", None, Some(&error))?;
                db.execute(
                    "UPDATE stepfunctions_executions SET status='ABORTED',document=?2 WHERE arn=?1",
                    params![resource_arn, doc.to_string()],
                )?;
            }
            Ok(json!({"stopDate":doc["stopDate"]}))
        }
        "GetExecutionHistory" => {
            let reverse = input["reverseOrder"].as_bool().unwrap_or(false);
            let order = if reverse { "DESC" } else { "ASC" };
            let mut stmt = db.prepare(&format!(
                "SELECT document FROM stepfunctions_history WHERE execution=?1 ORDER BY id {order}"
            ))?;
            let mut values = Vec::new();
            for row in stmt.query_map([resource_arn], |r| r.get::<_, String>(0))? {
                let mut event: Value = serde_json::from_str(&row?)?;
                // Earlier databases used the state type in these shared detail fields.
                if let Some(kind) = event["type"].as_str() {
                    let target = if kind.ends_with("StateEntered") {
                        Some("stateEnteredEventDetails")
                    } else if kind.ends_with("StateExited") {
                        Some("stateExitedEventDetails")
                    } else {
                        None
                    };
                    if let Some(target) = target {
                        let old = format!(
                            "{}{}EventDetails",
                            kind[..1].to_ascii_lowercase(),
                            &kind[1..]
                        );
                        if let Some(details) = event.as_object_mut().expect("event").remove(&old) {
                            event[target] = details;
                        }
                    }
                }
                if input["includeExecutionData"] == false {
                    for details in event
                        .as_object_mut()
                        .expect("history")
                        .values_mut()
                        .filter_map(Value::as_object_mut)
                    {
                        for field in ["input", "output", "assignedVariables"] {
                            details.remove(field);
                        }
                    }
                }
                values.push(event);
            }
            page(ctx, action, input, values, "events")
        }
        _ => Err(Error::unsupported(action)),
    }
}
pub(super) fn stop_child(db: &Connection, child: &str, parent: &str) -> Result<(), Error> {
    // Express Request/Response work cannot be stopped after its caller cancels or times out.
    if express::is_execution(child) {
        return Ok(());
    }
    if !db.query_row(
        "SELECT EXISTS(SELECT 1 FROM stepfunctions_executions WHERE arn=?1 AND status IN ('RUNNING','PENDING_REDRIVE'))",
        [child],
        |row| row.get::<_, bool>(0),
    )? {
        return Ok(());
    }
    let rows = {
        let mut statement = db.prepare("WITH RECURSIVE descendants(arn) AS (SELECT ?1 UNION SELECT t.child FROM stepfunctions_tasks t JOIN descendants d ON t.execution=d.arn JOIN stepfunctions_executions c ON c.arn=t.child WHERE json_extract(c.snapshot,'$.type')='STANDARD') SELECT e.arn,e.document,e.runtime,(SELECT t.execution FROM stepfunctions_tasks t WHERE t.child=e.arn AND t.execution IN (SELECT arn FROM descendants) LIMIT 1) FROM stepfunctions_executions e JOIN descendants d ON d.arn=e.arn WHERE e.status IN ('RUNNING','PENDING_REDRIVE')")?;
        statement
            .query_map([child], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, Option<String>>(3)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    // Mark the whole affected subtree before cancelling tasks so long chains need no recursion.
    for (arn, _, _, _) in &rows {
        db.execute(
            "UPDATE stepfunctions_executions SET status='ABORTED' WHERE arn=?1",
            [arn],
        )?;
    }
    for (arn, document, runtime, owner) in rows {
        let mut doc: Value = serde_json::from_str(&document)?;
        branches::cancel(db, &arn, &serde_json::from_str::<Value>(&runtime)?)?;
        let cause = format!(
            "The Task state in AWS Step Functions execution [{}] which was managing this resource was aborted",
            owner.as_deref().unwrap_or(parent)
        );
        complete(db, &mut doc, "ABORTED", None, Some(&Error::new("", cause)))?;
        db.execute(
            "UPDATE stepfunctions_executions SET document=?2 WHERE arn=?1",
            params![arn, doc.to_string()],
        )?;
    }
    Ok(())
}
fn context(doc: &Value, snapshot: &Value, runtime: &Value) -> Result<Value, Error> {
    let mut context = json!({"Execution":{"Id":doc["executionArn"],"Input":serde_json::from_str::<Value>(required(doc,"input")?)?,"Name":doc["name"],"RoleArn":snapshot["roleArn"],"StartTime":stamp(doc["startDate"].as_f64().expect("start"))},"StateMachine":{"Id":doc["stateMachineArn"],"Name":snapshot["name"]},"State":{"Name":runtime["state"],"EnteredTime":stamp(runtime["enteredAt"].as_f64().expect("entered")),"RetryCount":runtime["retryCount"]}});
    if let Some(count) = doc.get("redriveCount") { context["Execution"]["RedriveCount"] = count.clone(); }
    if let Some(date) = doc["redriveDate"].as_f64() { context["Execution"]["RedriveTime"] = json!(stamp(date)); }
    Ok(context)
}
pub(super) fn advance(
    db: &Connection,
    doc: &Value,
    runtime: &mut Value,
    state: &Value,
    output: Value,
    next: Option<&str>,
    assigned: &Value,
) -> Result<(), Error> {
    size(&output)?;
    let mut details = json!({"name":runtime["state"],"output":output.to_string(),"outputDetails":{"truncated":false}});
    if let Some(values) = assigned.as_object() {
        details["assignedVariables"] = Value::Object(values.iter().map(|(k, v)| (k.clone(), json!(v.to_string()))).collect());
        details["assignedVariablesDetails"] = json!({"truncated":false});
    }
    history(db, required(doc, "executionArn")?, &format!("{}StateExited", required(state, "Type")?), details)?;
    if let Some(next) = next {
        let variables = runtime.as_object_mut().expect("runtime").remove("variables");
        let outer = runtime.as_object_mut().expect("runtime").remove("outerVariables");
        let tokens = runtime.as_object_mut().expect("runtime").remove("redriveTokens");
        *runtime = json!({"state":next,"data":output,"entered":false,"attempts":{},"retryCount":0,"queryLanguage":runtime["queryLanguage"]});
        if let Some(values) = variables { runtime["variables"] = values; }
        if let Some(values) = outer { runtime["outerVariables"] = values; }
        if let Some(tokens) = tokens { runtime["redriveTokens"] = tokens; }
    } else {
        runtime["outcome"] = json!({"output":output});
    }
    Ok(())
}
pub(super) fn catches(errors: &Value, code: &str) -> bool {
    if code == "States.Runtime" {
        return false;
    }
    errors.as_array().expect("errors").iter().any(|v| {
        v == code
            || v == "States.ALL" && !matches!(code, "States.Runtime" | "States.DataLimitExceeded")
            || v == "States.TaskFailed"
                && !matches!(
                    code,
                    "States.Timeout" | "States.Runtime" | "States.DataLimitExceeded"
                )
    })
}
#[allow(clippy::too_many_arguments)]
pub(super) fn task_failure(
    db: &Connection,
    doc: &Value,
    runtime: &mut Value,
    state: &Value,
    error: &Error,
    clock: f64,
    context: &Value,
    budget: &mut Budget,
) -> Result<f64, Error> {
    runtime.as_object_mut().expect("runtime").remove("token");
    if let Some(retries) = state["Retry"].as_array() {
        for (i, retry) in retries.iter().enumerate() {
            if catches(&retry["ErrorEquals"], &error.code) {
                let key = i.to_string();
                let attempt = runtime["attempts"][&key].as_u64().unwrap_or(0);
                if attempt >= retry["MaxAttempts"].as_u64().unwrap_or(3) {
                    break;
                }
                let mut delay = (retry["IntervalSeconds"].as_f64().unwrap_or(1.0)
                    * retry["BackoffRate"]
                        .as_f64()
                        .unwrap_or(2.0)
                        .powf(attempt as f64))
                .min(retry["MaxDelaySeconds"].as_f64().unwrap_or(f64::MAX));
                if retry["JitterStrategy"] == "FULL" {
                    delay *= uuid::Uuid::new_v4().as_u128() as f64 / u128::MAX as f64;
                }
                runtime["attempts"][key] = json!(attempt + 1);
                runtime["retryCount"] = json!(runtime["retryCount"].as_u64().unwrap_or(0) + 1);
                return Ok(clock + delay);
            }
        }
    }
    if let Some(handlers) = state["Catch"].as_array() {
        for handler in handlers {
            if catches(&handler["ErrorEquals"], &error.code) {
                let result = json!({"Error":error.code,"Cause":error.message});
                let variables = variables::visible(runtime);
                let jsonata = state["QueryLanguage"] == "JSONata";
                let states = json!({"input":runtime["data"],"context":context,"errorOutput":result});
                let caught = (|| {
                    let assigned = variables::evaluate(handler.get("Assign"), jsonata, &result, &states, context, &variables)?;
                    let output = if jsonata {
                        if let Some(output) = handler.get("Output") { jsonata::evaluate(output, &states, &variables)? }
                        else { result }
                    } else { data::merge(handler.get("ResultPath"), &runtime["data"], result)? };
                    size(&output)?;
                    variables::commit(runtime, &assigned, budget)?;
                    Ok::<_, Error>((output, assigned))
                })();
                let (output, assigned) = match caught {
                    Ok(values) => values,
                    Err(error) => {
                        // A failed catcher must not re-enter the original task's handlers.
                        runtime["outcome"] = json!({"error":{"code":error.code,"message":error.message}});
                        return Ok(clock);
                    }
                };
                advance(
                    db,
                    doc,
                    runtime,
                    state,
                    output,
                    Some(required(handler, "Next")?),
                    &assigned,
                )?;
                return Ok(clock);
            }
        }
    }
    runtime["outcome"] = json!({"error":{"code":error.code,"message":error.message}});
    Ok(clock)
}
#[cfg(any(feature = "cloudwatch", feature = "eventbridge", feature = "scheduler"))]
fn sdk_timestamp(value: &mut Value) {
    if let Some(text) = value.as_str()
        && let Ok(time) = chrono::DateTime::parse_from_rfc3339(text)
    {
        *value = json!(time.timestamp_millis() as f64 / 1000.0);
    }
}

fn task(
    _db: &Connection,
    ctx: &Context,
    resource_arn: &str,
    _doc: &Value,
    _trace: Option<&str>,
    input: &Value,
    _wait: &mut i64,
) -> Result<Value, Error> {
    let (service, _action, _sdk) = definition::task(resource_arn)?;
    if resource_arn.split(':').nth(1) != Some(ctx.partition()) {
        return Err(Error::new(
            "States.TaskFailed",
            "Task resource belongs to another partition",
        ));
    }
    if !input.is_object() {
        return Err(Error::new(
            "States.Runtime",
            "Task parameters must be an object",
        ));
    }
    #[allow(unused_mut, unused_variables)]
    let mut input = input.clone();
    #[cfg(any(feature = "cloudwatch", feature = "dynamodb", feature = "eventbridge", feature = "scheduler", feature = "sqs", feature = "sns"))]
    let action = || format!("{}{}", _action[..1].to_ascii_uppercase(), &_action[1..]);
    let result = match service {
        #[cfg(feature = "sqs")]
        "sqs" => {
            if !_sdk && input.get("MessageBody").is_some() && !input["MessageBody"].is_string() {
                input["MessageBody"] = json!(input["MessageBody"].to_string());
            }
            if _action == "receiveMessage" {
                crate::sqs::workflow_receive(_db, ctx, &input).map(|(result, wait)| {
                    *_wait = wait;
                    result
                })
            } else {
                let name = if _sdk { action() } else { "SendMessage".to_owned() };
                crate::sqs::dispatch(_db, ctx, &name, &input, _trace)
            }
        }
        #[cfg(feature = "sns")]
        "sns" => {
            if !_sdk && input.get("Message").is_some() && !input["Message"].is_string() {
                input["Message"] = json!(input["Message"].to_string());
            }
            if _sdk {
                if matches!(_action, "checkIfPhoneNumberIsOptedOut" | "optInPhoneNumber")
                    && let Some(number) = input.as_object_mut().unwrap().remove("PhoneNumber")
                {
                    input["phoneNumber"] = number;
                }
                if _action == "listPhoneNumbersOptedOut"
                    && let Some(token) = input.as_object_mut().unwrap().remove("NextToken")
                {
                    input["nextToken"] = token;
                }
                if matches!(_action, "getSMSAttributes" | "setSMSAttributes")
                    && let Some(attributes) = input.as_object_mut().unwrap().remove("Attributes")
                {
                    input["attributes"] = attributes;
                }
                if let Some(limit) = input.get_mut("MaxResults").filter(|v| v.is_u64()) {
                    *limit = json!(limit.to_string());
                }
                // SNS distinguishes an account SDK request from an unsigned confirmation link.
                let caller = Context { access_key: ctx.account.clone(), ..ctx.clone() };
                crate::sns::dispatch(_db, &caller, &action(), &input)
            } else {
                crate::sns::publish(_db, ctx, &input, 0)
            }
        }
        #[cfg(feature = "dynamodb")]
        "dynamodb" => crate::dynamodb::dispatch(_db, ctx, &action(), &input),
        #[cfg(feature = "scheduler")]
        "scheduler" => {
            for key in ["StartDate", "EndDate"] {
                if let Some(value) = input.get_mut(key) {
                    sdk_timestamp(value);
                }
            }
            crate::scheduler::dispatch(_db, ctx, &action(), &input)
        }
        #[cfg(feature = "eventbridge")]
        "events" | "eventbridge" => {
            if let Some(entries) = input.get_mut("Entries").and_then(Value::as_array_mut) {
                for entry in entries.iter_mut().filter(|e| e.is_object()) {
                    if let Some(time) = entry.get_mut("Time") {
                        sdk_timestamp(time);
                    }
                    if !_sdk {
                        if let Some(detail) = entry.get_mut("Detail").filter(|v| !v.is_string()) {
                            *detail = json!(detail.to_string());
                        }
                        if let Some(resources) = entry.as_object_mut().unwrap()
                            .entry("Resources").or_insert_with(|| json!([])).as_array_mut()
                        {
                            resources.push(_doc["executionArn"].clone());
                            resources.push(_doc["stateMachineArn"].clone());
                        }
                    }
                }
            }
            for key in ["EventStartTime", "EventEndTime"] {
                if let Some(value) = input.get_mut(key) {
                    sdk_timestamp(value);
                }
            }
            let action = if _sdk { action() } else { "PutEvents".to_owned() };
            crate::eventbridge::dispatch(_db, ctx, &action, &input)
        }
        #[cfg(feature = "cloudwatch")]
        "cloudwatch" => {
            for key in ["StartTime", "EndTime", "StartDate", "EndDate"] {
                if let Some(value) = input.get_mut(key) {
                    sdk_timestamp(value);
                }
            }
            if let Some(metrics) = input.get_mut("MetricData").and_then(Value::as_array_mut) {
                for metric in metrics {
                    if let Some(value) = metric.get_mut("Timestamp") {
                        sdk_timestamp(value);
                    }
                }
            }
            crate::cloudwatch::dispatch(_db, ctx, &action(), &input)
        }
        _ => Err(Error::new(
            "ServiceDisabled",
            "The workflow task service is not enabled in this build",
        )),
    };
    result.map_err(|error: Error| {
        if error.status.is_server_error() || error.code == "ServiceDisabled" {
            error
        } else {
            Error::new(
                &format!(
                    "{}.{}",
                    match (service, _sdk) {
                        ("sqs", false) => "SQS",
                        ("sns", false) => "SNS",
                        ("dynamodb", false) => "DynamoDB",
                        ("sqs", true) => "Sqs",
                        ("sns", true) => "Sns",
                        ("events" | "eventbridge", _) => "EventBridge",
                        ("scheduler", true) => "Scheduler",
                        ("cloudwatch", true) => "CloudWatch",
                        _ => "DynamoDb",
                    },
                    if (matches!(service, "cloudwatch" | "eventbridge" | "events") || matches!(service, "sqs" | "sns") && _sdk) && !error.code.ends_with("Exception") {
                        format!("{}Exception", error.code)
                    } else {
                        error.code
                    }
                ),
                error.message,
            )
        }
    })
}
pub(super) struct Budget {
    pub steps: usize,
    pub variable_bytes: usize,
}

#[allow(clippy::too_many_arguments)]
pub(super) fn step(
    db: &Connection,
    ctx: &Context,
    doc: &Value,
    snapshot: &Value,
    definition: &Value,
    runtime: &mut Value,
    clock: f64,
    budget: &mut Budget,
) -> Result<f64, Error> {
    step_inspected(db,ctx,doc,snapshot,definition,runtime,clock,budget,None)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn step_inspected(
    db: &Connection, ctx: &Context, doc: &Value, snapshot: &Value,
    definition: &Value, runtime: &mut Value, clock: f64, budget: &mut Budget,
    mut inspection: Option<&mut test_state::Inspection>,
) -> Result<f64, Error> {
    if runtime.get("queryLanguage").is_none() {
        runtime["queryLanguage"] = definition.get("QueryLanguage").cloned().unwrap_or(json!("JSONPath"));
    }
    let state = &definition["States"][required(runtime, "state")?];
    let mut inherited;
    let state = if state.get("QueryLanguage").is_none() && runtime["queryLanguage"] == "JSONata" {
        inherited = state.clone();
        inherited["QueryLanguage"] = json!("JSONata");
        &inherited
    } else { state };
    let result = run(db, ctx, doc, snapshot, runtime, state, clock, budget, inspection.as_deref_mut());
    match result {
        Err(error) if matches!(error.code.as_str(), "States.QueryEvaluationError" | "States.DataLimitExceeded") && matches!(state["Type"].as_str(), Some("Task" | "Map" | "Parallel")) => {
            branches::cancel(db, required(doc, "executionArn")?, runtime)?;
            budget.variable_bytes -= variables::children_bytes(runtime);
            runtime.as_object_mut().expect("runtime").remove("group");
            runtime.as_object_mut().expect("runtime").remove("task");
            let mut context = context(doc, snapshot, runtime)?;
            if let Some(test) = inspection.as_mut() {
                test.error = Some((error.code.clone(),error.message.clone()));
                if let Some(values)=test.context.as_object() {for (key,value) in values {context[key]=value.clone();}}
            }
            task_failure(db, doc, runtime, state, &error, clock, &context, budget)
        }
        result => result,
    }
}

#[allow(clippy::too_many_arguments)]
fn run(db: &Connection, ctx: &Context, doc: &Value, snapshot: &Value, runtime: &mut Value,
    state: &Value, clock: f64, budget: &mut Budget, mut inspection: Option<&mut test_state::Inspection>) -> Result<f64, Error> {
    if budget.steps == 0 { return Ok(clock); }
    budget.steps -= 1;
    let kind = required(state, "Type")?;
    if runtime["entered"] != true {
        history(
            db,
            required(doc, "executionArn")?,
            &format!("{kind}StateEntered"),
            json!({"name":runtime["state"],"input":runtime["data"].to_string(),"inputDetails":{"truncated":false}}),
        )?;
        runtime["entered"] = json!(true);
        runtime["enteredAt"] = json!(clock);
    }
    if kind == "Task" && snapshot["type"] == "EXPRESS" {
        let resource = required(state, "Resource")?;
        if activities::is_activity(resource)
            || callbacks::is_callback(resource)
            || resource.ends_with(".sync")
            || resource.ends_with(".sync:2")
        {
            return Err(Error::new(
                "States.Runtime",
                "Express workflows do not support activities, .sync or .waitForTaskToken tasks",
            ));
        }
    }
    let mut context = context(doc, snapshot, runtime)?;
    if let Some(test) = inspection.as_ref() {
        if let Some(values) = test.context.as_object() {
            for (key, value) in values { context[key] = value.clone(); }
        }
    }
    if kind == "Task"
        && state["Resource"].as_str().is_some_and(|resource| {
            callbacks::is_callback(resource) || activities::is_activity(resource)
        })
    {
        if runtime.get("token").is_none() {
            runtime["token"] = json!(format!(
                "{}{}",
                uuid::Uuid::new_v4().simple(),
                uuid::Uuid::new_v4().simple()
            ));
        }
        context["Task"] = json!({"Token":runtime["token"]});
    }
    let original = runtime["data"].clone();
    let variables = variables::visible(runtime);
    let jsonata = state["QueryLanguage"] == "JSONata";
    let bindings = if jsonata { json!({"input":original,"context":context}) } else { Value::Null };
    let mut evaluated;
    let state = if jsonata {
        evaluated = state.clone();
        for key in ["Seconds", "Timestamp", "TimeoutSeconds", "HeartbeatSeconds", "Error", "Cause", "Items", "MaxConcurrency"] {
            if let Some(value) = state.get(key) { evaluated[key] = jsonata::evaluate(value, &bindings, &variables)?; }
        }
        &evaluated
    } else { state };
    let filtered = data::filter(state.get("InputPath"), &original, &context, &variables)?;
    size(&filtered)?;
    if !jsonata { test_state::record(&mut inspection, "afterInputPath", &filtered); }
    let input = if let Some(poll) = runtime.get("sqsPoll") {
        poll["input"].clone()
    } else if let Some(task) = runtime["task"].as_str() {
        tasks::input(db, task)?
    } else if jsonata && state.get("Arguments").is_some() {
        jsonata::evaluate(&state["Arguments"], &bindings, &variables)?
    } else if kind != "Map"
        && let Some(parameters) = state.get("Parameters")
    {
        data::template(parameters, &filtered, &context, &variables)?
    } else {
        filtered.clone()
    };
    size(&input)?;
    test_state::record(&mut inspection, if jsonata {"afterArguments"} else {"afterParameters"}, &input);
    let mut next = state["Next"].as_str();
    let mut assign = state.get("Assign");
    let mut output_field = state.get("Output");
    let mut assignment_result = None;
    let output = match kind {
        "Pass" => {
            let result = state.get("Result").cloned().unwrap_or(input);
            test_state::record(&mut inspection, "result", &result);
            if assign.is_some() { assignment_result = Some(result.clone()); }
            data::merge(state.get("ResultPath"), &original, result)?
        },
        "Succeed" => input,
        "Fail" => {
            let mut parts = Vec::new();
            for key in ["Error", "Cause"] {
                let value = if let Some(path) = state.get(format!("{key}Path")) {
                    data::select(required(&json!({"path":path}), "path")?, &input, &context, &variables)?
                } else {
                    state.get(key).cloned().unwrap_or(json!(if key == "Error" {
                        "States.Failed"
                    } else {
                        "Workflow entered a Fail state"
                    }))
                };
                parts.push(
                    value
                        .as_str()
                        .ok_or_else(|| {
                            Error::new(if jsonata { "States.QueryEvaluationError" } else { "States.Runtime" }, "Failure values must be strings")
                        })?
                        .to_owned(),
                );
            }
            runtime["outcome"] = json!({"error":{"code":parts[0],"message":parts[1]}});
            return Ok(clock);
        }
        "Choice" => {
            next = state["Default"].as_str();
            for choice in state["Choices"].as_array().expect("choices") {
                let matches = if state["QueryLanguage"] == "JSONata" {
                    jsonata::matches(&choice["Condition"], &input, &context, &variables)?
                } else {
                    definition::choice(choice, &input, &context, &variables)?
                };
                if matches {
                    next = choice["Next"].as_str();
                    assign = choice.get("Assign");
                    output_field = choice.get("Output");
                    break;
                }
            }
            if next.is_none() {
                return Err(Error::new(
                    "States.NoChoiceMatched",
                    "No choice matched and no Default was provided",
                ));
            }
            input
        }
        "Wait" => {
            if runtime.get("waitUntil").is_none() {
                let until = if state.get("Seconds").is_some() || state.get("SecondsPath").is_some()
                {
                    let seconds = if let Some(path) = state.get("SecondsPath") {
                        data::select(path.as_str().expect("path"), &input, &context, &variables)?
                    } else {
                        state["Seconds"].clone()
                    };
                    clock
                        + seconds.as_u64().filter(|v| *v <= 99999999).ok_or_else(|| {
                            Error::new(if jsonata { "States.QueryEvaluationError" } else { "States.Runtime" }, "Wait seconds must be a nonnegative integer")
                        })? as f64
                } else {
                    let timestamp = if let Some(path) = state.get("TimestampPath") {
                        data::select(path.as_str().expect("path"), &input, &context, &variables)?
                    } else {
                        state["Timestamp"].clone()
                    };
                    chrono::DateTime::parse_from_rfc3339(timestamp.as_str().ok_or_else(|| {
                        Error::new(if jsonata { "States.QueryEvaluationError" } else { "States.Runtime" }, "Wait timestamp must be a string")
                    })?)
                    .map_err(|_| Error::new(if jsonata { "States.QueryEvaluationError" } else { "States.Runtime" }, "Invalid wait timestamp"))?
                    .timestamp() as f64
                };
                runtime["waitUntil"] = json!(until);
            }
            let until = runtime["waitUntil"].as_f64().expect("wait");
            if until > clock && inspection.is_none() {
                return Ok(until);
            }
            input
        }
        "Task" | "Map" | "Parallel" if inspection.is_some() => {
            let mock = inspection.as_ref().expect("inspection").mock.clone();
            if let Some(error) = mock.get("errorOutput") {
                inspection.as_mut().expect("inspection").error = Some((required(error,"error")?.into(),error["cause"].as_str().unwrap_or("").into()));
                return task_failure(db, doc, runtime, state, &Error::new(required(error,"error")?, error["cause"].as_str().unwrap_or("")), clock, &context, budget);
            }
            let result: Value = serde_json::from_str(required(&mock,"result")?).map_err(|_| invalid("mock.result must contain JSON"))?;
            size(&result)?;
            test_state::record(&mut inspection,"result",&result);
            if assign.is_some() { assignment_result = Some(result.clone()); }
            let result = if let Some(selector) = state.get("ResultSelector") { data::template(selector,&result,&context,&variables)? } else { result };
            size(&result)?;
            if !jsonata { test_state::record(&mut inspection,"afterResultSelector",&result); }
            data::merge(state.get("ResultPath"),&original,result)?
        }
        "Map" | "Parallel" => {
            let Some(result) = branches::run(
                db, ctx, doc, snapshot, runtime, state, &input, &context, clock, budget,
            )?
            else {
                return Ok(runtime["available"].as_f64().unwrap_or(clock));
            };
            if assign.is_some() { assignment_result = Some(result.clone()); }
            let result = if let Some(selector) = state.get("ResultSelector") {
                data::template(selector, &result, &context, &variables)?
            } else {
                result
            };
            size(&result)?;
            data::merge(state.get("ResultPath"), &original, result)?
        }
        "Task" => {
            let resource = required(state, "Resource")?;
            let (service, _, _) = definition::task(resource)?;
            if resource.split(':').nth(1) != Some(ctx.partition()) {
                return Err(Error::new(
                    "States.TaskFailed",
                    "Task resource belongs to another partition",
                ));
            }
            if service == "lambda"
                && resource.split(':').nth(2) == Some("states")
                && matches!(
                    input.get("Payload"),
                    Some(Value::Bool(_) | Value::Number(_))
                )
            {
                return Err(Error::new(
                    "States.Runtime",
                    "The Payload parameter must be a string, object, array or null",
                ));
            }
            let cached = runtime["task"].as_str().map(str::to_owned);
            let enabled = matches!(service, "states" | "sfn" | "activity")
                || service == "sqs" && cfg!(feature = "sqs")
                || service == "sns" && cfg!(feature = "sns")
                || matches!(service, "events" | "eventbridge") && cfg!(feature = "eventbridge")
                || service == "scheduler" && cfg!(feature = "scheduler")
                || service == "cloudwatch" && cfg!(feature = "cloudwatch")
                || service == "dynamodb" && cfg!(feature = "dynamodb")
                || service == "lambda" && cfg!(feature = "lambda")
                || service == "ecs" && cfg!(any(feature = "ecs", feature = "discovery"));
            if !enabled && cached.is_none() {
                return Err(Error::new(
                    "ServiceDisabled",
                    "The workflow task service is not enabled in this build",
                ));
            }
            let timeout = if let Some(path) = state.get("TimeoutSecondsPath") {
                data::select(path.as_str().expect("path"), &filtered, &context, &variables)?
                    .as_u64()
                    .filter(|v| *v > 0 && *v <= 99999999)
                    .ok_or_else(|| {
                        Error::new("States.Runtime", "Task timeout must be a positive integer")
                    })?
            } else {
                state.get("TimeoutSeconds").map(|value| value.as_u64().filter(|v| *v > 0 && *v <= 99999999)
                    .ok_or_else(|| jsonata::error("Task timeout must be a positive integer"))).transpose()?.unwrap_or(31536000)
            };
            let heartbeat = if let Some(path) = state.get("HeartbeatSecondsPath") {
                Some(
                    data::select(path.as_str().expect("path"), &filtered, &context, &variables)?
                        .as_u64()
                        .filter(|v| *v > 0 && *v <= 99999999)
                        .ok_or_else(|| {
                            Error::new(
                                "States.Runtime",
                                "Heartbeat interval must be a positive integer",
                            )
                        })?,
                )
            } else {
                state.get("HeartbeatSeconds").map(|value| value.as_u64().filter(|v| *v > 0 && *v <= 99999999)
                    .ok_or_else(|| jsonata::error("Heartbeat interval must be a positive integer"))).transpose()?
            };
            if heartbeat.is_some_and(|value| value >= timeout) {
                return Err(Error::new(
                    if jsonata { "States.QueryEvaluationError" } else { "States.Runtime" },
                    "Heartbeat interval must be less than task timeout",
                ));
            }
            let result = if let Some(id) = cached {
                match tasks::poll(db, &id, clock)? {
                    tasks::Poll::Pending(deadline) => return Ok(deadline),
                    tasks::Poll::Finished(result) => {
                        runtime.as_object_mut().expect("runtime").remove("task");
                        result
                    }
                }
            } else {
                if service == "activity"
                    && let Err(error) = activities::get(db, ctx, resource)
                {
                    task_history(
                        db,
                        required(doc, "executionArn")?,
                        resource,
                        "ScheduleFailed",
                        json!({"error":error.code,"cause":error.message}),
                        ctx,
                    )?;
                    return task_failure(db, doc, runtime, state, &error, clock, &context, budget);
                }
                let poll = runtime.as_object_mut().expect("runtime").remove("sqsPoll");
                if poll.is_none() {
                    let mut scheduled =
                        json!({"parameters":input.to_string(),"timeoutInSeconds":timeout});
                    if let Some(heartbeat) = heartbeat {
                        scheduled["heartbeatInSeconds"] = json!(heartbeat);
                    }
                    task_history(
                        db,
                        required(doc, "executionArn")?,
                        resource,
                        "Scheduled",
                        scheduled,
                        ctx,
                    )?;
                }
                if service == "activity" {
                    // Activity task and heartbeat clocks begin when a worker claims the task.
                    let deadline = clock + 31536000.0;
                    let id = tasks::schedule(
                        db,
                        required(doc, "executionArn")?,
                        resource,
                        &input,
                        deadline,
                    )?;
                    callbacks::register(
                        db,
                        required(doc, "executionArn")?,
                        &id,
                        required(runtime, "token")?,
                        heartbeat,
                        None,
                    )?;
                    db.execute(
                        "UPDATE stepfunctions_callbacks SET timeout_seconds=?2 WHERE task=?1",
                        params![id, timeout as i64],
                    )?;
                    runtime["task"] = json!(id);
                    return Ok(deadline);
                }
                if matches!(service, "ecs" | "lambda") {
                    let deadline = clock + timeout as f64;
                    let execution = required(doc, "executionArn")?;
                    let id = if service == "ecs" {
                        ecs::schedule(db, ctx, execution, resource, &input, deadline)?
                    } else {
                        tasks::schedule(db, execution, resource, &input, deadline)?
                    };
                    if callbacks::is_callback(resource) {
                        callbacks::register(
                            db,
                            execution,
                            &id,
                            required(runtime, "token")?,
                            heartbeat,
                            None,
                        )?;
                    }
                    runtime["task"] = json!(id);
                    return Ok(deadline);
                }
                if poll.is_none() {
                    task_history(
                        db,
                        required(doc, "executionArn")?,
                        resource,
                        "Started",
                        json!({}),
                        ctx,
                    )?;
                }
                let mut wait = 0;
                db.execute_batch("SAVEPOINT workflow_task")?;
                let trace = doc["traceHeader"].as_str()
                    .filter(|_| snapshot["tracingConfiguration"]["enabled"] == true);
                let result = if let Some(poll) = &poll && clock >= poll["until"].as_f64().expect("poll deadline") {
                    if poll["timeout"] == true {
                        Err(Error::new("States.Timeout", "Task exceeded its timeout"))
                    } else {
                        Ok((json!({}), None))
                    }
                } else if matches!(service, "states" | "sfn") {
                    nested::invoke(
                        db,
                        ctx,
                        required(doc, "executionArn")?,
                        resource,
                        &input,
                        &state["Parameters"],
                        trace,
                        clock + timeout as f64,
                    )
                } else {
                    task(db, ctx, resource, doc, trace, &input, &mut wait).map(|value| (value, None))
                };
                if wait > 0 {
                    db.execute_batch("RELEASE workflow_task")?;
                    let poll = poll.unwrap_or_else(|| json!({
                        "input":input, "until":clock + wait.min(timeout as i64) as f64,
                        "timeout":timeout <= wait as u64
                    }));
                    let until = poll["until"].as_f64().expect("poll deadline");
                    runtime["sqsPoll"] = poll;
                    return Ok((clock + 0.1).min(until));
                }
                // PutEvents accepts valid entries even if another entry failed.
                // Retrying the optimized task submits the entire batch again.
                let partial = service == "events" && result.as_ref().is_ok_and(|(response, _)|
                    response["FailedEntryCount"].as_u64().unwrap_or_default() > 0);
                let result = result.and_then(|(submitted, id)| {
                    if partial {
                        return Err(Error::new("EventBridge.FailedEntry", submitted.to_string()));
                    }
                    if callbacks::is_callback(resource) {
                        let id = tasks::schedule(
                            db,
                            required(doc, "executionArn")?,
                            resource,
                            &input,
                            clock + timeout as f64,
                        )?;
                        callbacks::register(
                            db,
                            required(doc, "executionArn")?,
                            &id,
                            required(runtime, "token")?,
                            heartbeat,
                            Some(clock),
                        )?;
                        Ok((submitted, Some(id)))
                    } else {
                        Ok((submitted, id))
                    }
                });
                if result.is_ok() || partial {
                    db.execute_batch("RELEASE workflow_task")?;
                } else {
                    db.execute_batch("ROLLBACK TO workflow_task; RELEASE workflow_task")?;
                }
                match result {
                    Ok((submitted, Some(id))) => {
                        runtime["task"] = json!(id);
                        if !resource.ends_with(":aws-sdk:sfn:startSyncExecution") {
                            task_history(
                                db,
                                required(doc, "executionArn")?,
                                resource,
                                "Submitted",
                                json!({"output":submitted.to_string(),"outputDetails":{"truncated":false}}),
                                ctx,
                            )?;
                        }
                        return Ok(clock + heartbeat.unwrap_or(timeout) as f64);
                    }
                    Ok((result, None)) => Ok(result),
                    Err(error) => Err(error),
                }
            };
            match result {
                Ok(result) => {
                    size(&result)?;
                    task_history(
                        db,
                        required(doc, "executionArn")?,
                        resource,
                        "Succeeded",
                        json!({"output":result.to_string(),"outputDetails":{"truncated":false}}),
                        ctx,
                    )?;
                    if assign.is_some() { assignment_result = Some(result.clone()); }
                    let result = if let Some(selector) = state.get("ResultSelector") {
                        data::template(selector, &result, &context, &variables)?
                    } else {
                        result
                    };
                    size(&result)?;
                    data::merge(state.get("ResultPath"), &original, result)?
                }
                Err(error) => {
                    if error.status.is_server_error() {
                        return Err(error);
                    }
                    task_history(
                        db,
                        required(doc, "executionArn")?,
                        resource,
                        if matches!(
                            error.code.as_str(),
                            "States.Timeout" | "States.HeartbeatTimeout"
                        ) {
                            "TimedOut"
                        } else {
                            "Failed"
                        },
                        json!({"error":error.code,"cause":error.message}),
                        ctx,
                    )?;
                    return task_failure(db, doc, runtime, state, &error, clock, &context, budget);
                }
            }
        }
        _ => return Err(Error::unsupported(kind)),
    };
    if !jsonata && matches!(kind,"Pass"|"Task"|"Map"|"Parallel") { test_state::record(&mut inspection,"afterResultPath",&output); }
    let mut bindings = bindings;
    if jsonata && matches!(kind, "Task" | "Map" | "Parallel") { bindings["result"] = output.clone(); }
    let assigned = variables::evaluate(assign, jsonata, assignment_result.as_ref().unwrap_or(&output), &bindings, &context, &variables)?;
    let output = if jsonata {
        if let Some(value) = output_field { jsonata::evaluate(value, &bindings, &variables)? }
        else { output }
    } else { data::filter(state.get("OutputPath"), &output, &context, &variables)? };
    size(&output)?;
    variables::commit(runtime, &assigned, budget)?;
    advance(db, doc, runtime, state, output, next, &assigned)?;
    Ok(clock)
}
// Terminal parents no longer enter the execution scheduler. Drain their durable
// export queue separately, sharing each S3 checkpoint with its queue update.
#[cfg(feature = "s3")]
fn export_cancelled_maps(db: &Connection, clock: f64) -> Result<(), Error> {
    let rows = {
        let mut statement = db.prepare("SELECT q.map_run,q.attempts,m.account,m.region,m.document,m.runtime FROM stepfunctions_map_exports q JOIN stepfunctions_map_runs m ON m.arn=q.map_run WHERE q.available<=?1 ORDER BY q.available,q.created LIMIT 2")?;
        statement
            .query_map([clock], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, u32>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, String>(5)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    for (id, attempts, account, region, document, runtime) in rows {
        let mut doc: Value = serde_json::from_str(&document)?;
        let mut runtime: Value = serde_json::from_str(&runtime)?;
        // Express children continue running after their parent is stopped.
        if map_runs::has_running_children(db, &id)? {
            db.execute("UPDATE stepfunctions_map_exports SET available=?2 WHERE map_run=?1",params![id,clock+0.1])?;
            continue;
        }
        // A redriven parent owns its writer again; never export active children.
        if doc["status"] != "ABORTED" || runtime["resultWriter"]["complete"] == true {
            db.execute(
                "DELETE FROM stepfunctions_map_exports WHERE map_run=?1",
                [&id],
            )?;
            continue;
        }
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        match result_writer::write(db, &ctx, &mut doc, &mut runtime) {
            Ok(result) => {
                runtime["resultWriter"]
                    .as_object_mut()
                    .expect("writer")
                    .remove("exportError");
                if result.is_some() {
                    db.execute(
                        "DELETE FROM stepfunctions_map_exports WHERE map_run=?1",
                        [&id],
                    )?;
                } else {
                    db.execute("UPDATE stepfunctions_map_exports SET attempts=0,available=?2 WHERE map_run=?1",params![id,clock+0.05])?;
                }
            }
            Err(error) => {
                runtime["resultWriter"]["exportError"] =
                    json!({"error":error.code,"cause":error.message});
                if attempts >= 4 {
                    tracing::error!(map_run=%id,%error,"Cancelled Map result export exhausted retries");
                    db.execute(
                        "DELETE FROM stepfunctions_map_exports WHERE map_run=?1",
                        [&id],
                    )?;
                } else {
                    tracing::warn!(map_run=%id,%error,"Cancelled Map result export will retry");
                    db.execute("UPDATE stepfunctions_map_exports SET attempts=?2,available=?3 WHERE map_run=?1",params![id,attempts+1,clock+f64::from(1u32<<attempts)])?;
                }
            }
        }
        db.execute(
            "UPDATE stepfunctions_map_runs SET document=?2,runtime=?3 WHERE arn=?1",
            params![id, doc.to_string(), runtime.to_string()],
        )?;
    }
    Ok(())
}

/// Advance due workflows; task effects and their checkpoints share a transaction.
pub fn tick(store: &Store) -> Result<usize, Error> {
    tick_with_endpoint(store, "")
}

pub fn tick_with_endpoint(store: &Store, endpoint: &str) -> Result<usize, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let clock = now();
    #[cfg(feature = "s3")]
    export_cancelled_maps(&tx, clock)?;
    let rows = {
        let mut stmt=tx.prepare("SELECT arn,account,region,document,snapshot,runtime FROM stepfunctions_executions WHERE status='RUNNING' AND available<=?1 ORDER BY available,arn LIMIT 100")?;
        stmt.query_map([clock], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, String>(5)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    let count = rows.len();
    for (arn, account, region, document, snapshot, runtime) in rows {
        if !tx.query_row(
            "SELECT status='RUNNING' FROM stepfunctions_executions WHERE arn=?1",
            [&arn],
            |row| row.get::<_, bool>(0),
        )? {
            continue;
        }
        let ctx = Context {
            account,
            region,
            endpoint: endpoint.to_owned(),
            identity: None,
            access_key: String::new(),
        };
        let mut doc: Value = serde_json::from_str(&document)?;
        let snapshot: Value = serde_json::from_str(&snapshot)?;
        let mut runtime: Value = serde_json::from_str(&runtime)?;
        let express = snapshot["type"] == "EXPRESS";
        let history_count: i64 = tx.query_row(
            "SELECT count(*) FROM stepfunctions_history WHERE execution=?1",
            [&arn],
            |r| r.get(0),
        )?;
        let definition: Value = serde_json::from_str(required(&snapshot, "definition")?)?;
        let deadline = doc.get("redriveDate").unwrap_or(&doc["startDate"]).as_f64().expect("start")
            + definition["TimeoutSeconds"]
                .as_f64()
                .unwrap_or(31536000.0)
                .min(if express { 300.0 } else { 31536000.0 });
        let mut budget = Budget { steps: 200, variable_bytes: variables::bytes(&runtime) };
        let outcome = if clock >= deadline {
            branches::cancel(&tx, &arn, &runtime)?;
            complete(
                &tx,
                &mut doc,
                "TIMED_OUT",
                None,
                Some(&Error::new(
                    "States.Timeout",
                    "Execution exceeded its timeout",
                )),
            )?;
            Ok(clock)
        } else if !express && history_count >= 24999 {
            Err(Error::new(
                "States.HistoryLimitExceeded",
                "Execution history exceeded its local limit",
            ))
        } else {
            step(
                &tx,
                &ctx,
                &doc,
                &snapshot,
                &definition,
                &mut runtime,
                clock,
                &mut budget,
            )
        };
        let available = match outcome {
            Ok(available) => available,
            Err(error) if error.code == "ServiceDisabled" => clock + 1.0,
            Err(error) if error.status.is_server_error() => return Err(error),
            Err(error) => {
                branches::cancel(&tx, &arn, &runtime)?;
                complete(&tx, &mut doc, "FAILED", None, Some(&error))?;
                clock
            }
        };
        if !express
            && doc["status"] == "RUNNING"
            && runtime.get("outcome").is_none()
            && available > clock
            && tx.query_row(
                "SELECT COALESCE(MAX(id),0)>=24999 FROM stepfunctions_history WHERE execution=?1",
                [&arn],
                |row| row.get::<_, bool>(0),
            )?
        {
            branches::cancel(&tx, &arn, &runtime)?;
            runtime["outcome"] = json!({"error":{"code":"States.HistoryLimitExceeded","message":"Execution history exceeded its local limit"}});
        }
        if doc["status"] == "RUNNING"
            && let Some(outcome) = runtime.get("outcome")
        {
            if let Some(error) = outcome.get("error") {
                complete(
                    &tx,
                    &mut doc,
                    "FAILED",
                    None,
                    Some(&Error::new(
                        error["code"].as_str().expect("error code"),
                        error["message"].as_str().expect("error message"),
                    )),
                )?;
            } else {
                complete(&tx, &mut doc, "SUCCEEDED", Some(&outcome["output"]), None)?;
            }
        }
        let available = available.min(deadline);
        tx.execute("UPDATE stepfunctions_executions SET document=?2,runtime=?3,status=?4,available=?5 WHERE arn=?1",params![arn,doc.to_string(),runtime.to_string(),required(&doc,"status")?,available])?;
    }
    tx.commit()?;
    Ok(count)
}
