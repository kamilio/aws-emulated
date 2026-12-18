use super::*;

#[derive(Default)]
pub struct Worker {
    #[cfg(feature = "lambda")]
    jobs: lambda::Jobs,
}
impl Worker {
    pub fn tick(
        &mut self,
        store: &Store,
        endpoint: &str,
        #[cfg(feature = "lambda")] runtimes: &std::sync::Arc<crate::lambda::Runtimes>,
    ) -> Result<(), Error> {
        #[cfg(feature = "lambda")]
        self.jobs.poll();
        let mut db = store.lock()?;
        let mut tx = db.transaction()?;
        let now = timestamp();
        super::super::associations::tick(&mut tx, endpoint, now)?;
        super::super::automation::tick(&tx, endpoint, now)?;
        let read = |row: &rusqlite::Row<'_>| -> rusqlite::Result<(Context, String)> {
            Ok((
                Context {
                    account: row.get(0)?,
                    region: row.get(1)?,
                    endpoint: endpoint.to_owned(),
                    identity: None,
                    access_key: String::new(),
                },
                row.get(2)?,
            ))
        };
        let rows = tx.prepare_cached(
        "SELECT account,region,document FROM ssm_maintenance_windows
         WHERE json_extract(document,'$.Enabled')=1 AND CASE WHEN json_type(document,'$._Due') IS NULL THEN 0 ELSE json_extract(document,'$._Due') END<=?1
         LIMIT 32"
    )?.query_map([now], read)?.collect::<Result<Vec<_>,_>>()?;
        for (ctx, raw) in rows {
            let mut window: Value = serde_json::from_str(&raw)?;
            let id = required(&window, "WindowId")?.to_owned();
            let due = match window["_Due"].as_f64() {
                Some(time) => Some(time),
                None => match next(&window, window["ModifiedDate"].as_f64().unwrap_or(now)) {
                    Ok(time) => time,
                    Err(error) => {
                        tracing::warn!(%id, %error, "Skipping invalid stored maintenance schedule");
                        None
                    }
                },
            };
            if let Some(time) = due.filter(|t| *t <= now) {
                window["_Due"] = json!(next(&window, now)?);
                let overlap: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM ssm_window_executions WHERE account=?1 AND region=?2
                 AND window_id=?3 AND json_extract(document,'$.Status') IN ('IN_PROGRESS','CANCELLING'))",
                params![ctx.account,ctx.region,id], |r| r.get(0))?;
                let nodes = if !overlap && targets::uses_inventory(&window) {
                    super::super::instances::nodes(&tx, &ctx)?
                } else {
                    BTreeMap::new()
                };
                let run = execution(&tx, &ctx, &window, &nodes, time, now, overlap);
                tx.execute(
                    "INSERT INTO ssm_window_executions VALUES(?1,?2,?3,?4,?5)",
                    params![
                        ctx.account,
                        ctx.region,
                        id,
                        required(&run, "WindowExecutionId")?,
                        run.to_string()
                    ],
                )?;
            } else {
                window["_Due"] = json!(due);
            }
            tx.execute("UPDATE ssm_maintenance_windows SET document=?4 WHERE account=?1 AND region=?2 AND window_id=?3",
            params![ctx.account,ctx.region,id,window.to_string()])?;
        }
        let active = tx
            .prepare_cached(
                "SELECT account,region,document FROM ssm_window_executions
         WHERE json_extract(document,'$.Status') IN ('IN_PROGRESS','CANCELLING')",
            )?
            .query_map([], read)?
            .collect::<Result<Vec<_>, _>>()?;
        for (ctx, raw) in active {
            let mut run: Value = serde_json::from_str(&raw)?;
            if self.advance(&mut tx, &ctx, &mut run, now)? {
                tx.execute("UPDATE ssm_window_executions SET document=?4 WHERE account=?1 AND region=?2 AND execution_id=?3",
                params![ctx.account,ctx.region,required(&run,"WindowExecutionId")?,run.to_string()])?;
            }
        }
        super::super::inventory_export::flush(&mut tx,endpoint)?;
        tx.commit()?;
        drop(db);
        #[cfg(feature = "lambda")]
        self.jobs.submit(runtimes);
        Ok(())
    }
}

fn execution(
    db: &Connection,
    ctx: &Context,
    window: &Value,
    nodes: &BTreeMap<String, Value>,
    due: f64,
    now: f64,
    overlap: bool,
) -> Value {
    let id = uuid::Uuid::new_v4().to_string();
    let end = due + window["Duration"].as_f64().unwrap_or_default() * 3600.0;
    let mut run = json!({"WindowExecutionId":id,"WindowId":window["WindowId"],"Status":"IN_PROGRESS",
        "StartTime":now,"_Cutoff":end-window["Cutoff"].as_f64().unwrap_or_default()*3600.0,
        "TaskIds":[],"_Tasks":[]});
    if overlap {
        run["Status"] = json!("SKIPPED_OVERLAPPING");
        run["EndTime"] = json!(now);
        return run;
    }
    let mut tasks = window["_Tasks"].as_array().cloned().unwrap_or_default();
    tasks.sort_by_key(|t| t["Priority"].as_u64());
    for task in &mut tasks {
        task["WindowExecutionId"] = json!(id);
        task["TaskExecutionId"] = json!(uuid::Uuid::new_v4().to_string());
        task["Type"] = task["TaskType"].clone();
        if let Some(role) = task.get("ServiceRoleArn") {
            task["ServiceRole"] = role.clone();
        }
        if let Some(params) = task.get("TaskParameters") {
            task["TaskParameters"] = json!([params]);
        }
        task["Status"] = json!("PENDING");
        match targets::expand(window, task, nodes, db, ctx) {
            Ok(calls) => task["_Invocations"] = Value::Array(calls),
            Err(error) => {
                task["Status"] = json!("FAILED");
                task["StatusDetails"] = json!(error.to_string());
                task["EndTime"] = json!(now);
            }
        }
    }
    run["TaskIds"] = Value::Array(tasks.iter().map(|t| t["TaskExecutionId"].clone()).collect());
    run["_Tasks"] = Value::Array(tasks);
    run
}

// Latch the first blocking observation. A later recovery must not relaunch the task.
fn poll_alarm(db: &Connection, ctx: &Context, task: &mut Value) -> Result<bool, Error> {
    let Some(config) = task.get("AlarmConfiguration") else {
        return Ok(false);
    };
    if task.get("TriggeredAlarms").is_some() {
        return Ok(false);
    }
    let name = required(&config["Alarms"][0], "Name")?;
    #[cfg(feature = "cloudwatch")]
    let observed = match crate::cloudwatch::alarms::load(db, ctx, name) {
        Ok(alarm) => match alarm["StateValue"].as_str() {
            Some("OK" | "INSUFFICIENT_DATA") => return Ok(false),
            Some("ALARM") => "ALARM",
            _ => "UNKNOWN",
        },
        Err(error) if error.code == "ResourceNotFound" => "UNKNOWN",
        Err(error) => return Err(error),
    };
    #[cfg(not(feature = "cloudwatch"))]
    let observed = {
        let _ = (db, ctx);
        "UNKNOWN"
    };
    if observed == "UNKNOWN" && config["IgnorePollAlarmFailure"] == true {
        return Ok(false);
    }
    let details = format!("CloudWatch alarm {name}: {observed}");
    task["TriggeredAlarms"] = json!([{"Name":name,"State":observed}]);
    task["StatusDetails"] = json!(details);
    Ok(true)
}

fn limit(value: &Value, total: usize) -> usize {
    let text = value.as_str().unwrap_or("1");
    match text.strip_suffix('%') {
        Some(percent) => {
            (total * percent.parse::<usize>().expect("validated percentage")).div_ceil(100)
        }
        None => text.parse().expect("validated limit"),
    }
}

impl Worker {
    fn advance(
        &mut self,
        tx: &mut rusqlite::Transaction<'_>,
        ctx: &Context,
        run: &mut Value,
        now: f64,
    ) -> Result<bool, Error> {
        let cancel = run["Status"] == "CANCELLING";
        let cutoff = now >= run["_Cutoff"].as_f64().expect("cutoff");
        let window_id = run["WindowId"].clone();
        let tasks = run["_Tasks"].as_array_mut().expect("tasks");
        let mut changed = false;
        let mut priority = None;
        for task in tasks.iter_mut() {
            let pending = task["Status"] == "PENDING";
            if !pending && task["Status"] != "IN_PROGRESS" {
                continue;
            }
            let level = task["Priority"].as_u64().unwrap_or_default();
            if !cancel && !cutoff && level != *priority.get_or_insert(level) {
                break;
            }
            if pending {
                task["StartTime"] = json!(now);
                changed = true;
            }
            // Older snapshots deferred targetless invocation creation until the task started.
            if pending && task["_Invocations"].as_array().is_some_and(Vec::is_empty) {
                match targets::expand(
                    &json!({"WindowId":window_id}),
                    task,
                    &BTreeMap::new(),
                    tx,
                    ctx,
                ) {
                    Ok(rows) => task["_Invocations"] = Value::Array(rows),
                    Err(error) => {
                        task["Status"] = json!("FAILED");
                        task["StatusDetails"] = json!(error.to_string());
                        task["EndTime"] = json!(now);
                        continue;
                    }
                }
            }
            if !cancel && poll_alarm(tx, ctx, task)? {
                changed = true;
            }
            let alarm_unknown = task["TriggeredAlarms"][0]["State"] == "UNKNOWN";
            let stop = cancel || task.get("TriggeredAlarms").is_some();
            let mut calls = task["_Invocations"].take();
            let rows = calls.as_array_mut().expect("invocations");
            let max = limit(&task["MaxConcurrency"], rows.len());
            let errors = limit(&task["MaxErrors"], rows.len());
            let mut failures = rows
                .iter()
                .filter(|c| matches!(c["Status"].as_str(), Some("FAILED" | "TIMED_OUT")))
                .count();
            let mut running = 0;
            // Poll all previous launches before admitting more work against the error budget.
            for phase in ["IN_PROGRESS", "PENDING"] {
                for call in rows.iter_mut().filter(|c| c["Status"] == phase) {
                    let new = phase == "PENDING";
                    let status = if new && (stop || cutoff || failures > errors) {
                        if cutoff && !stop {
                            "TIMED_OUT"
                        } else {
                            "CANCELLED"
                        }
                    } else {
                        if new && running >= max {
                            break;
                        }
                        let mut savepoint = tx.savepoint()?;
                        match self.dispatch(&savepoint, ctx, task, call, stop) {
                            Ok(status) => {
                                savepoint.commit()?;
                                status
                            }
                            Err(e) => {
                                savepoint.rollback()?;
                                let details = json!(e.to_string());
                                task["StatusDetails"] = details.clone();
                                call["StatusDetails"] = details;
                                "FAILED"
                            }
                        }
                    };
                    if status == "IN_PROGRESS" {
                        running += 1;
                    }
                    if matches!(status, "FAILED" | "TIMED_OUT") {
                        failures += 1;
                    }
                    if status == phase {
                        continue;
                    }
                    if new && matches!(status, "IN_PROGRESS" | "FAILED") {
                        call["StartTime"] = json!(now);
                    }
                    call["Status"] = json!(status);
                    if status != "IN_PROGRESS" {
                        call["EndTime"] = json!(now);
                    }
                    changed = true;
                }
            }
            let status = if rows
                .iter()
                .any(|c| matches!(c["Status"].as_str(), Some("PENDING" | "IN_PROGRESS")))
            {
                "IN_PROGRESS"
            } else if alarm_unknown {
                "FAILED"
            } else if stop {
                "CANCELLED"
            } else if rows.iter().any(|c| c["Status"] == "FAILED") {
                "FAILED"
            } else if rows.iter().any(|c| c["Status"] == "TIMED_OUT") {
                "TIMED_OUT"
            } else {
                "SUCCESS"
            };
            task["_Invocations"] = calls;
            task["Status"] = json!(status);
            if status != "IN_PROGRESS" {
                task["EndTime"] = json!(now);
                changed = true;
            }
        }
        if tasks
            .iter()
            .any(|t| t["Status"] == "PENDING" || t["Status"] == "IN_PROGRESS")
        {
            return Ok(changed);
        }
        run["Status"] = json!(if cancel {
            "CANCELLED"
        } else if tasks.iter().any(|t| t["Status"] == "FAILED") {
            "FAILED"
        } else if tasks.iter().any(|t| t["Status"] == "CANCELLED") {
            "CANCELLED"
        } else if tasks.iter().any(|t| t["Status"] != "SUCCESS") {
            "TIMED_OUT"
        } else {
            "SUCCESS"
        });
        run["EndTime"] = json!(now);
        Ok(true)
    }

    fn dispatch(
        &mut self,
        db: &Connection,
        ctx: &Context,
        task: &Value,
        call: &mut Value,
        cancel: bool,
    ) -> Result<&'static str, Error> {
        match required(task, "Type")? {
            "AUTOMATION" => automation(db, ctx, task, call, cancel),
            #[cfg(feature = "lambda")]
            "LAMBDA" => self.jobs.advance(db, ctx, required(task, "TaskArn")?, call),
            #[cfg(feature = "stepfunctions")]
            "STEP_FUNCTIONS" => workflow(db, ctx, task, call, cancel),
            other => Err(Error::unsupported(&format!(
                "Maintenance window task {other}"
            ))),
        }
    }
}

fn automation(
    db: &Connection,
    ctx: &Context,
    task: &Value,
    call: &mut Value,
    stop: bool,
) -> Result<&'static str, Error> {
    use super::super::automation;
    if let Some(id) = call["ExecutionId"].as_str() {
        let mut execution = automation::load(db, ctx, id)?;
        if stop
            && matches!(
                execution["AutomationExecutionStatus"].as_str(),
                Some("Pending" | "InProgress" | "Waiting" | "Cancelling")
            )
        {
            automation::handle(
                db,
                ctx,
                "StopAutomationExecution",
                &json!({"AutomationExecutionId": id}),
            )?;
            execution = automation::load(db, ctx, id)?;
        }
        return Ok(match execution["AutomationExecutionStatus"].as_str() {
            Some("Success" | "CompletedWithSuccess") => "SUCCESS",
            Some("Cancelled") => "CANCELLED",
            Some("TimedOut") => "TIMED_OUT",
            Some("Failed" | "Rejected" | "CompletedWithFailure" | "Exited") => "FAILED",
            _ => "IN_PROGRESS",
        });
    }
    let resolved: Value = serde_json::from_str(required(call, "Parameters")?)?;
    let mut input = json!({"DocumentName": task["TaskArn"]});
    for key in ["DocumentVersion", "Parameters"] {
        if let Some(value) = resolved["Automation"].get(key) {
            input[key] = value.clone();
        }
    }
    let result = automation::handle(db, ctx, "StartAutomationExecution", &input)?;
    call["ExecutionId"] = result["AutomationExecutionId"].clone();
    Ok("IN_PROGRESS")
}

#[cfg(feature = "stepfunctions")]
fn workflow(
    db: &Connection,
    ctx: &Context,
    task: &Value,
    call: &mut Value,
    stop: bool,
) -> Result<&'static str, Error> {
    use crate::stepfunctions::request;
    if let Some(arn) = call["ExecutionId"].as_str() {
        let input = json!({"executionArn":arn});
        if stop {
            request(db, ctx, "StopExecution", &input)?;
            return Ok("CANCELLED");
        }
        let result = request(db, ctx, "DescribeExecution", &input)?;
        return Ok(match result["status"].as_str() {
            Some("RUNNING") => "IN_PROGRESS",
            Some("SUCCEEDED") => "SUCCESS",
            Some("TIMED_OUT") => "TIMED_OUT",
            _ => "FAILED",
        });
    }
    let resolved: Value = serde_json::from_str(required(call, "Parameters")?)?;
    let parameters = &resolved["StepFunctions"];
    let mut input = json!({"stateMachineArn":task["TaskArn"]});
    if let Some(name) = parameters.get("Name") {
        input["name"] = name.clone();
    }
    if let Some(payload) = parameters.get("Input") {
        input["input"] = payload.clone();
    }
    let result = request(db, ctx, "StartExecution", &input)?;
    let arn = required(&result, "executionArn")?;
    if arn.contains(":express:") {
        return Err(Error::unsupported("Maintenance window Express workflows"));
    }
    call["ExecutionId"] = json!(arn);
    Ok("IN_PROGRESS")
}
