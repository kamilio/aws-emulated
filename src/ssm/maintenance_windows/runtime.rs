use super::*;

pub fn tick(store: &Store, endpoint: &str) -> Result<(), Error> {
    let mut db = store.lock()?;
    let mut tx = db.transaction()?;
    let now = timestamp();
    let rows = tx.prepare_cached(
        "SELECT account,region,document FROM ssm_maintenance_windows
         WHERE json_extract(document,'$.Enabled')=1 AND CASE WHEN json_type(document,'$._Due') IS NULL THEN 0 ELSE json_extract(document,'$._Due') END<=?1
         LIMIT 32"
    )?.query_map([now], read)?.collect::<Result<Vec<_>,_>>()?;
    for (account, region, raw) in rows {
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
                params![account,region,id], |r| r.get(0))?;
            let run = execution(&window, time, now, overlap);
            tx.execute(
                "INSERT INTO ssm_window_executions VALUES(?1,?2,?3,?4,?5)",
                params![
                    account,
                    region,
                    id,
                    required(&run, "WindowExecutionId")?,
                    run.to_string()
                ],
            )?;
        } else {
            window["_Due"] = json!(due);
        }
        tx.execute("UPDATE ssm_maintenance_windows SET document=?4 WHERE account=?1 AND region=?2 AND window_id=?3",
            params![account,region,id,window.to_string()])?;
    }
    let active = tx
        .prepare_cached(
            "SELECT account,region,document FROM ssm_window_executions
         WHERE json_extract(document,'$.Status') IN ('IN_PROGRESS','CANCELLING')",
        )?
        .query_map([], read)?
        .collect::<Result<Vec<_>, _>>()?;
    for (account, region, raw) in active {
        let ctx = Context {
            account,
            region,
            endpoint: endpoint.to_owned(),
            identity: None,
            access_key: String::new(),
        };
        let mut run: Value = serde_json::from_str(&raw)?;
        if advance(&mut tx, &ctx, &mut run, now)? {
            tx.execute("UPDATE ssm_window_executions SET document=?4 WHERE account=?1 AND region=?2 AND execution_id=?3",
                params![ctx.account,ctx.region,required(&run,"WindowExecutionId")?,run.to_string()])?;
        }
    }
    tx.commit()?;
    Ok(())
}

fn read(row: &rusqlite::Row<'_>) -> rusqlite::Result<(String, String, String)> {
    Ok((row.get(0)?, row.get(1)?, row.get(2)?))
}

fn execution(window: &Value, due: f64, now: f64, overlap: bool) -> Value {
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
        task["_Invocations"] = json!([]);
    }
    run["TaskIds"] = Value::Array(tasks.iter().map(|t| t["TaskExecutionId"].clone()).collect());
    run["_Tasks"] = Value::Array(tasks);
    run
}

fn advance(
    tx: &mut rusqlite::Transaction<'_>,
    ctx: &Context,
    run: &mut Value,
    now: f64,
) -> Result<bool, Error> {
    let cancel = run["Status"] == "CANCELLING";
    let cutoff = now >= run["_Cutoff"].as_f64().expect("cutoff");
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
        // Step Functions executions already running at cutoff continue even for CANCEL_TASK.
        if pending && (cancel || cutoff) {
            task["Status"] = json!(if cancel { "CANCELLED" } else { "TIMED_OUT" });
            task["EndTime"] = json!(now);
            changed = true;
            continue;
        }
        if pending {
            task["StartTime"] = json!(now);
            task["_Invocations"] = json!([{"WindowExecutionId": task["WindowExecutionId"],
                "TaskExecutionId":task["TaskExecutionId"],"InvocationId":uuid::Uuid::new_v4().to_string(),
                "TaskType":task["Type"],"StartTime":now,"Parameters":task["TaskInvocationParameters"].to_string()}]);
        }
        let mut savepoint = tx.savepoint()?;
        let status = match workflow(&savepoint, ctx, task, cancel) {
            Ok(status) => {
                savepoint.commit()?;
                status
            }
            Err(error) => {
                savepoint.rollback()?;
                let details = json!(error.to_string());
                task["StatusDetails"] = details.clone();
                task["_Invocations"][0]["StatusDetails"] = details;
                "FAILED"
            }
        };
        if task["Status"] == status {
            continue;
        }
        changed = true;
        task["Status"] = json!(status);
        task["_Invocations"][0]["Status"] = json!(status);
        if status != "IN_PROGRESS" {
            task["EndTime"] = json!(now);
            task["_Invocations"][0]["EndTime"] = json!(now);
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
    } else if tasks.iter().any(|t| t["Status"] != "SUCCESS") {
        "TIMED_OUT"
    } else {
        "SUCCESS"
    });
    run["EndTime"] = json!(now);
    Ok(true)
}

#[cfg(feature = "stepfunctions")]
fn workflow(
    db: &Connection,
    ctx: &Context,
    task: &mut Value,
    stop: bool,
) -> Result<&'static str, Error> {
    use crate::stepfunctions::request;
    if let Some(arn) = task["_Invocations"][0]["ExecutionId"].as_str() {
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
    if task["Type"] != "STEP_FUNCTIONS"
        || task["Targets"].as_array().is_some_and(|t| !t.is_empty())
        || task.get("AlarmConfiguration").is_some()
    {
        return Err(Error::unsupported(
            "Maintenance windows support targetless Step Functions tasks without alarm gating",
        ));
    }
    let parameters = &task["TaskInvocationParameters"]["StepFunctions"];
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
    task["_Invocations"][0]["ExecutionId"] = json!(arn);
    Ok("IN_PROGRESS")
}

#[cfg(not(feature = "stepfunctions"))]
fn workflow(_: &Connection, _: &Context, _: &mut Value, _: bool) -> Result<&'static str, Error> {
    Err(Error::unsupported(
        "Maintenance window execution requires Step Functions",
    ))
}
