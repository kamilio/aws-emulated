//! Resume the saved unsuccessful state of a Standard execution.
use super::*;

fn reason(
    db: &Connection,
    doc: &Value,
    runtime: &Value,
    snapshot: &Value,
    clock: f64,
    map_child: bool,
) -> Result<Option<String>, Error> {
    let reason = if doc.get("mapRunArn").is_some() && !map_child {
        Some("Distributed Map children must be redriven through their parent Map Run".into())
    } else if !matches!(
        doc["status"].as_str(),
        Some("FAILED" | "ABORTED" | "TIMED_OUT")
    ) && !(map_child && doc["status"]=="PENDING_REDRIVE") {
        Some(format!(
            "Execution is {} and cannot be redriven",
            doc["status"].as_str().unwrap_or("unknown")
        ))
    } else if clock - doc["stopDate"].as_f64().unwrap_or(0.0) >= 14.0 * 86400.0 {
        Some("Execution redrivable period exceeded".into())
    } else if clock - doc["startDate"].as_f64().unwrap_or(0.0) >= 365.0 * 86400.0 {
        Some("Execution maximum open time exceeded".into())
    } else if doc["redriveCount"].as_u64().unwrap_or(0) >= 1000 {
        Some("Execution redrive limit exceeded".into())
    } else if db.query_row(
        "SELECT COALESCE(MAX(id),0)>=24999 FROM stepfunctions_history WHERE execution=?1",
        [required(doc, "executionArn")?],
        |row| row.get::<_, bool>(0),
    )? {
        Some("Execution history event limit exceeded".into())
    } else {
        let definition: Value = serde_json::from_str(required(snapshot, "definition")?)?;
        if !map_child && map_runs::distributed(&definition["States"][required(runtime,"state")?]) {
            map_runs::redrive_reason(db,doc,runtime)?
        } else if matches!(
            definition["States"][required(runtime, "state")?]["Type"].as_str(),
            Some("Map" | "Parallel")
        ) && runtime.get("group").is_none()
            && runtime.get("failedGroup").is_none()
            && doc["error"] != "States.DataLimitExceeded"
        {
            Some("No saved branch progress for this execution".into())
        } else {
            None
        }
    };
    Ok(reason)
}

pub(super) fn describe(db: &Connection, doc: &mut Value) -> Result<(), Error> {
    if let Some(map_run)=doc["mapRunArn"].as_str() {
        let resumable:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM stepfunctions_map_runs WHERE arn=?1 AND json_extract(document,'$.status') IN ('FAILED','ABORTED'))",[map_run],|r|r.get(0))?;
        if resumable && child_reason(db,doc)?.is_none() {
            doc["redriveStatus"]=json!("REDRIVABLE_BY_MAP_RUN");
            doc.as_object_mut().expect("execution").remove("redriveStatusReason");
            return Ok(());
        }
    }
    let (runtime, snapshot): (String, String) = db.query_row(
        "SELECT runtime,snapshot FROM stepfunctions_executions WHERE arn=?1",
        [required(doc, "executionArn")?],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    match reason(
        db,
        doc,
        &serde_json::from_str(&runtime)?,
        &serde_json::from_str(&snapshot)?,
        now(),
        false,
    )? {
        Some(reason) => {
            doc["redriveStatus"] = json!("NOT_REDRIVABLE");
            doc["redriveStatusReason"] = json!(reason);
        }
        None => {
            doc["redriveStatus"] = json!("REDRIVABLE");
            doc.as_object_mut()
                .expect("execution")
                .remove("redriveStatusReason");
        }
    }
    Ok(())
}

pub(super) fn handle(db: &Connection, doc: &mut Value, input: &Value) -> Result<Value, Error> {
    resume(db,doc,input,false)
}
pub(super) fn child_reason(db:&Connection,doc:&Value)->Result<Option<String>,Error>{
    let (runtime,snapshot):(String,String)=db.query_row("SELECT runtime,snapshot FROM stepfunctions_executions WHERE arn=?1",[required(doc,"executionArn")?],|r|Ok((r.get(0)?,r.get(1)?)))?;
    reason(db,doc,&serde_json::from_str(&runtime)?,&serde_json::from_str(&snapshot)?,now(),true)
}
pub(super) fn child(db:&Connection,execution:&str)->Result<(),Error>{
    let raw:String=db.query_row("SELECT document FROM stepfunctions_executions WHERE arn=?1",[execution],|r|r.get(0))?;
    resume(db,&mut serde_json::from_str(&raw)?,&json!({}),true)?;
    Ok(())
}
fn resume(db: &Connection, doc: &mut Value, input: &Value, map_child:bool) -> Result<Value, Error> {
    let token = match input.get("clientToken") {
        None => uuid::Uuid::new_v4().to_string(),
        Some(value) => value
            .as_str()
            .filter(|value| {
                !value.is_empty()
                    && value.len() <= 64
                    && value.bytes().all(|byte| (b'!'..=b'~').contains(&byte))
            })
            .ok_or_else(|| {
                invalid(
                    "clientToken must contain 1 to 64 printable ASCII characters without spaces",
                )
            })?
            .to_owned(),
    };
    let execution = required(doc, "executionArn")?.to_owned();
    let (runtime, snapshot): (String, String) = db.query_row(
        "SELECT runtime,snapshot FROM stepfunctions_executions WHERE arn=?1",
        [&execution],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    let mut runtime: Value = serde_json::from_str(&runtime)?;
    let snapshot: Value = serde_json::from_str(&snapshot)?;
    let clock = now();
    let mut tokens = runtime["redriveTokens"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    tokens.retain(|entry| clock - entry["date"].as_f64().unwrap_or(0.0) < 900.0);
    if let Some(entry) = tokens.iter().find(|entry| entry["token"] == token) {
        return Ok(json!({"redriveDate":entry["date"]}));
    }
    if let Some(reason) = reason(db, doc, &runtime, &snapshot, clock,map_child)? {
        return Err(Error::new("ExecutionNotRedrivable", reason));
    }
    let definition:Value=serde_json::from_str(required(&snapshot,"definition")?)?;
    if !map_child && map_runs::distributed(&definition["States"][required(&runtime,"state")?]) {
        map_runs::redrive(db,doc,&mut runtime)?;
    }
    tokens.push(json!({"token":token,"date":clock}));
    if tokens.len() > 10 {
        tokens.drain(..tokens.len() - 10);
    }
    runtime["redriveTokens"] = json!(tokens);
    reset_state(&mut runtime, clock);
    for key in ["stopDate", "output", "outputDetails", "error", "cause"] {
        doc.as_object_mut().expect("execution").remove(key);
    }
    doc["status"] = json!("RUNNING");
    doc["redriveCount"] = json!(doc["redriveCount"].as_u64().unwrap_or(0) + 1);
    doc["redriveDate"] = json!(clock);
    doc["redriveStatus"] = json!("NOT_REDRIVABLE");
    doc["redriveStatusReason"] = json!("Execution is RUNNING and cannot be redriven");
    db.execute("UPDATE stepfunctions_executions SET document=?2,runtime=?3,status='RUNNING',available=?4 WHERE arn=?1",params![execution,doc.to_string(),runtime.to_string(),clock])?;
    executions::history(
        db,
        &execution,
        "ExecutionRedriven",
        json!({"redriveCount":doc["redriveCount"]}),
    )?;
    metrics::emit(db, doc)?;
    events::emit(db, doc)?;
    Ok(json!({"redriveDate":clock}))
}

// Keep completed outputs and the next item cursor. Only failed or interrupted
// child states receive a fresh retry budget and a new task on redrive.
fn reset_state(runtime: &mut Value, clock: f64) {
    for key in [
        "outcome",
        "task",
        "token",
        "waitUntil",
        "enteredAt",
        "available",
    ] {
        runtime.as_object_mut().expect("runtime").remove(key);
    }
    runtime["entered"] = json!(false);
    runtime["attempts"] = json!({});
    runtime["retryCount"] = json!(0);
    if let Some(group) = runtime.as_object_mut().unwrap().remove("failedGroup") {
        runtime["group"] = group;
    }
    if let Some(group) = runtime.get_mut("group") {
        group["resuming"] = json!(true);
        for child in group["active"].as_array_mut().expect("active branches") {
            reset_state(&mut child["runtime"], clock);
            child["available"] = json!(clock);
        }
    }
}
