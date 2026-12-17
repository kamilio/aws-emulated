//! Resume the saved unsuccessful state of a Standard execution.
use super::*;

fn reason(
    db: &Connection,
    doc: &Value,
    runtime: &Value,
    snapshot: &Value,
    clock: f64,
) -> Result<Option<String>, Error> {
    let reason = if doc.get("mapRunArn").is_some() {
        Some("Distributed Map child redrive is not implemented locally".into())
    } else if !matches!(
        doc["status"].as_str(),
        Some("FAILED" | "ABORTED" | "TIMED_OUT")
    ) {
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
        if matches!(
            definition["States"][required(runtime, "state")?]["Type"].as_str(),
            Some("Map" | "Parallel")
        ) {
            Some(
                "Redrive of unsuccessful Map and Parallel states is not implemented locally".into(),
            )
        } else {
            None
        }
    };
    Ok(reason)
}

pub(super) fn describe(db: &Connection, doc: &mut Value) -> Result<(), Error> {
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
    if let Some(reason) = reason(db, doc, &runtime, &snapshot, clock)? {
        return Err(Error::new("ExecutionNotRedrivable", reason));
    }
    tokens.push(json!({"token":token,"date":clock}));
    if tokens.len() > 10 {
        tokens.drain(..tokens.len() - 10);
    }
    runtime["redriveTokens"] = json!(tokens);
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
