use super::*;

pub(super) fn is_callback(resource: &str) -> bool {
    resource.ends_with(".waitForTaskToken")
}
fn hash(token: &str) -> String {
    format!("{:x}", Sha256::digest(token))
}
pub(super) fn register(
    db: &Connection,
    execution: &str,
    task: &str,
    token: &str,
    heartbeat: Option<u64>,
    submitted: Option<f64>,
) -> Result<(), Error> {
    db.execute("INSERT INTO stepfunctions_callbacks(token,execution,task,heartbeat_seconds,heartbeat,submitted) VALUES(?1,?2,?3,?4,?5,?6)",params![hash(token),execution,task,heartbeat.map(|v|v as i64),heartbeat.zip(submitted).map(|(seconds,clock)|clock+seconds as f64),submitted])?;
    Ok(())
}
pub(super) fn deadline(db: &Connection, task: &str, deadline: f64) -> Result<(f64, bool), Error> {
    let heartbeat: Option<f64> = db
        .query_row(
            "SELECT heartbeat FROM stepfunctions_callbacks WHERE task=?1 AND submitted IS NOT NULL",
            [task],
            |row| row.get(0),
        )
        .optional()?
        .flatten();
    Ok(match heartbeat {
        Some(heartbeat) if heartbeat < deadline => (heartbeat, true),
        _ => (deadline, false),
    })
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let token = required(input, "taskToken")?;
    if token.len() > 2048 {
        return Err(invalid("taskToken exceeds 2048 characters"));
    }
    let token = hash(token);
    let row = db.query_row("SELECT c.task,c.heartbeat_seconds,CASE WHEN c.submitted IS NOT NULL THEN c.heartbeat END,e.arn,e.account,e.region,e.status,COALESCE(json_extract(e.document,'$.redriveDate'),e.created),e.snapshot,t.deadline,t.outcome,c.submitted IS NULL AND COALESCE(t.resource LIKE 'arn:%:states:%:activity:%',0) FROM stepfunctions_callbacks c JOIN stepfunctions_executions e ON e.arn=c.execution LEFT JOIN stepfunctions_tasks t ON t.id=c.task WHERE c.token=?1",[&token],|r|Ok((r.get::<_,Option<String>>(0)?,r.get::<_,Option<i64>>(1)?,r.get::<_,Option<f64>>(2)?,r.get::<_,String>(3)?,r.get::<_,String>(4)?,r.get::<_,String>(5)?,r.get::<_,String>(6)?,r.get::<_,f64>(7)?,r.get::<_,String>(8)?,r.get::<_,Option<f64>>(9)?,r.get::<_,Option<String>>(10)?,r.get::<_,bool>(11)?))).optional()?;
    let Some((
        task,
        interval,
        heartbeat,
        execution,
        account,
        region,
        status,
        started,
        snapshot,
        deadline,
        outcome,
        unclaimed_activity,
    )) = row
    else {
        return Err(Error::new("InvalidToken", "Invalid task token"));
    };
    if account != ctx.account {
        return Err(Error::new(
            "AccessDeniedException",
            "Task token belongs to another account",
        ));
    }
    if region != ctx.region || unclaimed_activity {
        return Err(Error::new("InvalidToken", "Invalid task token"));
    }
    let clock = now();
    let snapshot: Value = serde_json::from_str(&snapshot)?;
    let definition: Value = serde_json::from_str(required(&snapshot, "definition")?)?;
    let expired = || {
        Error::new(
            "TaskTimedOut",
            "Task token has expired or its task has already closed",
        )
    };
    let task = task.ok_or_else(expired)?;
    if status != "RUNNING"
        || outcome.is_some()
        || deadline.is_none_or(|value| value <= clock)
        || heartbeat.is_some_and(|value| value <= clock)
        || started + definition["TimeoutSeconds"].as_f64().unwrap_or(31536000.0) <= clock
    {
        return Err(expired());
    }
    if action == "SendTaskHeartbeat" {
        db.execute(
            "UPDATE stepfunctions_callbacks SET heartbeat=?2 WHERE token=?1",
            params![token, interval.map(|seconds| clock + seconds as f64)],
        )?;
        return Ok(json!({}));
    }
    let outcome = if action == "SendTaskSuccess" {
        let raw = input["output"]
            .as_str()
            .ok_or_else(|| invalid("output must be a JSON string"))?;
        if raw.len() > 262144 {
            return Err(invalid("output exceeds 256 KiB"));
        }
        let output: Value = serde_json::from_str(raw)
            .map_err(|_| Error::new("InvalidOutput", "Output must contain valid JSON"))?;
        json!({"result":output})
    } else {
        let mut values = Vec::new();
        for (field, maximum) in [("error", 256), ("cause", 32768)] {
            let value = match input.get(field) {
                None | Some(Value::Null) => "",
                Some(value) => value
                    .as_str()
                    .ok_or_else(|| invalid(format!("{field} must be a string")))?,
            };
            if value.chars().count() > maximum {
                return Err(invalid(format!("{field} exceeds {maximum} characters")));
            }
            values.push(value);
        }
        json!({"error":{"code":values[0],"message":values[1]}})
    };
    db.execute(
        "UPDATE stepfunctions_tasks SET outcome=?2,completed=?3 WHERE id=?1",
        params![task, outcome.to_string(), clock],
    )?;
    db.execute(
        "UPDATE stepfunctions_executions SET available=?2 WHERE arn=?1",
        params![execution, clock],
    )?;
    Ok(json!({}))
}

pub(super) fn pending(db: &Connection, task: &str) -> Result<bool, Error> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM stepfunctions_callbacks WHERE task=?1 AND submitted IS NULL)",
        [task],
        |row| row.get(0),
    )?)
}
#[cfg(feature = "lambda")]
pub(super) fn submitted(
    db: &Connection,
    ctx: &Context,
    execution: &str,
    resource: &str,
    task: &str,
    outcome: &Value,
    completed: f64,
) -> Result<(), Error> {
    if !pending(db, task)? {
        return Ok(());
    }
    let deadline: f64 = db.query_row(
        "SELECT deadline FROM stepfunctions_tasks WHERE id=?1",
        [task],
        |row| row.get(0),
    )?;
    db.execute("UPDATE stepfunctions_callbacks SET submitted=?2,heartbeat=CASE WHEN heartbeat_seconds IS NOT NULL AND (SELECT outcome FROM stepfunctions_tasks WHERE id=?1) IS NULL THEN MAX(COALESCE(heartbeat,?2+heartbeat_seconds),?2+heartbeat_seconds) END WHERE task=?1",params![task,completed])?;
    if completed > deadline {
        // An early callback cannot make an invocation that outlived its task succeed.
        db.execute(
            "UPDATE stepfunctions_tasks SET outcome=NULL,completed=NULL WHERE id=?1",
            [task],
        )?;
    } else if outcome.get("error").is_some() {
        db.execute(
            "UPDATE stepfunctions_tasks SET outcome=?2,completed=?3 WHERE id=?1",
            params![task, outcome.to_string(), completed],
        )?;
    } else {
        if let Err(error) = executions::task_history(
            db,
            execution,
            resource,
            "Submitted",
            json!({"output":outcome["result"].to_string(),"outputDetails":{"truncated":false}}),
            ctx,
        ) {
            if error.code != "States.HistoryLimitExceeded" {
                return Err(error);
            }
            let failed = json!({"error":{"code":error.code,"message":error.message}});
            db.execute(
                "UPDATE stepfunctions_tasks SET outcome=?2,completed=?3 WHERE id=?1",
                params![task, failed.to_string(), completed],
            )?;
        }
    }
    db.execute(
        "UPDATE stepfunctions_executions SET available=?2 WHERE arn=?1 AND status='RUNNING'",
        params![execution, now()],
    )?;
    Ok(())
}
