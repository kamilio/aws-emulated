use super::*;

pub(super) fn emit(db: &Connection, doc: &Value) -> Result<(), Error> {
    let execution = required(doc, "executionArn")?;
    if express::is_execution(execution) {
        return Ok(());
    }
    let parts: Vec<_> = execution.split(':').collect();
    let mut detail = json!({});
    for field in [
        "executionArn",
        "stateMachineArn",
        "stateMachineVersionArn",
        "stateMachineAliasArn",
        "name",
        "status",
        "input",
        "inputDetails",
        "output",
        "outputDetails",
        "error",
        "cause",
        "redriveCount",
        "redriveDate",
        "redriveStatus",
        "redriveStatusReason",
    ] {
        detail[field] = doc[field].clone();
    }
    for field in ["startDate", "stopDate"] {
        detail[field] = doc[field]
            .as_f64()
            .map(|value| json!((value * 1000.0).round() as i64))
            .unwrap_or(Value::Null);
    }
    let bytes = |field: &str| {
        doc[field]
            .as_str()
            .map(|value| json!(value).to_string().len())
            .unwrap_or(0)
    };
    // AWS excludes input when both escaped payloads exceed 248 KiB, then considers output alone.
    if bytes("input") + bytes("output") > 248 * 1024 {
        detail["input"] = Value::Null;
        detail["inputDetails"] = json!({"included":false});
    }
    if bytes("output") > 248 * 1024 {
        detail["output"] = Value::Null;
        detail["outputDetails"] = json!({"included":false});
    }
    let clock = doc["stopDate"]
        .as_f64()
        .or_else(|| doc["startDate"].as_f64())
        .expect("execution time");
    let event = json!({"version":"0","id":uuid::Uuid::new_v4().to_string(),"detail-type":"Step Functions Execution Status Change",
        "source":"aws.states","account":parts[4],"region":parts[3],"time":executions::stamp(clock),"resources":[execution],"detail":detail});
    db.execute(
        "INSERT INTO stepfunctions_events(account,region,document) VALUES(?1,?2,?3)",
        params![parts[4], parts[3], event.to_string()],
    )?;
    Ok(())
}

/// Deliver persisted Standard workflow status changes to the default EventBridge bus.
#[cfg(feature = "eventbridge")]
pub fn deliver(store: &Store) -> Result<usize, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let rows = {
        let mut statement = tx.prepare(
            "SELECT id,account,region,document FROM stepfunctions_events ORDER BY id LIMIT 100",
        )?;
        statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    let count = rows.len();
    for (id, account, region, document) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        crate::eventbridge::route(
            &tx,
            &ctx,
            "default",
            &serde_json::from_str(&document)?,
            false,
            0,
        )?;
        tx.execute("DELETE FROM stepfunctions_events WHERE id=?1", [id])?;
    }
    tx.commit()?;
    Ok(count)
}
#[cfg(not(feature = "eventbridge"))]
pub fn deliver(_store: &Store) -> Result<usize, Error> {
    Ok(0)
}
