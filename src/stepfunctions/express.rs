use super::*;

pub(super) fn is_execution(arn: &str) -> bool {
    arn.split(':').nth(5) == Some("express")
}

pub(super) async fn start_sync(
    store: &Store,
    ctx: &Context,
    input: &Value,
) -> Result<Value, Error> {
    if !input.is_object() {
        return Err(invalid("Request must be an object"));
    }
    let included = match input.get("includedData").and_then(Value::as_str) {
        None if input.get("includedData").is_none() => true,
        Some("ALL_DATA") => true,
        Some("METADATA_ONLY") => false,
        _ => return Err(invalid("includedData must be ALL_DATA or METADATA_ONLY")),
    };
    let started = {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let result = executions::handle(&tx, ctx, "StartSyncExecution", input)?;
        tx.commit()?;
        result
    };
    let arn = required(&started, "executionArn")?;
    loop {
        tick(store)?;
        let raw: String = store.lock()?.query_row(
            "SELECT document FROM stepfunctions_executions WHERE arn=?1",
            [arn],
            |row| row.get(0),
        )?;
        let mut doc: Value = serde_json::from_str(&raw)?;
        if doc["status"] != "RUNNING" {
            // The sync API reports the caller's qualified reference without separate alias/version fields.
            doc["stateMachineArn"] = input["stateMachineArn"].clone();
            for field in ["stateMachineVersionArn", "stateMachineAliasArn"] {
                doc.as_object_mut().expect("execution").remove(field);
            }
            if included {
                doc["outputDetails"] = json!({"included":true});
            } else {
                for field in [
                    "input",
                    "inputDetails",
                    "output",
                    "outputDetails",
                    "error",
                    "cause",
                ] {
                    doc.as_object_mut().expect("execution").remove(field);
                }
            }
            return Ok(doc);
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}
