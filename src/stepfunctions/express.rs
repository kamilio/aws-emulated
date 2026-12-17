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
    let included = included(input.get("includedData"))?;
    let started = {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        authorization::check(&tx, ctx, "StartSyncExecution", input)?;
        let result = executions::handle(&tx, ctx, "StartSyncExecution", input)?;
        tx.commit()?;
        result
    };
    let arn = required(&started, "executionArn")?;
    loop {
        tick_with_endpoint(store, &ctx.endpoint)?;
        let raw: String = store.lock()?.query_row(
            "SELECT document FROM stepfunctions_executions WHERE arn=?1",
            [arn],
            |row| row.get(0),
        )?;
        let doc: Value = serde_json::from_str(&raw)?;
        if doc["status"] != "RUNNING" {
            return Ok(response(doc, included));
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

pub(super) fn included(value: Option<&Value>) -> Result<bool, Error> {
    match value {
        None => Ok(true),
        Some(Value::String(value)) if value == "ALL_DATA" => Ok(true),
        Some(Value::String(value)) if value == "METADATA_ONLY" => Ok(false),
        _ => Err(invalid("includedData must be ALL_DATA or METADATA_ONLY")),
    }
}
pub(super) fn response(mut doc: Value, included: bool) -> Value {
    // The sync API reports the caller's qualified reference without separate alias/version fields.
    doc["stateMachineArn"] = doc
        .get("stateMachineAliasArn")
        .or_else(|| doc.get("stateMachineVersionArn"))
        .unwrap_or(&doc["stateMachineArn"])
        .clone();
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
    doc
}
