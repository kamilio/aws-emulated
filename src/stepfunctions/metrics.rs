use super::*;

pub(super) fn emit(db: &Connection, doc: &Value) -> Result<(), Error> {
    let parts: Vec<_> = required(doc, "executionArn")?.split(':').collect();
    let ctx = Context {
        account: parts[4].into(),
        region: parts[3].into(),
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    let running = doc["status"] == "RUNNING";
    let redriven = doc["redriveCount"].as_u64().unwrap_or(0) > 0;
    let start = doc.get("redriveDate").unwrap_or(&doc["startDate"]);
    let timestamp = if running { start } else { &doc["stopDate"] };
    let mut data = Vec::new();
    let mut emit = |name: &str, value: f64, unit: &str| {
        let point = json!({"MetricName":name,"Value":value,"Unit":unit,"Timestamp":timestamp,
            "Dimensions":[{"Name":"StateMachineArn","Value":doc["stateMachineArn"]}]});
        if !name.contains("Redriven") {
            // AWS reports version and alias separately, using the routing decision at start.
            for (key, dimension) in [
                ("stateMachineVersionArn", "Version"),
                ("stateMachineAliasArn", "Alias"),
            ] {
                if let Some((_, qualifier)) = doc[key].as_str().and_then(|arn| arn.rsplit_once(':'))
                {
                    let mut qualified = point.clone();
                    qualified["Dimensions"]
                        .as_array_mut()
                        .unwrap()
                        .push(json!({"Name":dimension,"Value":qualifier}));
                    data.push(qualified);
                }
            }
        }
        data.push(point);
    };
    emit(
        if redriven {
            "ExecutionsRedriven"
        } else {
            "ExecutionsStarted"
        },
        if running { 1.0 } else { 0.0 },
        "Count",
    );
    if !running {
        let name = match doc["status"].as_str() {
            Some("SUCCEEDED") => "ExecutionsSucceeded",
            Some("FAILED") => "ExecutionsFailed",
            Some("TIMED_OUT") => "ExecutionsTimedOut",
            Some("ABORTED") => "ExecutionsAborted",
            _ => return Ok(()),
        };
        emit(name, 1.0, "Count");
        if redriven {
            emit(&format!("Redriven{name}"), 1.0, "Count");
        }
        emit(
            "ExecutionTime",
            (doc["stopDate"].as_f64().expect("stop") - start.as_f64().expect("start")) * 1000.0,
            "Milliseconds",
        );
    }
    crate::service_metrics::enqueue(
        db,
        &ctx,
        &json!({"Namespace":"AWS/States","MetricData":data}),
    )
}
