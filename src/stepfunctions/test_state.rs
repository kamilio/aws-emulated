//! Execute one state with the normal evaluator, without dispatching services.
use super::*;

pub(super) struct Inspection {
    pub config: Value,
    pub mock: Value,
    pub context: Value,
    pub data: Value,
    pub error: Option<(String, String)>,
}
pub(super) fn record(test: &mut Option<&mut Inspection>, field: &str, value: &Value) {
    if let Some(test) = test {
        test.data[field] = json!(value.to_string());
    }
}
fn payload(input: &Value, field: &str, default: Value) -> Result<Value, Error> {
    let Some(value) = input.get(field) else {
        return Ok(default);
    };
    let raw = value
        .as_str()
        .filter(|v| v.len() <= 262144)
        .ok_or_else(|| {
            invalid(format!(
                "{field} must be a JSON string of at most 262144 bytes"
            ))
        })?;
    serde_json::from_str(raw).map_err(|_| invalid(format!("{field} must contain JSON")))
}

pub(super) fn handle(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let raw = required(input, "definition")?;
    if raw.len() > 1048576 {
        return Err(definition::bad("Definition exceeds 1048576 bytes"));
    }
    let source: Value =
        serde_json::from_str(raw).map_err(|_| definition::bad("Invalid definition JSON"))?;
    let (definition, state_name) = if let Some(name) = input.get("stateName") {
        let name = name
            .as_str()
            .filter(|v| !v.is_empty() && v.len() <= 80)
            .ok_or_else(|| invalid("Invalid stateName"))?;
        let graph = definition::validate(raw, false)?;
        if graph["States"].get(name).is_none() {
            return Err(invalid("stateName does not exist in definition"));
        }
        (graph, name.to_owned())
    } else {
        let mut states = json!({"TestState":source});
        let mut targets = Vec::new();
        for key in ["Next", "Default"] {
            if let Some(value) = source[key].as_str() {
                targets.push(value);
            }
        }
        for key in ["Choices", "Catch"] {
            for entry in source[key].as_array().into_iter().flatten() {
                if let Some(value) = entry["Next"].as_str() {
                    targets.push(value);
                }
            }
        }
        for target in targets {
            if target != "TestState" {
                states[target] = json!({"Type":"Succeed"});
            }
        }
        let graph = json!({"StartAt":"TestState","States":states});
        (
            definition::validate(&graph.to_string(), false)?,
            "TestState".into(),
        )
    };
    let mut state = definition["States"][&state_name].clone();
    if state.get("QueryLanguage").is_none() && definition["QueryLanguage"] == "JSONata" {
        state["QueryLanguage"] = json!("JSONata");
    }
    let kind = required(&state, "Type")?;
    let mock = input.get("mock").cloned().unwrap_or(Value::Null);
    if !mock.is_null() {
        if !matches!(kind, "Task" | "Map" | "Parallel") {
            return Err(invalid("Mocks require a Task, Map or Parallel state"));
        }
        if !mock.is_object() || mock.get("result").is_some() == mock.get("errorOutput").is_some() {
            return Err(invalid("Supply exactly one mock result or errorOutput"));
        }
        let mode = match mock.get("fieldValidationMode") {
            Some(v) => v
                .as_str()
                .ok_or_else(|| invalid("fieldValidationMode must be a string"))?,
            None => "STRICT",
        };
        if !matches!(mode, "STRICT" | "PRESENT" | "NONE") {
            return Err(invalid("Invalid fieldValidationMode"));
        }
        if mock.get("result").is_some() {
            let result = payload(&mock, "result", Value::Null)?;
            if kind == "Parallel"
                && result.as_array().map(Vec::len) != state["Branches"].as_array().map(Vec::len)
            {
                return Err(invalid("Parallel requires one mock result per branch"));
            }
            if kind == "Task" && mode != "NONE" {
                return Err(Error::unsupported(
                    "TestState API-model mock validation; set fieldValidationMode=NONE",
                ));
            }
        } else {
            required(&mock["errorOutput"], "error")?;
            if mock["errorOutput"]
                .get("cause")
                .is_some_and(|v| !v.is_string())
            {
                return Err(invalid("Mock cause must be a string"));
            }
        }
    } else if matches!(kind, "Task" | "Map" | "Parallel") {
        return Err(Error::unsupported(
            "TestState service execution requires a mock",
        ));
    }
    if input.get("context").is_some() && mock.is_null() {
        return Err(invalid("context requires a mock"));
    }
    let data = payload(input, "input", json!({}))?;
    let variables = payload(input, "variables", json!({}))?;
    if !variables.is_object()
        || variables
            .as_object()
            .unwrap()
            .keys()
            .any(|v| !super::variables::name(v) || v == "states")
    {
        return Err(invalid(
            "variables must be an object with valid workflow variable names",
        ));
    }
    let context = payload(input, "context", Value::Null)?;
    if input.get("context").is_some() && !context.is_object() {
        return Err(invalid("context must contain an object"));
    }
    let config = input
        .get("stateConfiguration")
        .cloned()
        .unwrap_or(json!({}));
    if !config.is_object() {
        return Err(invalid("stateConfiguration must be an object"));
    }
    for key in config.as_object().unwrap().keys() {
        if key == "mapItemReaderData" && state.get("ItemReader").is_some() {
            if config[key].as_str().is_none_or(|raw| raw.len() > 262144) {
                return Err(invalid("Invalid mapItemReaderData"));
            }
        } else if key == "mapIterationFailureCount" && map_runs::distributed(&state) {
            if !config[key].is_u64() {
                return Err(invalid("Invalid mapIterationFailureCount"));
            }
        } else if key == "errorCausedByState" && matches!(kind, "Map" | "Parallel") {
            let name = required(&config, key)?;
            if name.len() > 80
                || mock.get("errorOutput").is_none()
                || !state["Branches"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .chain(state.get("ItemProcessor"))
                    .chain(state.get("Iterator"))
                    .any(|graph| graph["States"].get(name).is_some())
            {
                return Err(invalid(
                    "errorCausedByState must name a child state for a mock error",
                ));
            }
        } else if key != "retrierRetryCount" {
            return Err(Error::unsupported(&format!(
                "TestState configuration {key}"
            )));
        }
    }
    if matches!(kind, "Map" | "Parallel")
        && mock.get("errorOutput").is_some()
        && config.get("errorCausedByState").is_none()
    {
        return Err(invalid("Mock child errors require errorCausedByState"));
    }
    let retries = match config.get("retrierRetryCount") {
        Some(v) => v
            .as_u64()
            .ok_or_else(|| invalid("retrierRetryCount must be nonnegative"))?,
        None => 0,
    };
    let level = match input.get("inspectionLevel") {
        Some(v) => v
            .as_str()
            .ok_or_else(|| invalid("inspectionLevel must be a string"))?,
        None => "INFO",
    };
    if !matches!(level, "INFO" | "DEBUG" | "TRACE") {
        return Err(invalid("Invalid inspectionLevel"));
    }
    let clock = now();
    let id = arn(
        ctx,
        "execution",
        &format!("test-state:{}", uuid::Uuid::new_v4()),
    );
    let doc = json!({"executionArn":id,"stateMachineArn":arn(ctx,"stateMachine","test-state"),"name":"test-state","input":data.to_string(),"startDate":clock});
    let snapshot = json!({"name":"test-state","roleArn":input["roleArn"],"type":"STANDARD"});
    let mut runtime = json!({"state":state_name,"data":data,"variables":variables,"attempts":{},"retryCount":retries});
    for (index, _) in state["Retry"].as_array().into_iter().flatten().enumerate() {
        runtime["attempts"][index.to_string()] = json!(retries);
    }
    let mut inspection = Inspection {
        config,
        mock,
        context,
        error: None,
        data: json!({"input":data.to_string()}),
    };
    let mut budget = executions::Budget {
        steps: 1,
        variable_bytes: super::variables::bytes(&runtime),
    };
    // The evaluator writes ordinary history. Roll it back atomically, including
    // on failure; no execution, task, metric or log delivery escapes this call.
    db.execute_batch("SAVEPOINT test_state")?;
    let result = (|| {
        db.execute("INSERT INTO stepfunctions_executions(arn,account,region,machine,name,document,snapshot,runtime,status,available,created) VALUES(?1,?2,?3,'test-state',?1,?4,?5,?6,'RUNNING',?7,?7)",params![id,ctx.account,ctx.region,doc.to_string(),snapshot.to_string(),runtime.to_string(),clock])?;
        let until = executions::step_inspected(
            db,
            ctx,
            &doc,
            &snapshot,
            &definition,
            &mut runtime,
            clock,
            &mut budget,
            Some(&mut inspection),
        );
        let mut response = json!({"status":"SUCCEEDED"});
        if let Err(error) = until.as_ref() {
            if matches!(
                error.code.as_str(),
                "ValidationException" | "NotImplemented"
            ) {
                return Err(until.unwrap_err());
            }
            runtime["outcome"] = json!({"error":{"code":error.code,"message":error.message}});
        }
        if let Some(error) = runtime["outcome"].get("error") {
            response = json!({"status":"FAILED","error":error["code"],"cause":error["message"]});
        } else if runtime["retryCount"].as_u64().unwrap_or(0) > retries {
            response = json!({"status":"RETRIABLE","error":inspection.error.as_ref().map(|e|e.0.as_str()).unwrap_or("States.TaskFailed"),"cause":inspection.error.as_ref().map(|e|e.1.as_str()).unwrap_or("")});
            if let Some(index) = state["Retry"]
                .as_array()
                .into_iter()
                .flatten()
                .enumerate()
                .find_map(|(index, _)| {
                    (runtime["attempts"][index.to_string()].as_u64().unwrap_or(0) > retries)
                        .then_some(index)
                })
            {
                inspection.data["errorDetails"] = json!({"retryIndex":index,"retryBackoffIntervalSeconds":(until.unwrap_or(clock)-clock).round() as u64});
            }
        } else {
            let output = runtime["outcome"].get("output").unwrap_or(&runtime["data"]);
            response["output"] = json!(output.to_string());
            if runtime.get("outcome").is_none() {
                response["nextState"] = runtime["state"].clone();
            }
            if let Some((error, _)) = &inspection.error {
                response["status"] = json!("CAUGHT_ERROR");
                if let Some(index) = state["Catch"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .position(|c| executions::catches(&c["ErrorEquals"], error))
                {
                    inspection.data["errorDetails"] = json!({"catchIndex":index});
                }
            }
        }
        if level != "INFO" {
            inspection.data["variables"] = json!(super::variables::visible(&runtime).to_string());
            response["inspectionData"] = inspection.data;
        }
        Ok::<_, Error>(response)
    })();
    db.execute_batch("ROLLBACK TO test_state; RELEASE test_state")?;
    result
}
