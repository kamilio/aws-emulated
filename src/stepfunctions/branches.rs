use super::*;

// Persist object entries as single-key items so resume and redrive use the same indices.
pub(super) fn map_items(value: Value, jsonata: bool) -> Result<(Vec<Value>, bool), Error> {
    match value {
        Value::Array(items) => Ok((items, false)),
        Value::Object(entries) => Ok((entries.into_iter()
            .map(|(key, value)| json!({(key): value})).collect(), true)),
        _ => Err(Error::new(
            if jsonata { "States.QueryEvaluationError" } else { "States.Runtime" },
            "Map items must be an array or object",
        )),
    }
}

pub(super) fn map_context(group: &Value, index: usize, source: Value) -> Value {
    let item = &group["items"][index];
    if group["objectItems"] == true {
        let (key, value) = item.as_object().expect("object entry").iter().next().expect("entry");
        json!({"Item":{"Index":index,"Key":key,"Value":value,"Source":source}})
    } else {
        json!({"Item":{"Index":index,"Value":item,"Source":source}})
    }
}

fn processor(state: &Value, index: usize) -> &Value {
    if state["Type"] == "Parallel" {
        &state["Branches"][index]
    } else {
        state.get("ItemProcessor").unwrap_or(&state["Iterator"])
    }
}
fn iteration(
    db: &Connection,
    execution: &str,
    name: &Value,
    index: usize,
    phase: &str,
) -> Result<(), Error> {
    executions::history(
        db,
        execution,
        &format!("MapIteration{phase}"),
        json!({"name":name,"index":index}),
    )
}
pub(super) fn cancel(db: &Connection, execution: &str, runtime: &Value) -> Result<(), Error> {
    if let Some(id)=runtime["mapRun"].as_str(){map_runs::cancel(db,id)?;}
    if let Some(task) = runtime["task"].as_str() {
        tasks::cancel(db, task)?;
    }
    if let Some(group) = runtime.get("group") {
        for child in group["active"].as_array().expect("active branches") {
            cancel(db, execution, &child["runtime"])?;
            if group["kind"] == "Map" {
                iteration(
                    db,
                    execution,
                    &runtime["state"],
                    child["index"].as_u64().expect("index") as usize,
                    "Aborted",
                )?;
            }
        }
        executions::history(
            db,
            execution,
            &format!("{}StateAborted", group["kind"].as_str().expect("kind")),
            Value::Null,
        )?;
    }
    Ok(())
}
fn ready(db: &Connection, child: &Value, clock: f64) -> Result<bool, Error> {
    let available = child["available"].as_f64().expect("available");
    let runtime = &child["runtime"];
    if available <= clock {
        return Ok(true);
    }
    if let Some(task) = runtime["task"].as_str()
        && tasks::ready(db, task, clock, available)?
    {
        return Ok(true);
    }
    if let Some(group) = runtime.get("group") {
        for child in group["active"].as_array().expect("active branches") {
            if ready(db, child, clock)? {
                return Ok(true);
            }
        }
    }
    Ok(false)
}
#[allow(clippy::too_many_arguments)]
pub(super) fn run(
    db: &Connection,
    ctx: &Context,
    doc: &Value,
    snapshot: &Value,
    runtime: &mut Value,
    state: &Value,
    input: &Value,
    context: &Value,
    clock: f64,
    budget: &mut executions::Budget,
) -> Result<Option<Value>, Error> {
    if map_runs::distributed(state) {
        return match map_runs::run(db,ctx,doc,snapshot,runtime,state,input,context,clock,budget) {
            Err(error) if !error.status.is_server_error() && error.code!="ServiceDisabled" => {
                map_runs::fail(db,ctx,runtime,&error)?;
                executions::history(db,required(doc,"executionArn")?,"MapStateFailed",Value::Null)?;
                let available=executions::task_failure(db,doc,runtime,state,&error,clock,context,budget)?;
                runtime["available"]=json!(available);Ok(None)
            }
            result=>result,
        };
    }
    let execution = required(doc, "executionArn")?;
    let map = state["Type"] == "Map";
    let jsonata = state["QueryLanguage"] == "JSONata";
    let variables = variables::visible(runtime);
    let kind = required(state, "Type")?;
    let starting = runtime.get("group").is_none();
    if starting {
        let (items, object_items) = if map {
            let selected = if jsonata {
                state.get("Items").cloned().unwrap_or_else(|| input.clone())
            } else {
                data::select(state["ItemsPath"].as_str().unwrap_or("$"), input, context, &variables)?
            };
            map_items(selected, jsonata)?
        } else {
            (Vec::new(), false)
        };
        let count = if map {
            items.len()
        } else {
            state["Branches"].as_array().expect("branches").len()
        };
        let limit = if map {
            let value = if let Some(path) = state["MaxConcurrencyPath"].as_str() {
                data::select(path, input, context, &variables)?
            } else {
                state.get("MaxConcurrency").cloned().unwrap_or(json!(0))
            };
            let limit = value.as_u64().filter(|v| *v <= 40).ok_or_else(|| {
                Error::new(
                    if jsonata { "States.QueryEvaluationError" } else { "States.Runtime" },
                    "Inline Map concurrency must be an integer between 0 and 40",
                )
            })? as usize;
            if limit == 0 { 40 } else { limit }
        } else {
            count
        };
        runtime["group"] = json!({"kind":kind,"objectItems":object_items,"items":items,"input":input,"next":0,"limit":limit,"results":vec![Value::Null;count],"active":[]});
    }
    if starting || runtime["group"].get("resuming").is_some() {
        let count = runtime["group"]["results"].as_array().unwrap().len();
        executions::history(
            db,
            execution,
            &format!("{kind}StateStarted"),
            if map {
                json!({"length":count})
            } else {
                Value::Null
            },
        )?;
    }
    let mut group = runtime["group"].clone();
    if group.as_object_mut().unwrap().remove("resuming").is_some() && map {
        for child in group["active"].as_array().expect("active branches") {
            iteration(db, execution, &runtime["state"], child["index"].as_u64().unwrap() as usize, "Started")?;
        }
    }
    let count = group["results"].as_array().expect("results").len();
    let mut cursor = group["next"].as_u64().expect("cursor") as usize;
    let limit = group["limit"].as_u64().expect("limit") as usize;
    while cursor < count && group["active"].as_array().expect("active").len() < limit {
        let child_input = if map {
            let item = &group["items"][cursor];
            if let Some(selector) = state
                .get("ItemSelector")
                .or_else(|| state.get("Parameters"))
            {
                let mut item_context = context.clone();
                item_context["Map"] = map_context(&group, cursor, json!("STATE_DATA"));
                if jsonata { jsonata::evaluate(selector, &json!({"input":group["input"],"context":item_context}), &variables)? }
                else { data::template(selector, &group["input"], &item_context, &variables)? }
            } else {
                item.clone()
            }
        } else {
            group["input"].clone()
        };
        executions::size(&child_input)?;
        let definition = processor(state, cursor);
        group["active"].as_array_mut().expect("active").push(json!({"index":cursor,"available":clock,"runtime":{"state":definition["StartAt"],"data":child_input,"entered":false,"attempts":{},"retryCount":0,"queryLanguage":runtime["queryLanguage"]}}));
        if !variables.is_null() {
            group["active"].as_array_mut().expect("active").last_mut().expect("new child")["runtime"]["outerVariables"] = variables.clone();
        }
        if map {
            iteration(db, execution, &runtime["state"], cursor, "Started")?;
        }
        cursor += 1;
    }
    group["next"] = json!(cursor);
    let mut failure = None;
    let mut active = std::mem::take(group["active"].as_array_mut().expect("active"));
    for child in &mut active {
        if budget.steps == 0 {
            break;
        }
        if !ready(db, child, clock)? {
            continue;
        }
        let index = child["index"].as_u64().expect("index") as usize;
        let result = executions::step(
            db,
            ctx,
            doc,
            snapshot,
            processor(state, index),
            &mut child["runtime"],
            clock,
            budget,
        );
        let available = match result {
            Ok(available) => available,
            Err(error) if error.code == "ServiceDisabled" => clock + 1.0,
            Err(error)
                if error.status.is_server_error()
                    || error.code == "States.HistoryLimitExceeded" =>
            {
                return Err(error);
            }
            Err(error) => {
                child["runtime"]["outcome"] =
                    json!({"error":{"code":error.code,"message":error.message}});
                clock
            }
        };
        child["available"] = json!(available);
        if let Some(outcome) = child["runtime"].get("outcome") {
            if let Some(error) = outcome.get("error") {
                if map {
                    iteration(db, execution, &runtime["state"], index, "Failed")?;
                }
                failure = Some(Error::new(
                    error["code"].as_str().expect("error code"),
                    error["message"].as_str().expect("error message"),
                ));
                break;
            }
            group["results"][index] = outcome["output"].clone();
            if map {
                iteration(db, execution, &runtime["state"], index, "Succeeded")?;
            }
            // A completed branch's variables are already out of scope while siblings run.
            budget.variable_bytes -= variables::bytes(&child["runtime"]);
            child["runtime"].as_object_mut().expect("runtime").remove("variables");
            child["runtime"].as_object_mut().expect("runtime").remove("outerVariables");
        }
    }
    if let Some(error) = failure {
        for child in &active {
            cancel(db, execution, &child["runtime"])?;
            budget.variable_bytes -= variables::bytes(&child["runtime"]);
            if child["runtime"].get("outcome").is_none() && map {
                iteration(
                    db,
                    execution,
                    &runtime["state"],
                    child["index"].as_u64().expect("index") as usize,
                    "Aborted",
                )?;
            }
        }
        runtime.as_object_mut().expect("runtime").remove("group");
        executions::history(db, execution, &format!("{kind}StateFailed"), Value::Null)?;
        let available = executions::task_failure(db, doc, runtime, state, &error, clock, context, budget)?;
        // Retry/Catch start fresh. Only an uncaught failure needs branch checkpoints.
        if runtime["outcome"].get("error").is_some() && error.code != "States.DataLimitExceeded" {
            active.retain(|child| child["runtime"]["outcome"].get("output").is_none());
            group["active"] = Value::Array(active);
            runtime["failedGroup"] = group;
        }
        runtime["available"] = json!(available);
        return Ok(None);
    }
    active.retain(|child| child["runtime"].get("outcome").is_none());
    if active.is_empty() && cursor == count {
        runtime.as_object_mut().expect("runtime").remove("group");
        let results = group["results"].take();
        executions::size(&results)?;
        executions::history(db, execution, &format!("{kind}StateSucceeded"), Value::Null)?;
        return Ok(Some(results));
    }
    let available = if cursor < count && active.len() < limit || budget.steps == 0 {
        clock
    } else {
        active
            .iter()
            .filter_map(|child| child["available"].as_f64())
            .fold(f64::INFINITY, f64::min)
    };
    group["active"] = json!(active);
    runtime["group"] = group;
    runtime["available"] = json!(available);
    Ok(None)
}
