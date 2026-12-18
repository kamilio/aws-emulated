//! Durable Distributed Map runs backed by Standard and Express child executions.
use super::*;

pub(super) fn distributed(state: &Value) -> bool {
    state["ItemProcessor"]["ProcessorConfig"]["Mode"] == "DISTRIBUTED"
}
fn load(db: &Connection, ctx: &Context, id: &str) -> Result<(Value, Value), Error> {
    resource(ctx, id, "mapRun")?;
    let row:Option<(String,String)>=db.query_row("SELECT document,runtime FROM stepfunctions_map_runs WHERE account=?1 AND region=?2 AND arn=?3",params![ctx.account,ctx.region,id],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let (doc, runtime) =
        row.ok_or_else(|| Error::new("ResourceNotFound", "Map Run does not exist"))?;
    Ok((serde_json::from_str(&doc)?, serde_json::from_str(&runtime)?))
}
fn save(db: &Connection, doc: &Value, runtime: &Value) -> Result<(), Error> {
    db.execute(
        "UPDATE stepfunctions_map_runs SET document=?2,runtime=?3 WHERE arn=?1",
        params![
            required(doc, "mapRunArn")?,
            doc.to_string(),
            runtime.to_string()
        ],
    )?;
    Ok(())
}
fn counts(db: &Connection, id: &str, total: usize) -> Result<(Value, Value), Error> {
    let empty = json!({"pending":0,"running":0,"succeeded":0,"failed":0,"timedOut":0,"aborted":0,"total":0,"resultsWritten":0,"failuresNotRedrivable":0,"pendingRedrive":0});
    let mut items = empty.clone();
    let mut executions = empty;
    items["pending"] = json!(total);
    items["total"] = json!(total);
    let mut stmt=db.prepare("SELECT e.status,count(*),sum(COALESCE(json_extract(e.document,'$.itemCount'),1)) FROM stepfunctions_map_children c JOIN stepfunctions_executions e ON e.arn=c.execution WHERE c.map_run=?1 GROUP BY e.status")?;
    for row in stmt.query_map([id], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, i64>(1)? as u64,
            r.get::<_, i64>(2)? as u64,
        ))
    })? {
        let (status, n, weight) = row?;
        let key = match status.as_str() {
            "RUNNING" => "running",
            "SUCCEEDED" => "succeeded",
            "FAILED" => "failed",
            "TIMED_OUT" => "timedOut",
            "ABORTED" => "aborted",
            "PENDING_REDRIVE" => "pendingRedrive",
            _ => continue,
        };
        items[key] = json!(weight);
        items["pending"] = json!(items["pending"].as_u64().unwrap().saturating_sub(weight));
        executions[key] = json!(n);
        executions["total"] = json!(executions["total"].as_u64().unwrap() + n);
    }
    Ok((items, executions))
}
fn refresh(db: &Connection, doc: &mut Value, runtime: &Value) -> Result<(), Error> {
    let (items, executions) = counts(
        db,
        required(doc, "mapRunArn")?,
        runtime["items"].as_array().unwrap().len(),
    )?;
    doc["itemCounts"] = items;
    doc["executionCounts"] = executions;
    if let Some(writer) = runtime.get("resultWriter") {
        doc["itemCounts"]["resultsWritten"] = json!(writer["itemsWritten"].as_u64().unwrap_or(0));
        doc["executionCounts"]["resultsWritten"] =
            json!(writer["executionsWritten"].as_u64().unwrap_or(0));
    }
    Ok(())
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let mut normalized = input.clone();
    if normalized["maxResults"] == 0 {
        normalized
            .as_object_mut()
            .expect("request object")
            .remove("maxResults");
    }
    let input = &normalized;
    if action == "ListMapRuns" {
        let parent = required(input, "executionArn")?;
        executions::handle(
            db,
            ctx,
            "DescribeExecution",
            &json!({"executionArn":parent}),
        )?;
        return list(db, ctx, action, input, parent);
    }
    let id = required(input, "mapRunArn")?;
    let (mut doc, mut runtime) = load(db, ctx, id)?;
    if action == "ListExecutions" {
        if input.get("stateMachineArn").is_some() {
            return Err(invalid("Specify mapRunArn or stateMachineArn, not both"));
        }
        return list(db, ctx, action, input, id);
    }
    if action == "UpdateMapRun" {
        if doc["status"] != "RUNNING" || queued(db, id)? {
            return Err(invalid("Only an active Map Run can be updated"));
        }
        let mut changed = false;
        for (key, max, integer) in [
            ("maxConcurrency", 10000.0, true),
            ("toleratedFailureCount", u64::MAX as f64, true),
            ("toleratedFailurePercentage", 100.0, false),
        ] {
            if let Some(value) = input.get(key) {
                if value.as_f64().is_none_or(|v| v < 0.0 || v > max)
                    || integer && value.as_u64().is_none()
                {
                    return Err(invalid(format!("Invalid {key}")));
                }
                doc[key] = value.clone();
                runtime[format!("has_{key}")] = json!(true);
                changed = true;
            }
        }
        if !changed {
            return Err(invalid("At least one Map Run setting is required"));
        }
        save(db, &doc, &runtime)?;
        db.execute("UPDATE stepfunctions_executions SET available=MIN(available,?2) WHERE arn=?1 AND status='RUNNING'",params![required(&doc,"executionArn")?,now()])?;
        return Ok(json!({}));
    }
    refresh(db, &mut doc, &runtime)?;
    doc.as_object_mut().unwrap().remove("stateMachineArn");
    Ok(doc)
}
fn setting(
    state: &Value,
    key: &str,
    input: &Value,
    context: &Value,
    variables: &Value,
    default: Value,
) -> Result<Value, Error> {
    if let Some(path) = state[format!("{key}Path")].as_str() {
        data::select(path, input, context, variables)
    } else {
        Ok(state.get(key).cloned().unwrap_or(default))
    }
}
fn finish(
    db: &Connection,
    doc: &mut Value,
    runtime: &Value,
    status: &str,
    error: Option<&Error>,
) -> Result<(), Error> {
    doc["status"] = json!(status);
    doc["stopDate"] = json!(now());
    refresh(db, doc, runtime)?;
    save(db, doc, runtime)?;
    executions::history(
        db,
        required(doc, "executionArn")?,
        match status {
            "SUCCEEDED" => "MapRunSucceeded",
            "FAILED" => "MapRunFailed",
            _ => "MapRunAborted",
        },
        if status == "FAILED" {
            json!({"error":error.map(|e|e.code.as_str()).unwrap_or("States.ExceedToleratedFailureThreshold"),"cause":error.map(|e|e.message.as_str()).unwrap_or("Distributed Map failure threshold exceeded")})
        } else {
            Value::Null
        },
    )?;
    Ok(())
}
pub(super) fn cancel(db: &Connection, id: &str) -> Result<(), Error> {
    let row: Option<(String, String)> = db
        .query_row(
            "SELECT document,runtime FROM stepfunctions_map_runs WHERE arn=?1",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((doc, runtime)) = row else {
        return Ok(());
    };
    let mut doc: Value = serde_json::from_str(&doc)?;
    let runtime: Value = serde_json::from_str(&runtime)?;
    if doc["status"] != "RUNNING" || queued(db, id)? {
        return Ok(());
    }
    let parent = required(&doc, "executionArn")?;
    abort_children(db, id, parent)?;
    if !has_running_children(db, id)? && !needs_export(&runtime) {
        return finish(db, &mut doc, &runtime, "ABORTED", None);
    }
    // Close the parent's history before ExecutionAborted/ExecutionTimedOut. The
    // run itself remains open until the last Express child and export finish.
    db.execute("INSERT INTO stepfunctions_map_exports(map_run,created,available) VALUES(?1,?2,?2)", params![id,now()])?;
    executions::history(db, parent, "MapRunAborted", Value::Null)
}

fn needs_export(runtime: &Value) -> bool {
    runtime["resultWriter"]["Bucket"].is_string() && runtime["resultWriter"]["complete"] != true
}

fn queued(db: &Connection, id: &str) -> Result<bool, Error> {
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM stepfunctions_map_exports WHERE map_run=?1)", [id], |r| r.get(0))?)
}

// Terminal parents no longer enter the execution scheduler. Checkpoint the
// remaining work and queue update in the same transaction, even without S3.
pub(super) fn drain_cancelled(db: &Connection, clock: f64) -> Result<(), Error> {
    let due = db.prepare_cached(
        "SELECT map_run,attempts FROM stepfunctions_map_exports WHERE available<=?1 ORDER BY available,created LIMIT 2"
    )?.query_map([clock], |r| Ok((r.get::<_, String>(0)?, r.get::<_, u32>(1)?)))?
        .collect::<Result<Vec<_>, _>>()?;
    for (id, attempts) in due {
        if has_running_children(db, &id)? {
            db.execute("UPDATE stepfunctions_map_exports SET available=?2 WHERE map_run=?1",params![id,clock+0.1])?;
            continue;
        }
        let (account, region, document, runtime): (String, String, String, String) = db.query_row(
            "SELECT account,region,document,runtime FROM stepfunctions_map_runs WHERE arn=?1",
            [&id], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)),
        )?;
        let mut doc: Value = serde_json::from_str(&document)?;
        let mut runtime: Value = serde_json::from_str(&runtime)?;
        if needs_export(&runtime) {
            // A database can be reopened with a reduced feature set. Preserve the
            // export until S3 is available instead of consuming the retry budget.
            if !cfg!(feature = "s3") {
                db.execute("UPDATE stepfunctions_map_exports SET available=?2 WHERE map_run=?1", params![id,clock+1.0])?;
                continue;
            }
            let ctx = Context { account, region, endpoint: String::new(), identity: None, access_key: String::new() };
            match result_writer::write(db, &ctx, &mut doc, &mut runtime) {
                Ok(result) => {
                    runtime["resultWriter"].as_object_mut().expect("writer").remove("exportError");
                    if result.is_none() {
                        db.execute("UPDATE stepfunctions_map_exports SET attempts=0,available=?2 WHERE map_run=?1",params![id,clock+0.05])?;
                        save(db, &doc, &runtime)?;
                        continue;
                    }
                }
                Err(error) => {
                    runtime["resultWriter"]["exportError"] = json!({"error":error.code,"cause":error.message});
                    if attempts < 4 {
                        tracing::warn!(map_run=%id,%error,"Cancelled Map result export will retry");
                        db.execute("UPDATE stepfunctions_map_exports SET attempts=?2,available=?3 WHERE map_run=?1",params![id,attempts+1,clock+f64::from(1u32<<attempts)])?;
                        save(db, &doc, &runtime)?;
                        continue;
                    }
                    tracing::error!(map_run=%id,%error,"Cancelled Map result export exhausted retries");
                }
            }
        }
        doc["status"] = json!("ABORTED");
        doc["stopDate"] = json!(now());
        refresh(db, &mut doc, &runtime)?;
        save(db, &doc, &runtime)?;
        db.execute("DELETE FROM stepfunctions_map_exports WHERE map_run=?1", [&id])?;
    }
    Ok(())
}

fn abort_children(db: &Connection, id: &str, parent: &str) -> Result<(), Error> {
    loop {
        let children = {
            let mut stmt=db.prepare("SELECT c.execution FROM stepfunctions_map_children c JOIN stepfunctions_executions e ON e.arn=c.execution WHERE c.map_run=?1 AND e.status IN ('RUNNING','PENDING_REDRIVE') AND json_extract(e.snapshot,'$.type')='STANDARD' LIMIT 100")?;
            stmt.query_map([id], |r| r.get::<_, String>(0))?
                .collect::<Result<Vec<_>, _>>()?
        };
        if children.is_empty() {
            break;
        }
        for child in children {
            executions::stop_child(db, &child, parent)?;
        }
    }
    Ok(())
}
fn exceeded(doc: &Value, internal: &Value, failed: u64, total: u64) -> bool {
    let has_count = internal["has_toleratedFailureCount"] == true;
    let has_percent = internal["has_toleratedFailurePercentage"] == true;
    failed > 0
        && ((!has_count && !has_percent)
            || has_count && failed > doc["toleratedFailureCount"].as_u64().unwrap()
            || has_percent
                && failed as f64 * 100.0 / total as f64
                    > doc["toleratedFailurePercentage"].as_f64().unwrap())
}

fn prepare(
    state: &Value,
    input: &Value,
    context: &Value,
    variables: &Value,
    items: &[Value],
    object_items: bool,
    source: Value,
) -> Result<(Value, Value), Error> {
    let doc = json!({"maxConcurrency":setting(state,"MaxConcurrency",input,context,variables,json!(0))?,"toleratedFailureCount":setting(state,"ToleratedFailureCount",input,context,variables,json!(0))?,"toleratedFailurePercentage":setting(state,"ToleratedFailurePercentage",input,context,variables,json!(0))?});
    for (key, max, integer) in [
        ("maxConcurrency", 10000.0, true),
        ("toleratedFailureCount", u64::MAX as f64, true),
        ("toleratedFailurePercentage", 100.0, false),
    ] {
        if doc[key].as_f64().is_none_or(|v| v < 0.0 || v > max)
            || integer && doc[key].as_u64().is_none()
        {
            return Err(Error::new("States.Runtime", format!("Invalid {key}")));
        }
    }
    let mut internal = json!({"source":source,"objectItems":object_items,"items":items,"next":0,"input":input,"has_toleratedFailureCount":state.get("ToleratedFailureCount").or_else(||state.get("ToleratedFailureCountPath")).is_some(),"has_toleratedFailurePercentage":state.get("ToleratedFailurePercentage").or_else(||state.get("ToleratedFailurePercentagePath")).is_some()});
    if let Some(batcher) = state.get("ItemBatcher") {
        let max_items = setting(
            batcher,
            "MaxItemsPerBatch",
            input,
            context,
            variables,
            json!(u64::MAX),
        )?;
        let max_bytes = setting(
            batcher,
            "MaxInputBytesPerBatch",
            input,
            context,
            variables,
            json!(262144),
        )?;
        if max_items.as_u64().is_none_or(|v| v == 0)
            || max_bytes.as_u64().is_none_or(|v| v == 0 || v > 262144)
        {
            return Err(Error::new(
                "States.Runtime",
                "Invalid resolved ItemBatcher limit",
            ));
        }
        internal["batcher"] = json!({"maxItems":max_items,"maxBytes":max_bytes});
        if let Some(batch_input) = batcher.get("BatchInput") {
            internal["batcher"]["BatchInput"] =
                data::template(batch_input, input, context, variables)?;
        }
    }

    Ok((doc, internal))
}

pub(super) fn inspect(
    test: &mut test_state::Inspection,
    state: &Value,
    input: &Value,
    context: &Value,
    variables: &Value,
) -> Result<bool, Error> {
    let jsonata = state["QueryLanguage"] == "JSONata";
    let (selected, source) = if let Some(reader) = state.get("ItemReader") {
        let raw = test.config["mapItemReaderData"]
            .as_str()
            .ok_or_else(|| invalid("ItemReader requires mapItemReaderData"))?;
        let params = data::template(&reader["Parameters"], input, context, variables)?;
        let items = item_reader::inspect(reader, raw, input, context, variables)?;
        let selected = Value::Array(items);
        if reader["ReaderConfig"].get("ItemsPointer").is_some() {
            test.data["afterItemsPointer"] = json!(selected.to_string());
        }
        (
            selected,
            json!(format!(
                "S3://{}/{}",
                required(&params, "Bucket")?,
                required(&params, "Key")?
            )),
        )
    } else if jsonata {
        (
            state.get("Items").cloned().unwrap_or_else(|| input.clone()),
            json!("STATE_DATA"),
        )
    } else {
        let selected = data::select(
            state["ItemsPath"].as_str().unwrap_or("$"),
            input,
            context,
            variables,
        )?;
        test.data["afterItemsPath"] = json!(selected.to_string());
        (selected, json!("STATE_DATA"))
    };
    let (items, object_items) = branches::map_items(selected, jsonata)?;
    let total = items.len();
    let failed = test.config["mapIterationFailureCount"]
        .as_u64()
        .unwrap_or(0);
    if failed > total as u64 {
        return Err(invalid("mapIterationFailureCount exceeds input item count"));
    }
    let (limits, mut internal) = prepare(
        state,
        input,
        context,
        variables,
        &items,
        object_items,
        source,
    )?;
    if !distributed(state) && limits["maxConcurrency"].as_u64().unwrap() > 40 {
        return Err(Error::new(
            if jsonata {
                "States.QueryEvaluationError"
            } else {
                "States.Runtime"
            },
            "Inline Map concurrency exceeds 40",
        ));
    }
    test.data["maxConcurrency"] = limits["maxConcurrency"].clone();
    if distributed(state) {
        for key in ["toleratedFailureCount", "toleratedFailurePercentage"] {
            test.data[key] = limits[key].clone();
        }
    }
    let mut ctx = context.clone();
    let mut selected = Vec::new();
    let mut batches = Vec::new();
    let mut bytes = 2;
    while selected.len() < total {
        let (value, _) = batch_input(&mut internal, selected.len(), state, &mut ctx, variables)?;
        bytes += value.to_string().len() + usize::from(!selected.is_empty());
        if bytes > 262144 {
            return Err(Error::new(
                "States.DataLimitExceeded",
                "Map inspection exceeds 256 KiB",
            ));
        }
        if internal.get("batcher").is_some() {
            selected.extend_from_slice(value["Items"].as_array().unwrap());
            batches.push(value);
        } else {
            selected.push(value);
        }
    }
    test.data["afterItemSelector"] = json!(Value::Array(selected).to_string());
    if internal.get("batcher").is_some() {
        test.data["afterItemBatcher"] = json!(Value::Array(batches).to_string());
    }
    Ok(exceeded(&limits, &internal, failed, total as u64))
}

#[allow(clippy::too_many_arguments)]
pub(super) fn run(
    db: &Connection,
    ctx: &Context,
    parent: &Value,
    snapshot: &Value,
    runtime: &mut Value,
    state: &Value,
    input: &Value,
    context: &Value,
    clock: f64,
    budget: &mut executions::Budget,
) -> Result<Option<Value>, Error> {
    if let Some(id) = runtime["deferredMapRedrive"].as_str() {
        if draining(db, id)? {
            runtime["available"] = json!(clock + 0.1);
            return Ok(None);
        }
        runtime.as_object_mut().unwrap().remove("deferredMapRedrive");
        redrive(db, parent, runtime)?;
    }
    if runtime.get("mapRun").is_none() {
        let variables = variables::visible(runtime);
        let (items, source) = if let Some(reader) = state.get("ItemReader") {
            item_reader::read(db, ctx, reader, input, context, &variables)?
        } else {
            (
                data::select(
                    state["ItemsPath"].as_str().unwrap_or("$"),
                    input,
                    context,
                    &variables,
                )?,
                json!("STATE_DATA"),
            )
        };
        let (items, object_items) = branches::map_items(items, false)?;
        let id = uuid::Uuid::new_v4().to_string();
        let label = state["Label"].as_str().unwrap_or(&id);
        let machine = format!("{}/{}", required(snapshot, "stateMachineArn")?, label);
        let run_arn = arn(
            ctx,
            "mapRun",
            &format!("{}/{label}:{id}", required(snapshot, "name")?),
        );
        let (mut doc, mut internal) = prepare(
            state,
            input,
            context,
            &variables,
            &items,
            object_items,
            source,
        )?;
        doc.as_object_mut().unwrap().extend(json!({"mapRunArn":run_arn,"executionArn":parent["executionArn"],"stateMachineArn":machine,"status":"RUNNING","startDate":clock,"redriveCount":0}).as_object().unwrap().clone());
        internal["state"] = runtime["state"].clone();
        if let Some(writer) = state.get("ResultWriter") {
            internal["resultWriter"] =
                result_writer::configure(writer, input, context, &variables)?;
        }
        refresh(db, &mut doc, &internal)?;
        db.execute("INSERT INTO stepfunctions_map_runs(arn,account,region,parent,document,runtime,created) VALUES(?1,?2,?3,?4,?5,?6,?7)",params![run_arn,ctx.account,ctx.region,required(parent,"executionArn")?,doc.to_string(),internal.to_string(),clock])?;
        executions::history(
            db,
            required(parent, "executionArn")?,
            "MapStateStarted",
            json!({"length":items.len()}),
        )?;
        executions::history(
            db,
            required(parent, "executionArn")?,
            "MapRunStarted",
            json!({"mapRunArn":run_arn}),
        )?;
        runtime["mapRun"] = json!(run_arn);
    }
    let id = required(runtime, "mapRun")?.to_owned();
    let (mut doc, mut internal) = load(db, ctx, &id)?;
    refresh(db, &mut doc, &internal)?;
    let count = &doc["itemCounts"];
    let failed = count["failed"].as_u64().unwrap()
        + count["timedOut"].as_u64().unwrap()
        + count["aborted"].as_u64().unwrap();
    let total = count["total"].as_u64().unwrap();
    let active = doc["executionCounts"]["running"].as_u64().unwrap() as usize;
    let pending_redrive = count["pendingRedrive"].as_u64().unwrap();
    if internal.get("failure").is_none() && exceeded(&doc, &internal, failed, total) {
        abort_children(db, &id, required(parent, "executionArn")?)?;
        internal["failure"] = json!({"error":"States.ExceedToleratedFailureThreshold","cause":"Distributed Map failure threshold exceeded"});
    }
    let express = state["ItemProcessor"]["ProcessorConfig"]["ExecutionType"] == "EXPRESS";
    if express && active > 0 && internal.get("failure").is_some() {
        // No new admissions after threshold failure. Express work cannot be stopped.
        save(db, &doc, &internal)?;
        runtime["available"] = json!(clock + 0.05);
        return Ok(None);
    }
    let mut next = internal["next"].as_u64().unwrap() as usize;
    if internal.get("failure").is_some()
        || next == total as usize && active == 0 && pending_redrive == 0
    {
        let output = if internal.get("resultWriter").is_some() {
            match result_writer::write(db, ctx, &mut doc, &mut internal)? {
                Some(output) => output,
                None => {
                    refresh(db, &mut doc, &internal)?;
                    save(db, &doc, &internal)?;
                    runtime["available"] = json!(clock + 0.05);
                    return Ok(None);
                }
            }
        } else if internal.get("failure").is_some() {
            Value::Null
        } else {
            let mut outputs = Vec::new();
            let mut bytes = 2usize;
            let mut stmt=db.prepare("SELECT json_extract(e.document,'$.output') FROM stepfunctions_map_children c JOIN stepfunctions_executions e ON e.arn=c.execution WHERE c.map_run=?1 AND e.status='SUCCEEDED' ORDER BY c.item")?;
            for row in stmt.query_map([&id], |r| r.get::<_, String>(0))? {
                let raw = row?;
                bytes += raw.len() + usize::from(!outputs.is_empty());
                if bytes > 262144 {
                    return Err(Error::new(
                        "States.DataLimitExceeded",
                        "Distributed Map output exceeds 256 KiB",
                    ));
                }
                outputs.push(serde_json::from_str::<Value>(&raw)?);
            }
            Value::Array(outputs)
        };
        if let Some(failure) = internal.get("failure") {
            let error = Error::new(required(failure, "error")?, required(failure, "cause")?);
            finish(db, &mut doc, &internal, "FAILED", Some(&error))?;
            runtime.as_object_mut().unwrap().remove("mapRun");
            return Err(error);
        }
        finish(db, &mut doc, &internal, "SUCCEEDED", None)?;
        executions::history(
            db,
            required(parent, "executionArn")?,
            "MapStateSucceeded",
            Value::Null,
        )?;
        runtime.as_object_mut().unwrap().remove("mapRun");
        return Ok(Some(output));
    }
    let max = doc["maxConcurrency"].as_u64().unwrap() as usize;
    let limit = if max == 0 { 10000 } else { max };
    let mut slots = limit
        .saturating_sub(active)
        .min(100)
        .min(budget.steps as usize);
    let pending = {
        let mut stmt=db.prepare("SELECT c.execution FROM stepfunctions_map_children c JOIN stepfunctions_executions e ON e.arn=c.execution WHERE c.map_run=?1 AND e.status='PENDING_REDRIVE' ORDER BY c.item LIMIT ?2")?;
        stmt.query_map(params![id, slots as i64], |r| r.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?
    };
    for child in pending {
        redrive::child(db, &child)?;
        slots -= 1;
        budget.steps = budget.steps.saturating_sub(1);
    }
    let mut item_context = if slots > 0
        && state
            .get("ItemSelector")
            .or_else(|| state.get("Parameters"))
            .is_some()
    {
        context.clone()
    } else {
        Value::Null
    };
    let batch_variables = if slots > 0 {
        variables::visible(runtime)
    } else {
        Value::Null
    };
    for _ in 0..slots {
        if next == total as usize {
            break;
        }
        let (item, item_count) = batch_input(
            &mut internal,
            next,
            state,
            &mut item_context,
            &batch_variables,
        )?;
        executions::size(&item)?;
        let mut child_snapshot = snapshot.clone();
        if express {
            child_snapshot["type"] = json!("EXPRESS");
        }
        let mut definition = state["ItemProcessor"].clone();
        definition
            .as_object_mut()
            .unwrap()
            .remove("ProcessorConfig");
        child_snapshot["definition"] = json!(definition.to_string());
        child_snapshot["stateMachineArn"] = doc["stateMachineArn"].clone();
        let child_name = format!("{}-{next}", id.rsplit(':').next().unwrap());
        let machine = required(&doc, "stateMachineArn")?.split_once(":stateMachine:").unwrap().1;
        let child = if express {
            arn(ctx, "express", &format!("{machine}:{child_name}:{}", uuid::Uuid::new_v4()))
        } else {
            arn(ctx, "execution", &format!("{machine}:{child_name}"))
        };
        let child_doc = json!({"executionArn":child,"stateMachineArn":doc["stateMachineArn"],"mapRunArn":id,"itemCount":item_count,"name":child_name,"status":"RUNNING","startDate":clock,"input":item.to_string(),"inputDetails":{"included":true},"redriveCount":0,"redriveStatus":"NOT_REDRIVABLE","redriveStatusReason":"Execution is RUNNING"});
        let child_runtime = json!({"state":definition["StartAt"],"data":item,"entered":false,"attempts":{},"retryCount":0});
        db.execute("INSERT INTO stepfunctions_executions(arn,account,region,machine,name,document,snapshot,runtime,status,available,created,event_remote) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,'RUNNING',?9,?9,?10)",params![child,ctx.account,ctx.region,required(&doc,"stateMachineArn")?,child_name,child_doc.to_string(),child_snapshot.to_string(),child_runtime.to_string(),clock,cfg!(feature="eventbridge").then_some(false)])?;
        db.execute(
            "INSERT INTO stepfunctions_map_children(map_run,item,execution) VALUES(?1,?2,?3)",
            params![id, next as i64, child],
        )?;
        logging::start(db, ctx, &child, &child_snapshot)?;
        executions::history(
            db,
            &child,
            "ExecutionStarted",
            json!({"input":item.to_string(),"inputDetails":{"truncated":false},"roleArn":snapshot["roleArn"]}),
        )?;
        metrics::emit(db, &child_doc)?;
        events::emit(db, &child_doc)?;
        next += item_count;
        budget.steps = budget.steps.saturating_sub(1);
    }
    internal["next"] = json!(next);
    refresh(db, &mut doc, &internal)?;
    save(db, &doc, &internal)?;
    runtime["available"] = json!(clock + 0.05);
    Ok(None)
}

pub(super) fn fail(
    db: &Connection,
    ctx: &Context,
    runtime: &mut Value,
    error: &Error,
) -> Result<(), Error> {
    if let Some(id) = runtime["mapRun"].as_str() {
        let (mut doc, internal) = load(db, ctx, id)?;
        if doc["status"] == "RUNNING" {
            abort_children(db, id, required(&doc, "executionArn")?)?;
            finish(db, &mut doc, &internal, "FAILED", Some(error))?;
        }
    }
    runtime.as_object_mut().unwrap().remove("mapRun");
    Ok(())
}
fn list(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    owner: &str,
) -> Result<Value, Error> {
    let limit = input.get("maxResults").map_or(Ok(100), |v| {
        v.as_u64()
            .filter(|v| *v <= 1000 && *v > 0)
            .ok_or_else(|| invalid("maxResults must be between 0 and 1000"))
    })?;
    let mut scope = input.clone();
    for key in ["maxResults", "nextToken"] {
        scope.as_object_mut().unwrap().remove(key);
    }
    let scope = format!(
        "{:x}",
        Sha256::digest(format!("{}:{}:{action}:{scope}", ctx.account, ctx.region))
    );
    let bad = || Error::new("InvalidToken", "Invalid or expired pagination token");
    let offset = if let Some(token) = input.get("nextToken") {
        let raw = URL_SAFE_NO_PAD
            .decode(token.as_str().filter(|s| s.len() <= 8192).ok_or_else(bad)?)
            .map_err(|_| bad())?;
        let value: Value = serde_json::from_slice(&raw).map_err(|_| bad())?;
        if value["scope"] != scope || value["expires"].as_f64().unwrap_or(0.0) <= now() {
            return Err(bad());
        }
        value["offset"]
            .as_i64()
            .filter(|v| *v >= 0)
            .ok_or_else(bad)?
    } else {
        0
    };
    let (sql, field) = if action == "ListMapRuns" {
        (
            "SELECT json_object('mapRunArn',arn,'executionArn',parent,'stateMachineArn',json_extract(document,'$.stateMachineArn'),'startDate',created,'stopDate',json_extract(document,'$.stopDate')) FROM stepfunctions_map_runs WHERE parent=?1 ORDER BY created DESC,arn LIMIT ?4 OFFSET ?5",
            "mapRuns",
        )
    } else {
        (
            "SELECT json_object('executionArn',e.arn,'stateMachineArn',e.machine,'name',e.name,'status',e.status,'startDate',e.created,'stopDate',json_extract(e.document,'$.stopDate'),'mapRunArn',c.map_run,'redriveCount',json_extract(e.document,'$.redriveCount'),
                    'redriveDate',json_extract(e.document,'$.redriveDate'),'itemCount',COALESCE(json_extract(e.document,'$.itemCount'),1)) FROM stepfunctions_map_children c JOIN stepfunctions_executions e ON e.arn=c.execution WHERE c.map_run=?1 AND (?2 IS NULL OR e.status=?2)
               AND (?3 IS NULL OR (COALESCE(json_extract(e.document,'$.redriveCount'),0)>0)=?3)
             ORDER BY e.created DESC,c.item LIMIT ?4 OFFSET ?5",
            "executions",
        )
    };
    let mut stmt = db.prepare(sql)?;
    let mut rows = Vec::new();
    for row in stmt.query_map(
        params![
            owner,
            input["statusFilter"].as_str(),
            input["redriveFilter"].as_str().map(|filter| filter == "REDRIVEN"),
            limit as i64 + 1,
            offset
        ],
        |r| r.get::<_, String>(0),
    )? {
        let mut value: Value = serde_json::from_str(&row?)?;
        value.as_object_mut().unwrap().retain(|_, v| !v.is_null());
        rows.push(value);
    }
    let more = rows.len() > limit as usize;
    rows.truncate(limit as usize);
    let mut result = json!({field:rows});
    if more {
        result["nextToken"] = json!(URL_SAFE_NO_PAD.encode(
            json!({"scope":scope,"expires":now()+86400.0,"offset":offset+limit as i64}).to_string()
        ));
    }
    Ok(result)
}

fn previous_run(
    db: &Connection,
    parent: &Value,
    runtime: &Value,
) -> Result<Option<(Value, Value)>, Error> {
    let row:Option<(String,String)>=db.query_row("SELECT document,runtime FROM stepfunctions_map_runs WHERE parent=?1 AND json_extract(runtime,'$.state')=?2 ORDER BY created DESC,arn DESC LIMIT 1",params![required(parent,"executionArn")?,required(runtime,"state")?],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    row.map(|(doc, internal)| {
        Ok((
            serde_json::from_str(&doc)?,
            serde_json::from_str(&internal)?,
        ))
    })
    .transpose()
}
pub(super) fn redrive_reason(
    db: &Connection,
    parent: &Value,
    runtime: &Value,
) -> Result<Option<String>, Error> {
    // AWS starts a new Map Run after output overflow rather than redriving the old children.
    if matches!(
        parent["error"].as_str(),
        Some("States.DataLimitExceeded" | "States.ItemReaderFailed")
    ) {
        return Ok(None);
    }
    if parent["status"] == "FAILED"
        && !matches!(
            parent["error"].as_str(),
            Some("States.ExceedToleratedFailureThreshold" | "States.ResultWriterFailed")
        )
    {
        return Ok(Some(
            "Redrive of this Distributed Map failure is not implemented locally".into(),
        ));
    }
    let Some((doc, _)) = previous_run(db, parent, runtime)? else {
        return Ok(Some("No resumable Distributed Map run exists".into()));
    };
    if (!matches!(doc["status"].as_str(), Some("FAILED" | "ABORTED"))
        && !queued(db, required(&doc, "mapRunArn")?)?)
        || doc["redriveCount"].as_u64().unwrap_or(0) >= 1000
    {
        return Ok(Some("Map Run is not redrivable".into()));
    }
    let mut stmt=db.prepare("SELECT e.document FROM stepfunctions_map_children c JOIN stepfunctions_executions e ON e.arn=c.execution WHERE c.map_run=?1 AND e.status!='SUCCEEDED' AND json_extract(e.snapshot,'$.type')='STANDARD'")?;
    for row in stmt.query_map([required(&doc, "mapRunArn")?], |r| r.get::<_, String>(0))? {
        let child: Value = serde_json::from_str(&row?)?;
        if let Some(reason) = redrive::child_reason(db, &child)? {
            return Ok(Some(format!("Map child cannot be redriven: {reason}")));
        }
    }
    Ok(None)
}
fn has_running_children(db: &Connection, id: &str) -> Result<bool, Error> {
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM stepfunctions_map_children c JOIN stepfunctions_executions e ON c.execution=e.arn WHERE c.map_run=?1 AND e.status='RUNNING')", [id], |r| r.get(0))?)
}

fn draining(db: &Connection, id: &str) -> Result<bool, Error> {
    Ok(queued(db, id)? || has_running_children(db, id)?)
}

pub(super) fn redrive(db: &Connection, parent: &Value, runtime: &mut Value) -> Result<(), Error> {
    if matches!(
        parent["error"].as_str(),
        Some("States.DataLimitExceeded" | "States.ItemReaderFailed")
    ) {
        runtime.as_object_mut().expect("runtime").remove("mapRun");
        return Ok(());
    }
    let (mut doc, mut internal) = previous_run(db, parent, runtime)?
        .ok_or_else(|| Error::new("ExecutionNotRedrivable", "Map Run no longer exists"))?;
    let id = required(&doc, "mapRunArn")?.to_owned();
    if draining(db, &id)? {
        runtime["deferredMapRedrive"] = json!(id);
        return Ok(());
    }
    db.execute("UPDATE stepfunctions_executions SET status='PENDING_REDRIVE',document=json_set(document,'$.status','PENDING_REDRIVE') WHERE arn IN (SELECT execution FROM stepfunctions_map_children WHERE map_run=?1) AND status!='SUCCEEDED'",[&id])?;
    doc["status"] = json!("RUNNING");
    doc.as_object_mut().unwrap().remove("stopDate");
    doc["redriveCount"] = json!(doc["redriveCount"].as_u64().unwrap_or(0) + 1);
    doc["redriveDate"] = json!(now());
    internal
        .as_object_mut()
        .expect("map runtime")
        .remove("failure");
    result_writer::reset(&mut internal);
    refresh(db, &mut doc, &internal)?;
    save(db, &doc, &internal)?;
    runtime["mapRun"] = json!(id);
    executions::history(
        db,
        required(parent, "executionArn")?,
        "MapRunRedriven",
        json!({"mapRunArn":id,"redriveCount":doc["redriveCount"]}),
    )?;
    Ok(())
}

pub(super) fn validate_batcher(value: &Value) -> Result<(), Error> {
    let bad = |message: &str| Error::new("InvalidDefinition", message);
    let fields = value
        .as_object()
        .ok_or_else(|| bad("ItemBatcher must be an object"))?;
    if fields.keys().any(|key| {
        !matches!(
            key.as_str(),
            "MaxItemsPerBatch"
                | "MaxItemsPerBatchPath"
                | "MaxInputBytesPerBatch"
                | "MaxInputBytesPerBatchPath"
                | "BatchInput"
        )
    }) {
        return Err(bad("Unsupported ItemBatcher field"));
    }
    if !fields.keys().any(|key| key.starts_with("Max")) {
        return Err(bad("ItemBatcher requires an item or byte limit"));
    }
    for (key, max) in [
        ("MaxItemsPerBatch", u64::MAX),
        ("MaxInputBytesPerBatch", 262144),
    ] {
        let path = format!("{key}Path");
        if fields.contains_key(key) && fields.contains_key(&path) {
            return Err(bad("ItemBatcher limit and path are mutually exclusive"));
        }
        if fields
            .get(key)
            .is_some_and(|v| v.as_u64().is_none_or(|v| v == 0 || v > max))
        {
            return Err(bad("Invalid ItemBatcher limit"));
        }
        if let Some(path) = fields.get(&path) {
            data::validate_reference(
                path.as_str()
                    .ok_or_else(|| bad("Invalid ItemBatcher reference path"))?,
            )
            .map_err(|e| bad(&e.message))?;
        }
    }
    if let Some(input) = fields.get("BatchInput") {
        data::validate_template(input).map_err(|e| bad(&e.message))?;
    }
    Ok(())
}
fn selected_item(
    internal: &Value,
    index: usize,
    state: &Value,
    context: &mut Value,
    variables: &Value,
) -> Result<Value, Error> {
    let item = &internal["items"][index];
    if let Some(selector) = state
        .get("ItemSelector")
        .or_else(|| state.get("Parameters"))
    {
        let source = match internal.get("source") {
            Some(Value::Object(source)) => {
                let ranges = source["ranges"].as_array().expect("source ranges");
                let position = ranges.partition_point(|range| range["start"].as_u64().unwrap() <= index as u64);
                ranges[position - 1]["source"].clone()
            },
            Some(source) => source.clone(),
            None => json!("STATE_DATA"),
        };
        context["Map"] = branches::map_context(internal, index, source);
        if state["QueryLanguage"] == "JSONata" {
            jsonata::evaluate(
                selector,
                &json!({"input":internal["input"],"context":context}),
                variables,
            )
        } else {
            data::template(selector, &internal["input"], context, variables)
        }
    } else {
        Ok(item.clone())
    }
}
fn batch_input(
    internal: &mut Value,
    start: usize,
    state: &Value,
    context: &mut Value,
    variables: &Value,
) -> Result<(Value, usize), Error> {
    let Some(batcher) = internal.get("batcher") else {
        return Ok((
            selected_item(internal, start, state, context, variables)?,
            1,
        ));
    };
    let max_items = batcher["maxItems"].as_u64().expect("batch item limit");
    let max_bytes = batcher["maxBytes"].as_u64().expect("batch byte limit") as usize;
    let mut payload = json!({"Items":[]});
    if let Some(input) = batcher.get("BatchInput") {
        payload["BatchInput"] = input.clone();
    }
    let mut bytes = payload.to_string().len();
    let mut count = 0;
    while start + count < internal["items"].as_array().unwrap().len() && (count as u64) < max_items
    {
        let item = match internal.as_object_mut().unwrap().remove("batchNext") {
            Some(item) => item,
            None => selected_item(internal, start + count, state, context, variables)?,
        };
        let added = item.to_string().len() + usize::from(count > 0);
        if bytes.saturating_add(added) > max_bytes {
            if count == 0 {
                return Err(Error::new(
                    "States.DataLimitExceeded",
                    "A selected item and BatchInput exceed the batch input byte limit",
                ));
            }
            internal["batchNext"] = item;
            break;
        }
        bytes += added;
        payload["Items"].as_array_mut().unwrap().push(item);
        count += 1;
    }
    Ok((payload, count))
}
