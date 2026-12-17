//! Durable Distributed Map runs backed by ordinary Standard child executions.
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
fn counts(db: &Connection, id: &str, total: usize) -> Result<Value, Error> {
    let mut count = json!({"pending":total,"running":0,"succeeded":0,"failed":0,"timedOut":0,"aborted":0,"total":total,"resultsWritten":0,"failuresNotRedrivable":0,"pendingRedrive":0});
    let mut stmt=db.prepare("SELECT e.status,count(*) FROM stepfunctions_map_children c JOIN stepfunctions_executions e ON e.arn=c.execution WHERE c.map_run=?1 GROUP BY e.status")?;
    for row in stmt.query_map([id], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)? as u64))
    })? {
        let (status, n) = row?;
        let key = match status.as_str() {
            "RUNNING" => "running",
            "SUCCEEDED" => "succeeded",
            "FAILED" => "failed",
            "TIMED_OUT" => "timedOut",
            "ABORTED" => "aborted",
            "PENDING_REDRIVE" => "pendingRedrive",
            _ => continue,
        };
        count[key] = json!(n);
        count["pending"] = json!(count["pending"].as_u64().unwrap().saturating_sub(n));
    }
    Ok(count)
}
fn refresh(db: &Connection, doc: &mut Value, runtime: &Value) -> Result<(), Error> {
    let count = counts(
        db,
        required(doc, "mapRunArn")?,
        runtime["items"].as_array().unwrap().len(),
    )?;
    doc["itemCounts"] = count.clone();
    doc["executionCounts"] = count;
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
        if input.get("redriveFilter").is_some() {
            return Err(Error::unsupported("Distributed Map redrive filters"));
        }
        if input.get("statusFilter").is_some_and(|v| {
            !matches!(
                v.as_str(),
                Some(
                    "RUNNING"
                        | "SUCCEEDED"
                        | "FAILED"
                        | "TIMED_OUT"
                        | "ABORTED"
                        | "PENDING_REDRIVE"
                )
            )
        }) {
            return Err(invalid("Invalid statusFilter"));
        }
        return list(db, ctx, action, input, id);
    }
    if action == "UpdateMapRun" {
        if doc["status"] != "RUNNING" {
            return Err(invalid("Only a running Map Run can be updated"));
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
    if doc["status"] != "RUNNING" {
        return Ok(());
    }
    abort_children(db, id, required(&doc, "executionArn")?)?;
    finish(db, &mut doc, &runtime, "ABORTED", None)
}
fn abort_children(db: &Connection, id: &str, parent: &str) -> Result<(), Error> {
    loop {
        let children = {
            let mut stmt=db.prepare("SELECT c.execution FROM stepfunctions_map_children c JOIN stepfunctions_executions e ON e.arn=c.execution WHERE c.map_run=?1 AND e.status IN ('RUNNING','PENDING_REDRIVE') LIMIT 100")?;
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
    if runtime.get("mapRun").is_none() {
        let variables = variables::visible(runtime);
        let items = data::select(
            state["ItemsPath"].as_str().unwrap_or("$"),
            input,
            context,
            &variables,
        )?;
        let items = items.as_array().ok_or_else(|| {
            Error::new("States.Runtime", "Distributed Map items must be an array")
        })?;
        let id = uuid::Uuid::new_v4().to_string();
        let label = state["Label"].as_str().unwrap_or(&id);
        let machine = format!("{}/{}", required(snapshot, "stateMachineArn")?, label);
        let run_arn = arn(
            ctx,
            "mapRun",
            &format!("{}/{label}:{id}", required(snapshot, "name")?),
        );
        let mut doc = json!({"mapRunArn":run_arn,"executionArn":parent["executionArn"],"stateMachineArn":machine,"status":"RUNNING","startDate":clock,"maxConcurrency":setting(state,"MaxConcurrency",input,context,&variables,json!(0))?,"toleratedFailureCount":setting(state,"ToleratedFailureCount",input,context,&variables,json!(0))?,"toleratedFailurePercentage":setting(state,"ToleratedFailurePercentage",input,context,&variables,json!(0))?,"redriveCount":0});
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
        let internal = json!({"state":runtime["state"],"items":items,"next":0,"input":input,"has_toleratedFailureCount":state.get("ToleratedFailureCount").or_else(||state.get("ToleratedFailureCountPath")).is_some(),"has_toleratedFailurePercentage":state.get("ToleratedFailurePercentage").or_else(||state.get("ToleratedFailurePercentagePath")).is_some()});
        doc["itemCounts"] = counts(db, &run_arn, items.len())?;
        doc["executionCounts"] = doc["itemCounts"].clone();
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
    let has_count = internal["has_toleratedFailureCount"] == true;
    let has_percent = internal["has_toleratedFailurePercentage"] == true;
    if failed > 0
        && ((!has_count && !has_percent)
            || has_count && failed > doc["toleratedFailureCount"].as_u64().unwrap()
            || has_percent
                && failed as f64 * 100.0 / total as f64
                    > doc["toleratedFailurePercentage"].as_f64().unwrap())
    {
        abort_children(db, &id, required(parent, "executionArn")?)?;
        finish(db, &mut doc, &internal, "FAILED", None)?;
        runtime.as_object_mut().unwrap().remove("mapRun");
        return Err(Error::new(
            "States.ExceedToleratedFailureThreshold",
            "Distributed Map failure threshold exceeded",
        ));
    }
    let mut next = internal["next"].as_u64().unwrap() as usize;
    let active = count["running"].as_u64().unwrap() as usize;
    if next == total as usize && active == 0 && count["pendingRedrive"] == 0 {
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
        finish(db, &mut doc, &internal, "SUCCEEDED", None)?;
        executions::history(
            db,
            required(parent, "executionArn")?,
            "MapStateSucceeded",
            Value::Null,
        )?;
        runtime.as_object_mut().unwrap().remove("mapRun");
        return Ok(Some(Value::Array(outputs)));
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
    for _ in 0..slots {
        if next == total as usize {
            break;
        }
        let item = &internal["items"][next];
        let mut item_context = context.clone();
        item_context["Map"] = json!({"Item":{"Index":next,"Value":item,"Source":"STATE_DATA"}});
        let item = if let Some(selector) = state
            .get("ItemSelector")
            .or_else(|| state.get("Parameters"))
        {
            data::template(
                selector,
                &internal["input"],
                &item_context,
                &variables::visible(runtime),
            )?
        } else {
            item.clone()
        };
        executions::size(&item)?;
        let mut child_snapshot = snapshot.clone();
        let mut definition = state["ItemProcessor"].clone();
        definition
            .as_object_mut()
            .unwrap()
            .remove("ProcessorConfig");
        child_snapshot["definition"] = json!(definition.to_string());
        child_snapshot["stateMachineArn"] = doc["stateMachineArn"].clone();
        let child_name = format!("{}-{next}", id.rsplit(':').next().unwrap());
        let child = arn(
            ctx,
            "execution",
            &format!(
                "{}:{child_name}",
                required(&doc, "stateMachineArn")?
                    .split(":stateMachine:")
                    .nth(1)
                    .unwrap()
            ),
        );
        let child_doc = json!({"executionArn":child,"stateMachineArn":doc["stateMachineArn"],"mapRunArn":id,"name":child_name,"status":"RUNNING","startDate":clock,"input":item.to_string(),"inputDetails":{"included":true},"redriveCount":0,"redriveStatus":"NOT_REDRIVABLE","redriveStatusReason":"Execution is RUNNING"});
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
        next += 1;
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
            "SELECT json_object('mapRunArn',arn,'executionArn',parent,'stateMachineArn',json_extract(document,'$.stateMachineArn'),'startDate',created,'stopDate',json_extract(document,'$.stopDate')) FROM stepfunctions_map_runs WHERE parent=?1 AND ?2 IS NULL ORDER BY created DESC,arn LIMIT ?3 OFFSET ?4",
            "mapRuns",
        )
    } else {
        (
            "SELECT json_object('executionArn',e.arn,'stateMachineArn',e.machine,'name',e.name,'status',e.status,'startDate',e.created,'stopDate',json_extract(e.document,'$.stopDate'),'mapRunArn',c.map_run,'redriveCount',json_extract(e.document,'$.redriveCount')) FROM stepfunctions_map_children c JOIN stepfunctions_executions e ON e.arn=c.execution WHERE c.map_run=?1 AND (?2 IS NULL OR e.status=?2) ORDER BY e.created DESC,c.item LIMIT ?3 OFFSET ?4",
            "executions",
        )
    };
    let mut stmt = db.prepare(sql)?;
    let mut rows = Vec::new();
    for row in stmt.query_map(
        params![
            owner,
            input["statusFilter"].as_str(),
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
    if parent["error"] == "States.DataLimitExceeded" {
        return Ok(None);
    }
    if parent["status"] == "FAILED" && parent["error"] != "States.ExceedToleratedFailureThreshold" {
        return Ok(Some(
            "Redrive of this Distributed Map failure is not implemented locally".into(),
        ));
    }
    let Some((doc, _)) = previous_run(db, parent, runtime)? else {
        return Ok(Some("No resumable Distributed Map run exists".into()));
    };
    if !matches!(doc["status"].as_str(), Some("FAILED" | "ABORTED"))
        || doc["redriveCount"].as_u64().unwrap_or(0) >= 1000
    {
        return Ok(Some("Map Run is not redrivable".into()));
    }
    let mut stmt=db.prepare("SELECT e.document FROM stepfunctions_map_children c JOIN stepfunctions_executions e ON e.arn=c.execution WHERE c.map_run=?1 AND e.status!='SUCCEEDED'")?;
    for row in stmt.query_map([required(&doc, "mapRunArn")?], |r| r.get::<_, String>(0))? {
        let child: Value = serde_json::from_str(&row?)?;
        if let Some(reason) = redrive::child_reason(db, &child)? {
            return Ok(Some(format!("Map child cannot be redriven: {reason}")));
        }
    }
    Ok(None)
}
pub(super) fn redrive(db: &Connection, parent: &Value, runtime: &mut Value) -> Result<(), Error> {
    if parent["error"] == "States.DataLimitExceeded" {
        runtime.as_object_mut().expect("runtime").remove("mapRun");
        return Ok(());
    }
    let (mut doc, internal) = previous_run(db, parent, runtime)?
        .ok_or_else(|| Error::new("ExecutionNotRedrivable", "Map Run no longer exists"))?;
    let id = required(&doc, "mapRunArn")?.to_owned();
    db.execute("UPDATE stepfunctions_executions SET status='PENDING_REDRIVE',document=json_set(document,'$.status','PENDING_REDRIVE') WHERE arn IN (SELECT execution FROM stepfunctions_map_children WHERE map_run=?1) AND status!='SUCCEEDED'",[&id])?;
    doc["status"] = json!("RUNNING");
    doc.as_object_mut().unwrap().remove("stopDate");
    doc["redriveCount"] = json!(doc["redriveCount"].as_u64().unwrap_or(0) + 1);
    doc["redriveDate"] = json!(now());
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
