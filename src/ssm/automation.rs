use super::*;
mod actions;
mod history;
mod inputs;
pub(super) use inputs::prepare;
mod preview;
#[cfg(feature = "stepfunctions")]
mod workflow;

pub(super) fn targets(automation: &Value, parameter_key: &str) -> Result<Vec<Value>, Error> {
    let mut sets = Vec::new();
    if let Some(targets) = automation.get("Targets") {
        if automation.get("TargetMaps").is_some() {
            return Err(invalid("Targets and TargetMaps are mutually exclusive"));
        }
        let name = required(automation, parameter_key)?;
        let target = &targets
            .as_array()
            .filter(|v| v.len() == 1)
            .ok_or_else(|| invalid("Expected one target"))?[0];
        if required(target, "Key")? != "ParameterValues" {
            return Err(Error::unsupported("Automation target discovery"));
        }
        let values = target["Values"]
            .as_array()
            .filter(|v| !v.is_empty() && v.len() <= 50)
            .ok_or_else(|| invalid("Expected target values"))?;
        for value in values {
            sets.push(json!({(name):[value]}));
        }
    } else if let Some(maps) = automation.get("TargetMaps") {
        for map in maps
            .as_array()
            .filter(|v| !v.is_empty() && v.len() <= 300)
            .ok_or_else(|| invalid("Invalid TargetMaps"))?
        {
            let fields = map
                .as_object()
                .filter(|m| !m.is_empty() && m.len() <= 20)
                .ok_or_else(|| invalid("Invalid target map"))?;
            let count = fields
                .values()
                .next()
                .and_then(Value::as_array)
                .map_or(0, Vec::len);
            if !(1..=25).contains(&count)
                || fields
                    .values()
                    .any(|v| v.as_array().is_none_or(|a| a.len() != count))
            {
                return Err(invalid("Target map lists must have equal nonzero lengths"));
            }
            for index in 0..count {
                let mut row = json!({});
                for (key, values) in fields {
                    row[key] = json!([values[index]]);
                }
                sets.push(row);
            }
        }
    }
    if let Some(base) = automation.get("Parameters") {
        let fields = base
            .as_object()
            .filter(|v| (1..=200).contains(&v.len()))
            .ok_or_else(|| invalid("Invalid Parameters"))?;
        if sets.iter().any(|set| {
            set.as_object()
                .unwrap()
                .keys()
                .any(|key| fields.contains_key(key))
        }) {
            return Err(invalid("Target parameter also supplied in Parameters"));
        }
    }
    Ok(sets)
}

pub(super) fn load(db: &Connection, ctx: &Context, id: &str) -> Result<Value, Error> {
    let raw: String = db
        .query_row(
            "SELECT document FROM ssm_automations WHERE account=?1 AND region=?2 AND id=?3",
            params![ctx.account, ctx.region, id],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(|| Error::new("AutomationExecutionNotFoundException", id.to_owned()))?;
    Ok(serde_json::from_str(&raw)?)
}
fn save(db: &Connection, ctx: &Context, run: &Value) -> Result<(), Error> {
    db.execute("INSERT INTO ssm_automations VALUES(?1,?2,?3,?4) ON CONFLICT(account,region,id) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.region,required(run,"AutomationExecutionId")?,run.to_string()])?;
    if run["ExecutionEndTime"].is_number() && run["_Association"].is_object() {
        associations::completed(db, ctx, run)?;
    }
    Ok(())
}
pub(super) fn start(db: &Connection, ctx: &Context, input: &Value, now: f64, association: Option<&Value>) -> Result<Value, Error> {
    if let Some(token) = input.get("ClientToken") {
        let token = token
            .as_str()
            .filter(|s| s.len() == 36 && uuid::Uuid::parse_str(s).is_ok())
            .ok_or_else(|| invalid("Invalid ClientToken"))?;
        let previous:Option<String>=db.query_row("SELECT document FROM ssm_automations WHERE account=?1 AND region=?2 AND json_extract(document,'$._Request.ClientToken')=?3",params![ctx.account,ctx.region,token],|r|r.get(0)).optional()?;
        if let Some(raw) = previous {
            let run: Value = serde_json::from_str(&raw)?;
            if run["_Request"] != *input {
                return Err(Error::new(
                    "IdempotentParameterMismatch",
                    "ClientToken already used with different parameters",
                ));
            }
            return Ok(json!({"AutomationExecutionId":run["AutomationExecutionId"]}));
        }
    }
    for key in input
        .as_object()
        .ok_or_else(|| invalid("Expected an object"))?
        .keys()
    {
        if !matches!(
            key.as_str(),
            "DocumentName" | "DocumentVersion" | "Parameters" | "Mode" | "Tags" | "ClientToken"
        ) {
            return Err(Error::unsupported(&format!("Automation {key}")));
        }
    }
    let mode = input["Mode"].as_str().unwrap_or("Auto");
    if !matches!(mode, "Auto" | "Interactive") {
        return Err(invalid("Invalid Mode"));
    }
    let mut run = inputs::prepare(db, ctx, input)?;
    if let Some(tags) = input.get("Tags") {
        run["_tags"] = tag_values(parse_tags(tags)?)
    }
    let id = uuid::Uuid::new_v4().to_string();
    let mut fields = json!({"AutomationExecutionId":id,"AutomationExecutionStatus":"Pending","Mode":mode,"ExecutionStartTime":now,"StepExecutions":[],"StepExecutionsTruncated":false,"_Account":ctx.account,"_Region":ctx.region,"_Request":input,"_Index":0,"_Due":now});
    run.as_object_mut()
        .unwrap()
        .append(fields.as_object_mut().unwrap());
    if let Some(link) = association {
        run["_Association"] = link.clone();
    }
    save(db, ctx, &run)?;
    Ok(json!({"AutomationExecutionId":id}))
}
fn finish(run: &mut Value, status: &str, now: f64) {
    run["AutomationExecutionStatus"] = json!(status);
    run["ExecutionEndTime"] = json!(now);
    run["_Signal"] = Value::Null;
    run["_Due"] = Value::Null;
    if let Some(step) = run["StepExecutions"]
        .as_array_mut()
        .unwrap()
        .last_mut()
        .filter(|s| s["ExecutionEndTime"].is_null())
    {
        step["StepStatus"] = json!(status);
        step["ExecutionEndTime"] = json!(now);
    }
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let now = maintenance_windows::timestamp();
    match action {
        "StartExecutionPreview" => return preview::start(db, ctx, input),
        "GetExecutionPreview" => return preview::get(db, ctx, input),
        "StartAutomationExecution" => return start(db, ctx, input, now, None),
        "StopAutomationExecution" | "SendAutomationSignal" => {}
        _ => return history::handle(db, ctx, action, input),
    }
    let mut run = load(db, ctx, required(input, "AutomationExecutionId")?)?;
    if action == "StopAutomationExecution" {
        let status = match input["Type"].as_str().unwrap_or("Cancel") {
            "Cancel" if run["ExecutionEndTime"].is_null() => "Cancelled",
            "Complete" if run["_Signal"] == "Complete" => "Success",
            _ => {
                return Err(Error::new(
                    "InvalidAutomationStatusUpdateException",
                    "Cannot stop this execution",
                ));
            }
        };
        #[cfg(feature = "stepfunctions")]
        if run["_Child"].is_string() {
            workflow::stop(db, ctx, &mut run)?;
        }
        finish(&mut run, status, now);
    } else {
        if !matches!(input["SignalType"].as_str(), Some("StartStep" | "Resume"))
            || run["_Signal"] != input["SignalType"]
            || input["Payload"]["StepName"] != json!([run["CurrentStepName"]])
        {
            return Err(Error::new(
                "InvalidAutomationSignalException",
                "Expected signal for current step",
            ));
        }
        run["_Signal"] = Value::Null;
        run["AutomationExecutionStatus"] = json!("InProgress");
        run["_Due"] = json!(now);
    }
    save(db, ctx, &run)?;
    Ok(json!({}))
}

pub(super) fn tick(db: &Connection, endpoint: &str, now: f64) -> Result<(), Error> {
    let rows=db.prepare_cached("SELECT account,region,document FROM ssm_automations WHERE json_extract(document,'$._Due')<=?1 ORDER BY json_extract(document,'$._Due') LIMIT 32")?.query_map([now],|row|Ok((Context{account:row.get(0)?,region:row.get(1)?,endpoint:endpoint.into(),identity:None,access_key:String::new()},row.get::<_,String>(2)?)))?.collect::<Result<Vec<_>,_>>()?;
    for (ctx, raw) in rows {
        let mut run: Value = serde_json::from_str(&raw)?;
        if let Err(err) = advance(db, &ctx, &mut run, now) {
            run["FailureMessage"] = json!(err.to_string());
            finish(&mut run, "Failed", now);
        }
        save(db, &ctx, &run)?;
    }
    Ok(())
}

fn wait(run: &mut Value, signal: &str, due: Option<f64>) {
    run["_Signal"] = json!(signal);
    run["AutomationExecutionStatus"] = json!("Waiting");
    run["_Due"] = json!(due);
}

fn advance(db: &Connection, ctx: &Context, run: &mut Value, now: f64) -> Result<(), Error> {
    #[cfg(not(feature = "stepfunctions"))]
    let _ = (db, ctx);
    let i = run["_Index"].as_u64().unwrap() as usize;
    let spec = run["_Book"]["mainSteps"][i].clone();
    let action = required(&spec, "action")?;
    let name = required(&spec, "name")?;
    let interactive = run["Mode"] == "Interactive";
    if run["_Active"] != true {
        let steps = run["StepExecutions"].as_array_mut().unwrap();
        if steps.len() >= 1000 {
            return Err(invalid("Local automation step limit exceeded"));
        }
        steps.push(json!({"StepName":name,"Action":action,"StepExecutionId":uuid::Uuid::new_v4().to_string(),"StepStatus":"Pending"}));
        run["CurrentStepName"] = json!(name);
        run["CurrentAction"] = json!(action);
        run["_Active"] = json!(true);
        if interactive {
            return Ok(wait(run, "StartStep", None));
        }
    }
    let last = run["StepExecutions"].as_array().unwrap().len() - 1;
    let first = run["StepExecutions"][last]["ExecutionStartTime"].is_null();
    if first {
        let step = &mut run["StepExecutions"][last];
        step["ExecutionStartTime"] = json!(now);
        step["StepStatus"] = json!("InProgress");
        run["AutomationExecutionStatus"] = json!("InProgress");
        let values = inputs::resolve(run, &spec["inputs"])?;
        let mut fields = json!({});
        if let Some(map) = values.as_object() {
            for (k, v) in map {
                fields[k] = if v.is_string() {
                    v.clone()
                } else {
                    json!(v.to_string())
                }
            }
        }
        run["StepExecutions"][last]["Inputs"] = fields;
        run["_Inputs"] = values;
    }
    let start = run["StepExecutions"][last]["ExecutionStartTime"]
        .as_f64()
        .unwrap();
    let deadline = spec["timeoutSeconds"].as_f64().map(|s| start + s);
    let timed_out =
        deadline.is_some_and(|d| now >= d && run["_Wake"].as_f64().is_none_or(|w| w > d));
    let values = run["_Inputs"].take();
    let result = if timed_out {
        #[cfg(feature = "stepfunctions")]
        if run["_Child"].is_string() {
            workflow::stop(db, ctx, run)?;
        }
        Err(invalid("Automation step timed out"))
    } else {
        match action {
            "aws:pause" if first => {
                run["StepExecutions"][last]["StepStatus"] = json!("Waiting");
                return Ok(wait(run, "Resume", deadline));
            }
            "aws:pause" => Ok(None),
            #[cfg(feature = "stepfunctions")]
            "aws:executeStateMachine" => workflow::execute(db, ctx, run, &values),
            _ => actions::execute(run, action, &values, now),
        }
    };
    let mut status = "Success";
    let next = match result {
        Ok(Some(dest)) if dest.is_empty() => {
            run["_Inputs"] = values;
            let due = run["_Wake"].as_f64().unwrap_or(now + 0.2);
            run["_Due"] = json!(due.min(deadline.unwrap_or(due)));
            return Ok(());
        }
        Ok(dest) => dest.or_else(|| spec["nextStep"].as_str().map(str::to_owned)),
        Err(err) => {
            status = if timed_out { "TimedOut" } else { "Failed" };
            run["StepExecutions"][last]["FailureMessage"] = json!(err.to_string());
            let failure = spec["onFailure"].as_str().unwrap_or("Abort");
            if failure == "Abort" {
                run["FailureMessage"] = json!(err.to_string());
                finish(run, status, now);
                return Ok(());
            }
            if spec["isCritical"] == true {
                run["_CriticalFailure"] = json!(true)
            }
            if failure == "Continue" {
                None
            } else {
                Some(
                    failure
                        .strip_prefix("step:")
                        .ok_or_else(|| invalid("Invalid onFailure"))?
                        .to_owned(),
                )
            }
        }
    };
    let step = &mut run["StepExecutions"][last];
    step["StepStatus"] = json!(status);
    step["ExecutionEndTime"] = json!(now);
    run["_Wake"] = Value::Null;
    run["_Active"] = json!(false);
    if let Some(outputs) = run["_Book"]["outputs"].as_array() {
        let mut selected = json!({});
        for key in outputs.iter().filter_map(Value::as_str) {
            if let Some((source, field)) = key.split_once('.') {
                if source == name {
                    if let Some(value) = run["StepExecutions"][last]["Outputs"].get(field) {
                        selected[key] = value.clone();
                    }
                }
            }
        }
        if !selected.as_object().unwrap().is_empty() {
            if run["Outputs"].is_null() {
                run["Outputs"] = json!({});
            }
            run["Outputs"]
                .as_object_mut()
                .unwrap()
                .append(selected.as_object_mut().unwrap());
        }
    }
    let steps = run["_Book"]["mainSteps"].as_array().unwrap();
    let index = match next {
        Some(dest) => steps
            .iter()
            .position(|s| s["name"] == dest)
            .ok_or_else(|| invalid(format!("Unknown step {dest}")))?,
        None => i + 1,
    };
    if spec["isEnd"] == true || index == steps.len() {
        if run["_CriticalFailure"] == true {
            finish(run, "Failed", now)
        } else if interactive {
            wait(run, "Complete", None)
        } else {
            finish(run, "Success", now)
        }
    } else {
        run["_Index"] = json!(index);
        run["_Due"] = json!(now);
    }
    Ok(())
}
