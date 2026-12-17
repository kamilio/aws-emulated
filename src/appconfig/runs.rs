use super::*;

fn validate(v: &Value, snapshot: &Value) -> Result<(), Error> {
    if let Some(description) = v.get("Description") {
        if !description
            .as_str()
            .is_some_and(|s| s.chars().count() <= 1024)
        {
            return Err(invalid("Invalid Description"));
        }
    }
    if let Some(exposure) = v.get("ExposurePercentage") {
        if !exposure
            .as_f64()
            .is_some_and(|n| n.is_finite() && (0.0..=100.0).contains(&n))
        {
            return Err(invalid("ExposurePercentage must be between 0 and 100"));
        }
    }
    if let Some(overrides) = v.get("TreatmentOverrides") {
        let fields = overrides
            .as_object()
            .filter(|m| m.len() == 1)
            .ok_or_else(|| invalid("TreatmentOverrides requires Inline"))?;
        let inline = fields
            .get("Inline")
            .and_then(Value::as_object)
            .filter(|m| m.len() <= 32)
            .ok_or_else(|| invalid("Invalid Inline treatment overrides"))?;
        for (entity, key) in inline {
            let known = key.is_string()
                && (snapshot["Control"]["Key"] == *key
                    || snapshot["Treatments"]
                        .as_array()
                        .is_some_and(|ts| ts.iter().any(|t| t["Key"] == *key)));
            if entity.is_empty() || entity.chars().count() > 2048 || !known {
                return Err(invalid("Invalid entity or unknown treatment key"));
            }
        }
    }
    if let Some(parameters) = v.get("DeploymentParameters") {
        if !parameters.is_object() {
            return Err(invalid("Invalid DeploymentParameters"));
        }
        if parameters.get("DynamicExtensionParameters").is_some() {
            return Err(invalid(
                "Experiment dynamic deployment extensions are not supported",
            ));
        }
        if let Some(tags) = parameters.get("Tags") {
            resources::tag_map(tags)?;
        }
    }
    Ok(())
}
fn event(events: &mut Vec<Value>, run: &Value, kind: &str, now: &str) {
    let mut event = json!({"EventType":kind,"OccurredAt":now,"TriggeredBy":"USER"});
    for key in ["ExposurePercentage", "TreatmentOverrides"] {
        if let Some(value) = run.get(key) {
            event[key] = value.clone();
        }
    }
    events.push(event);
}

// Reuse ordinary deployments so experiment events reference inspectable, tagged history.
fn deploy(
    db: &Connection,
    ctx: &Context,
    parent: &str,
    snapshot: &Value,
    input: &Value,
) -> Result<String, Error> {
    let env = resolve(
        db,
        ctx,
        "environment",
        parent,
        required(snapshot, "EnvironmentId")?,
    )?;
    let environment = path("environment", parent, id(&env));
    let profile = path(
        "configurationprofile",
        parent,
        required(snapshot, "ConfigurationProfileId")?,
    );
    let version:String=db.query_row("SELECT version FROM appconfig_active WHERE account=?1 AND region=?2 AND environment=?3 AND profile=?4",params![ctx.account,ctx.region,environment,profile],|r|r.get(0)).optional()?.ok_or_else(||invalid("Experiment requires a deployed configuration"))?;
    let mut request = json!({"ConfigurationProfileId":snapshot["ConfigurationProfileId"],"ConfigurationVersion":version,"DeploymentStrategyId":"AppConfig.AllAtOnce"});
    if let Some(tags) = input["DeploymentParameters"].get("Tags") {
        request["Tags"] = tags.clone();
    }
    deployments::http(
        db,
        ctx,
        &Method::POST,
        parent,
        &env,
        None,
        &Vec::new(),
        &HeaderMap::new(),
        &request,
    )?;
    let number: i64 = db.query_row(
        "SELECT sequence FROM appconfig_resources WHERE account=?1 AND region=?2 AND path=?3",
        params![ctx.account, ctx.region, environment],
        |r| r.get(0),
    )?;
    Ok(format!(
        "arn:{}:appconfig:{}:{}:{environment}/deployment/{number}",
        ctx.partition(),
        ctx.region,
        ctx.account
    ))
}

fn validate_exposure(
    db: &Connection,
    ctx: &Context,
    parent: &str,
    snapshot: &Value,
) -> Result<(), Error> {
    let environment = path("environment", parent, required(snapshot, "EnvironmentId")?);
    let profile = path(
        "configurationprofile",
        parent,
        required(snapshot, "ConfigurationProfileId")?,
    );
    let version:String=db.query_row("SELECT version FROM appconfig_active WHERE account=?1 AND region=?2 AND environment=?3 AND profile=?4",params![ctx.account,ctx.region,environment,profile],|r|r.get(0))?;
    deployments::validate_exposure(db, ctx, &environment, &profile, &version)
}

pub(super) fn http(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    p: &[&str],
    q: &Query,
    body: &[u8],
) -> Result<Response, Error> {
    let app = resolve(db, ctx, "application", "", p[1])?;
    let parent = path("application", "", id(&app));
    let mut definition = resolve(db, ctx, "experimentdefinition", &parent, p[3])?;
    let key = path("experimentdefinition", &parent, id(&definition));
    if p.len() == 5 && *method == Method::GET {
        let status = query(q, "status");
        if status.is_some_and(|s| !matches!(s, "RUNNING" | "DONE")) {
            return Err(invalid("Invalid status"));
        }
        let mut statement = db.prepare(
            "SELECT document FROM appconfig_runs WHERE account=?1 AND region=?2 AND definition=?3",
        )?;
        let strings = statement
            .query_map(params![ctx.account, ctx.region, key], |r| {
                r.get::<_, String>(0)
            })?
            .collect::<Result<Vec<_>, _>>()?;
        let mut items = Vec::new();
        for string in strings {
            let run: Value = serde_json::from_str(&string)?;
            if status.is_some_and(|s| run["Status"] != s) {
                continue;
            }
            let mut item = json!({});
            for field in [
                "ExperimentDefinitionId",
                "Run",
                "Description",
                "Status",
                "StartedAt",
                "UpdatedAt",
                "EndedAt",
            ] {
                if let Some(value) = run.get(field) {
                    item[field] = value.clone();
                }
            }
            items.push(item);
        }
        return Ok(json_response(
            200,
            page(items, ctx, &format!("{key}/runs/{status:?}"), "Run", q)?,
        ));
    }
    let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    if p.len() == 5 && *method == Method::POST {
        if definition["Status"] == "ARCHIVED" || definition["Status"] == "ACTIVE" {
            return Err(conflict("Experiment definition is not idle"));
        }
        if !definition["AudienceRule"]
            .as_str()
            .is_some_and(feature_flags::valid_rule)
        {
            return Err(invalid("Unsupported experiment AudienceRule"));
        }
        let v = input(body)?;
        validate(&v, &definition)?;
        let tags = resources::tag_map(v.get("Tags").unwrap_or(&json!({})))?;
        let active:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM appconfig_runs WHERE account=?1 AND region=?2 AND json_extract(document,'$.Status')='RUNNING' AND json_extract(document,'$.ExperimentDefinitionSnapshot.ApplicationId')=?3 AND json_extract(document,'$.ExperimentDefinitionSnapshot.ConfigurationProfileId')=?4 AND json_extract(document,'$.ExperimentDefinitionSnapshot.EnvironmentId')=?5 AND json_extract(document,'$.ExperimentDefinitionSnapshot.FlagKey')=?6)",params![ctx.account,ctx.region,id(&app),definition["ConfigurationProfileId"].as_str(),definition["EnvironmentId"].as_str(),definition["FlagKey"].as_str()],|r|r.get(0))?;
        if active {
            return Err(conflict("A run is already active for this flag"));
        }
        let number:i64=db.query_row("SELECT COALESCE(MAX(run),0)+1 FROM appconfig_runs WHERE account=?1 AND region=?2 AND definition=?3",params![ctx.account,ctx.region,key],|r|r.get(0))?;
        let mut snapshot = json!({});
        for field in [
            "ApplicationId",
            "Id",
            "Name",
            "Hypothesis",
            "ConfigurationProfileId",
            "EnvironmentId",
            "FlagKey",
            "AudienceRule",
            "AudienceDescription",
            "LaunchCriteria",
            "Treatments",
            "Control",
        ] {
            if let Some(value) = definition.get(field) {
                snapshot[field] = value.clone();
            }
        }
        let mut run = json!({"ApplicationId":id(&app),"ExperimentDefinitionId":id(&definition),"Run":number,"Status":"RUNNING","ExposurePercentage":0.0,"StartedAt":now,"UpdatedAt":now,"ExperimentDefinitionSnapshot":snapshot});
        for field in ["Description", "ExposurePercentage", "TreatmentOverrides"] {
            if let Some(value) = v.get(field) {
                run[field] = value.clone();
            }
        }
        let mut events = Vec::new();
        event(&mut events, &run, "RUN_STARTED", &now);
        events[0]["AssociatedDeployment"] = json!(deploy(
            db,
            ctx,
            &parent,
            &run["ExperimentDefinitionSnapshot"],
            &v
        )?);
        db.execute("INSERT INTO appconfig_runs(account,region,definition,run,document,events,tags) VALUES(?1,?2,?3,?4,?5,?6,?7)",params![ctx.account,ctx.region,key,number,run.to_string(),serde_json::to_string(&events)?,tags.to_string()])?;
        definition["Status"] = json!("ACTIVE");
        definition["UpdatedAt"] = json!(now);
        save(db, ctx, &key, &definition)?;
        validate_exposure(db, ctx, &parent, &run["ExperimentDefinitionSnapshot"])?;
        return Ok(json_response(201, run));
    }
    let number = p
        .get(5)
        .and_then(|s| s.parse::<i64>().ok())
        .filter(|n| *n > 0)
        .ok_or_else(|| invalid("Invalid Run"))?;
    let stored:Option<(String,String)>=db.query_row("SELECT document,events FROM appconfig_runs WHERE account=?1 AND region=?2 AND definition=?3 AND run=?4",params![ctx.account,ctx.region,key,number],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let (document, events) = stored.ok_or_else(missing)?;
    let mut run: Value = serde_json::from_str(&document)?;
    let mut events: Vec<Value> = serde_json::from_str(&events)?;
    if *method == Method::GET {
        if p.len() == 6 {
            return Ok(json_response(200, run));
        }
        if p.len() == 7 && p[6] == "events" {
            for (i, event) in events.iter_mut().enumerate() {
                event["_index"] = json!(i);
            }
            let mut result = page(
                events,
                ctx,
                &format!("{key}/runs/{number}/events"),
                "_index",
                q,
            )?;
            for item in result["Items"].as_array_mut().unwrap() {
                item.as_object_mut().unwrap().remove("_index");
            }
            return Ok(json_response(200, result));
        }
    }
    if *method != Method::PATCH || p.len() != 7 || !matches!(p[6], "stop" | "update") {
        return Err(Error::unsupported("AppConfig experiment run route"));
    }
    if run["Status"] != "RUNNING" {
        return Err(conflict("Experiment run is already done"));
    }
    let v = input(body)?;
    validate(&v, &run["ExperimentDefinitionSnapshot"])?;
    let previous_events = events.len();
    if p[6] == "stop" {
        if let Some(result) = v.get("Result") {
            let fields = result
                .as_object()
                .ok_or_else(|| invalid("Invalid Result"))?;
            for (key, value) in fields {
                if !matches!(
                    key.as_str(),
                    "ExecutiveSummary" | "ReasonsToLaunch" | "ReasonsNotToLaunch"
                ) || !value.as_str().is_some_and(|s| s.chars().count() <= 1024)
                {
                    return Err(invalid("Invalid Result"));
                }
            }
            run["Result"] = result.clone();
        }
        run["Status"] = json!("DONE");
        run["EndedAt"] = json!(now);
        event(&mut events, &run, "RUN_STOPPED", &now);
        definition["Status"] = json!("IDLE");
        definition["UpdatedAt"] = json!(now);
        save(db, ctx, &key, &definition)?;
    } else {
        if let Some(exposure) = v.get("ExposurePercentage") {
            if exposure.as_f64().unwrap() < run["ExposurePercentage"].as_f64().unwrap_or(0.0) {
                return Err(invalid("ExposurePercentage cannot decrease"));
            }
        }
        for (field, kind) in [
            ("ExposurePercentage", "EXPOSURE_UPDATED"),
            ("TreatmentOverrides", "OVERRIDES_UPDATED"),
            ("Description", ""),
        ] {
            if let Some(value) = v.get(field) {
                if run.get(field) != Some(value) {
                    run[field] = value.clone();
                    if !kind.is_empty() {
                        event(&mut events, &run, kind, &now);
                    }
                }
            }
        }
    }
    if events.len() > previous_events {
        let deployment = deploy(db, ctx, &parent, &run["ExperimentDefinitionSnapshot"], &v)?;
        for event in &mut events[previous_events..] {
            event["AssociatedDeployment"] = json!(deployment);
        }
    }
    run["UpdatedAt"] = json!(now);
    db.execute("UPDATE appconfig_runs SET document=?5,events=?6 WHERE account=?1 AND region=?2 AND definition=?3 AND run=?4",params![ctx.account,ctx.region,key,number,run.to_string(),serde_json::to_string(&events)?])?;
    validate_exposure(db, ctx, &parent, &run["ExperimentDefinitionSnapshot"])?;
    Ok(json_response(200, run))
}
