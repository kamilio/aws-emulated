use super::*;
mod history;
mod nodes;

pub(super) use nodes::enrich;

pub(super) fn load(
    db: &Connection,
    ctx: &Context,
    id: &str,
    version: Option<&str>,
) -> Result<Value, Error> {
    let selected = version.filter(|v| *v != "$LATEST");
    let raw:Option<String>=db.query_row("SELECT document FROM ssm_associations WHERE account=?1 AND region=?2 AND id=?3 AND (?4 IS NULL OR version=?4) ORDER BY version DESC LIMIT 1",params![ctx.account,ctx.region,id,selected],|r|r.get(0)).optional()?;
    match raw {
        Some(raw) => Ok(serde_json::from_str(&raw)?),
        None if selected.is_some() => {
            load(db, ctx, id, None)?;
            Err(Error::new(
                "InvalidAssociationVersion",
                "No such association version",
            ))
        }
        None => Err(Error::new("AssociationDoesNotExist", id)),
    }
}

fn latest_run(db: &Connection, ctx: &Context, doc: &Value) -> Result<Option<Value>, Error> {
    let raw:Option<String>=db.query_row(
        "SELECT document FROM ssm_association_runs WHERE account=?1 AND region=?2 AND association=?3
         AND json_extract(document,'$.AssociationVersion')=?4 ORDER BY rowid DESC LIMIT 1",
        params![ctx.account,ctx.region,doc["AssociationId"].as_str(),doc["AssociationVersion"].as_str()],
        |r|r.get(0)).optional()?;
    raw.map(|raw| serde_json::from_str(&raw).map_err(Error::from))
        .transpose()
}

fn describe(db: &Connection, ctx: &Context, mut doc: Value) -> Result<Value, Error> {
    if doc.get("InstanceId").is_some() {
        let status = required(&doc["Status"], "Name")?;
        doc["Overview"] = json!({"Status":status,"DetailedStatus":status,"AssociationStatusAggregatedCount":{(status):1}});
    } else if let Some(run) = latest_run(db, ctx, &doc)? {
        let summary = history::summary(db, ctx, &run)?;
        let counts: Value = serde_json::from_str(required(&summary, "ResourceCountByStatus")?)?;
        doc["Overview"] = json!({"Status":summary["Status"],"DetailedStatus":summary["DetailedStatus"],"AssociationStatusAggregatedCount":counts});
        doc["LastExecutionDate"] = summary["LastExecutionDate"].clone();
        if summary["Status"] == "Success" {
            doc["LastSuccessfulExecutionDate"] = summary["LastExecutionDate"].clone();
        }
    } else {
        doc["Overview"] = json!({"Status":"Pending"});
    }
    Ok(doc)
}

fn next(doc: &Value, now: f64) -> Result<Option<f64>, Error> {
    let cron = doc["ScheduleExpression"]
        .as_str()
        .is_some_and(|s| s.starts_with("cron("));
    if doc
        .get("ScheduleOffset")
        .is_some_and(|v| !matches!(v.as_u64(), Some(1..=6)))
    {
        return Err(Error::new(
            "InvalidSchedule",
            "ScheduleOffset must be between 1 and 6 days",
        ));
    }
    if (doc["ApplyOnlyAtCronInterval"] == true && !cron)
        || (doc.get("ScheduleOffset").is_some() && doc["ApplyOnlyAtCronInterval"] != true)
    {
        return Err(Error::new(
            "InvalidSchedule",
            "Schedule offsets require ApplyOnlyAtCronInterval and a cron schedule",
        ));
    }
    if doc.get("ScheduleExpression").is_none() {
        return Ok(None);
    }
    maintenance_windows::next(&json!({"Schedule":doc["ScheduleExpression"],"ScheduleOffset":doc["ScheduleOffset"],"CreatedDate":doc["LastUpdateAssociationDate"]}),now)
        .map_err(|e|Error::new("InvalidSchedule",e.message))
}

fn limit(doc: &Value, key: &str, count: usize) -> Result<usize, Error> {
    let Some(value) = doc.get(key) else {
        return Ok(if key == "MaxErrors" { 0 } else { count });
    };
    let bad = || Error::new("InvalidParameters", format!("Invalid {key}"));
    let text = value.as_str().filter(|s| s.len() <= 7).ok_or_else(bad)?;
    let digits = text.strip_suffix('%').unwrap_or(text);
    let n = digits.parse::<usize>().map_err(|_| bad())?;
    if digits != n.to_string() || (key == "MaxConcurrency" && n == 0) {
        return Err(bad());
    }
    if !text.ends_with('%') {
        return Ok(n);
    }
    if n > 100 {
        return Err(bad());
    }
    Ok(if key == "MaxConcurrency" {
        (count * n).div_ceil(100)
    } else {
        count * n / 100
    })
}

// Refill the freed slot in the same transaction as the terminal Automation
// update. No polling or in-memory queue is needed across worker restarts.
pub(super) fn completed(db: &Connection, ctx: &Context, automation: &Value) -> Result<(), Error> {
    let link = &automation["_Association"];
    if let Some(resource) = link["ResourceId"]
        .as_str()
        .filter(|id| inventory::valid_node(id))
    {
        // The association may have been deleted or replaced while its run was active.
        let current = load(db, ctx, required(link, "AssociationId")?, None);
        match current {
            Ok(doc) if doc["AssociationVersion"] == link["AssociationVersion"] => {
                compliance::record(
                    db,
                    ctx,
                    &doc,
                    resource,
                    automation["AutomationExecutionStatus"] == "Success",
                    &automation["ExecutionEndTime"],
                    &automation["DocumentVersion"],
                )?;
            }
            Err(e) if e.code != "AssociationDoesNotExist" => return Err(e),
            _ => {}
        }
    }
    if link["Throttled"] == false {
        return Ok(());
    }
    let args = params![
        ctx.account,
        ctx.region,
        link["AssociationId"].as_str(),
        link["ExecutionId"].as_str()
    ];
    let raw:Option<String>=db.query_row("SELECT document FROM ssm_association_runs WHERE account=?1 AND region=?2 AND association=?3 AND id=?4",args,|r|r.get(0)).optional()?;
    let Some(raw) = raw else { return Ok(()) };
    let mut run: Value = serde_json::from_str(&raw)?;
    let Some(index) = run["_Next"].as_u64().map(|v| v as usize) else {
        return Ok(());
    };
    let failed = run["_Failed"].as_u64().unwrap_or(0)
        + u64::from(automation["AutomationExecutionStatus"] != "Success");
    run["_Failed"] = json!(failed);
    let max_errors = run["_MaxErrors"].as_u64().unwrap();
    let targets = run["_Targets"].as_array_mut().unwrap();
    if failed > max_errors {
        for target in &mut targets[index..] {
            target.as_object_mut().unwrap().remove("_Request");
            target["_Status"] = json!("Skipped");
        }
        run.as_object_mut().unwrap().remove("_Next");
    } else {
        let mut next = index + 1;
        let target = &mut targets[index];
        let request = target.as_object_mut().unwrap().remove("_Request").unwrap();

        let mut next_link = link.clone();
        next_link["ResourceId"] = target["ResourceId"].clone();
        match automation::start(
            db,
            ctx,
            &request,
            maintenance_windows::timestamp(),
            Some(&next_link),
        ) {
            Ok(result) => {
                target.as_object_mut().unwrap().remove("_Status");
                target["OutputSource"] = json!({"OutputSourceType":"Automation","OutputSourceId":result["AutomationExecutionId"]});
            }
            Err(error) => {
                if error.status.is_server_error() {
                    return Err(error);
                }
                target["_Status"] = json!("Failed");
                for queued in &mut targets[next..] {
                    queued.as_object_mut().unwrap().remove("_Request");
                    queued["_Status"] = json!("Skipped");
                }
                next = targets.len();
            }
        }
        if next == targets.len() {
            run.as_object_mut().unwrap().remove("_Next");
        } else {
            run["_Next"] = json!(next);
        }
    }
    db.execute("UPDATE ssm_association_runs SET document=?5 WHERE account=?1 AND region=?2 AND association=?3 AND id=?4",params![ctx.account,ctx.region,link["AssociationId"].as_str(),link["ExecutionId"].as_str(),run.to_string()])?;
    Ok(())
}

fn execute(
    db: &Connection,
    ctx: &Context,
    doc: &Value,
    now: f64,
    validate_only: bool,
) -> Result<(), Error> {
    if doc.get("InstanceId").is_some() {
        return Err(Error::unsupported("Local SSM Agent execution"));
    }
    let mut request = json!({"DocumentName":doc["Name"],"DocumentVersion":doc["DocumentVersion"]});
    let (mut rows, kind) =
        automation::targets(db, ctx, &request, doc, "AutomationTargetParameterName").map_err(
            |e| {
                if e.code == "ValidationException" {
                    Error::new("InvalidTarget", e.message)
                } else {
                    e
                }
            },
        )?;
    if rows.is_empty() && doc.get("Targets").is_none() {
        rows.push(json!({}));
    }
    let concurrency = limit(doc, "MaxConcurrency", rows.len())?;
    let errors = limit(doc, "MaxErrors", rows.len())?;
    if rows.is_empty() {
        if let Some(params) = doc.get("Parameters") {
            request["Parameters"] = params.clone();
        }
        automation::prepare(
            db,
            ctx,
            &request,
            doc["AutomationTargetParameterName"].as_str(),
        )?;
        return Ok(());
    }
    let resource_type = match kind.trim_start_matches('/') {
        "" => "AWS::SSM::Automation",
        other => other,
    };
    let id = uuid::Uuid::new_v4().to_string();
    let throttled = concurrency < rows.len();
    let mut link = json!({"AssociationId":doc["AssociationId"],"ExecutionId":id,"AssociationVersion":doc["AssociationVersion"],"Throttled":throttled});
    let mut outputs = Vec::new();
    for mut row in rows {
        let target = doc["AutomationTargetParameterName"]
            .as_str()
            .and_then(|key| row[key][0].as_str())
            .or_else(|| row.as_object()?.values().next()?[0].as_str())
            .unwrap_or(&ctx.account)
            .to_owned();
        if let Some(common) = doc["Parameters"].as_object() {
            for (name, value) in common {
                row[name] = value.clone();
            }
        }
        request["Parameters"] = row;
        if validate_only {
            automation::prepare(db, ctx, &request, None)?;
            continue;
        }
        let mut output = json!({"ResourceId":target,"ResourceType":resource_type});
        if outputs.len() < concurrency {
            link["ResourceId"] = json!(target);
            let result = automation::start(
                db,
                ctx,
                &request,
                now,
                (throttled || inventory::valid_node(&target)).then_some(&link),
            )?;
            output["OutputSource"] = json!({"OutputSourceType":"Automation","OutputSourceId":result["AutomationExecutionId"]});
        } else {
            let prepared = automation::prepare(db, ctx, &request, None)?;
            output["_Request"] = request.clone();
            output["_Request"]["DocumentVersion"] = prepared["DocumentVersion"].clone();
            output["_Status"] = json!("Pending");
        }
        outputs.push(output);
    }
    if !validate_only {
        let mut run = json!({"AssociationId":doc["AssociationId"],"AssociationVersion":doc["AssociationVersion"],"ExecutionId":id,"CreatedTime":now,"_Targets":outputs});
        if throttled {
            run["_Next"] = json!(concurrency);
            run["_MaxErrors"] = json!(errors);
        }
        db.execute(
            "INSERT INTO ssm_association_runs VALUES(?1,?2,?3,?4,?5)",
            params![
                ctx.account,
                ctx.region,
                doc["AssociationId"].as_str(),
                id,
                run.to_string()
            ],
        )?;
    }
    Ok(())
}

fn put(db: &Connection, ctx: &Context, input: &Value, update: bool) -> Result<Value, Error> {
    for key in input
        .as_object()
        .ok_or_else(|| invalid("Expected association"))?
        .keys()
    {
        if input.get("InstanceId").is_some()
            && !matches!(key.as_str(), "InstanceId" | "Name" | "Parameters")
        {
            return Err(Error::new(
                "InvalidParameters",
                format!("{key} cannot be used with InstanceId"),
            ));
        }
        if !matches!(
            key.as_str(),
            "AssociationId"
                | "InstanceId"
                | "AssociationVersion"
                | "Name"
                | "DocumentVersion"
                | "Parameters"
                | "AssociationName"
                | "AutomationTargetParameterName"
                | "Targets"
                | "TargetMaps"
                | "ScheduleExpression"
                | "ApplyOnlyAtCronInterval"
                | "ScheduleOffset"
                | "MaxConcurrency"
                | "MaxErrors"
                | "SyncCompliance"
                | "ComplianceSeverity"
        ) {
            return Err(Error::unsupported(&format!("Automation association {key}")));
        }
    }
    if input
        .get("SyncCompliance")
        .is_some_and(|v| !matches!(v.as_str(), Some("AUTO" | "MANUAL")))
        || input
            .get("ComplianceSeverity")
            .is_some_and(|v| !compliance::SEVERITIES.iter().any(|s| v == *s))
    {
        return Err(Error::new(
            "InvalidParameters",
            "Invalid compliance settings",
        ));
    }
    let now = maintenance_windows::timestamp();
    let mut doc = input.clone();
    let (id, version, date) = if update {
        let id = required(input, "AssociationId")?;
        let old = load(db, ctx, id, None)?;
        if old.get("InstanceId").is_some() {
            return Err(Error::unsupported(
                "Updating legacy association configuration",
            ));
        }
        if input
            .get("AssociationVersion")
            .is_some_and(|v| v != "$LATEST" && *v != old["AssociationVersion"])
        {
            return Err(Error::new(
                "InvalidAssociationVersion",
                "Expected the latest association version",
            ));
        }
        let version = required(&old, "AssociationVersion")?
            .parse::<i64>()
            .unwrap()
            + 1;
        if version > 1000 {
            return Err(Error::new("AssociationVersionLimitExceeded", id));
        }
        (id.to_owned(), version, old["Date"].clone())
    } else {
        (uuid::Uuid::new_v4().to_string(), 1, json!(now))
    };
    required(input, "Name")?;
    doc["AssociationId"] = json!(id);
    doc["AssociationVersion"] = json!(version.to_string());
    doc["Date"] = date;
    doc["LastUpdateAssociationDate"] = json!(now);
    if doc.get("DocumentVersion").is_none() {
        doc["DocumentVersion"] = json!("$DEFAULT");
    }
    let due = next(&doc, now)?;
    if input.get("InstanceId").is_some() {
        nodes::create(db, ctx, input, &mut doc, now)?;
    } else {
        execute(db, ctx, &doc, now, doc["ApplyOnlyAtCronInterval"] == true).map_err(|e| {
            if e.code == "InvalidAutomationExecutionParametersException" {
                Error::new("InvalidParameters", e.message)
            } else {
                e
            }
        })?;
    }
    if update {
        compliance::clear(db, ctx, &id)?;
        db.execute("UPDATE ssm_associations SET due=NULL WHERE account=?1 AND region=?2 AND id=?3 AND due IS NOT NULL",params![ctx.account,ctx.region,id])?;
    }
    db.execute(
        "INSERT INTO ssm_associations VALUES(?1,?2,?3,?4,?5,?6)",
        params![ctx.account, ctx.region, id, version, doc.to_string(), due],
    )?;
    describe(db, ctx, doc)
}

pub(super) fn tick(
    tx: &mut rusqlite::Transaction<'_>,
    endpoint: &str,
    now: f64,
) -> Result<(), Error> {
    let rows=tx.prepare_cached("SELECT account,region,document FROM ssm_associations WHERE due<=?1 ORDER BY due LIMIT 16")?.query_map([now],|r|Ok((Context{account:r.get(0)?,region:r.get(1)?,endpoint:endpoint.into(),identity:None,access_key:String::new()},r.get::<_,String>(2)?)))?.collect::<Result<Vec<_>,_>>()?;
    for (ctx, raw) in rows {
        let doc: Value = serde_json::from_str(&raw)?;
        let due = next(&doc, now)?;
        let sp = tx.savepoint()?;
        match execute(&sp, &ctx, &doc, now, false) {
            Ok(()) => sp.commit()?,
            Err(e) => {
                sp.finish()?;
                let id = uuid::Uuid::new_v4().to_string();
                let run = json!({"AssociationId":doc["AssociationId"],"AssociationVersion":doc["AssociationVersion"],"ExecutionId":id,"CreatedTime":now,"_Failure":e.message});
                tx.execute(
                    "INSERT INTO ssm_association_runs VALUES(?1,?2,?3,?4,?5)",
                    params![
                        ctx.account,
                        ctx.region,
                        doc["AssociationId"].as_str(),
                        id,
                        run.to_string()
                    ],
                )?;
            }
        }
        tx.execute("UPDATE ssm_associations SET due=?1 WHERE account=?2 AND region=?3 AND id=?4 AND version=?5",params![due,ctx.account,ctx.region,doc["AssociationId"].as_str(),doc["AssociationVersion"].as_str()])?;
    }
    Ok(())
}

fn list(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let versions = action == "ListAssociationVersions";
    let mut values = Vec::new();
    if versions {
        let id = required(input, "AssociationId")?;
        load(db, ctx, id, None)?;
        let mut stmt=db.prepare("SELECT document FROM ssm_associations WHERE account=?1 AND region=?2 AND id=?3 ORDER BY version DESC")?;
        for raw in stmt.query_map(params![ctx.account, ctx.region, id], |r| {
            r.get::<_, String>(0)
        })? {
            let mut doc: Value = serde_json::from_str(&raw?)?;
            doc["CreatedDate"] = doc["LastUpdateAssociationDate"].clone();
            doc.as_object_mut().unwrap().retain(|k, _| {
                !matches!(
                    k.as_str(),
                    "LastUpdateAssociationDate"
                        | "Date"
                        | "AutomationTargetParameterName"
                        | "Status"
                        | "InstanceId"
                        | "LastExecutionDate"
                        | "LastSuccessfulExecutionDate"
                )
            });
            values.push(doc);
        }
    } else {
        let filters = input["AssociationFilterList"]
            .as_array()
            .into_iter()
            .flatten();
        let instance = filters
            .clone()
            .find(|f| f["key"] == "InstanceId")
            .map(|f| required(f, "value"))
            .transpose()?;
        for association in nodes::current(db, ctx, instance)? {
            let mut doc = describe(db, ctx, association)?;
            doc.as_object_mut().unwrap().retain(|k, _| {
                matches!(
                    k.as_str(),
                    "Name"
                        | "InstanceId"
                        | "AssociationId"
                        | "AssociationVersion"
                        | "DocumentVersion"
                        | "Targets"
                        | "LastExecutionDate"
                        | "Overview"
                        | "ScheduleExpression"
                        | "AssociationName"
                        | "ScheduleOffset"
                        | "TargetMaps"
                )
            });
            values.push(doc);
        }
        for filter in filters {
            let key = required(filter, "key")?;
            let value = required(filter, "value")?;
            match key {
                "InstanceId" => continue,
                "Name" | "AssociationId" | "AssociationName" => values.retain(|v| v[key] == value),
                "AssociationStatusName" => values.retain(|v| v["Overview"]["Status"] == value),
                "LastExecutedBefore" | "LastExecutedAfter" => {
                    let time = chrono::DateTime::parse_from_rfc3339(value)
                        .map_err(|_| invalid("Expected timestamp"))?
                        .timestamp_millis() as f64
                        / 1000.;
                    values.retain(|v| {
                        v["LastExecutionDate"].as_f64().is_some_and(|d| {
                            if key == "LastExecutedBefore" {
                                d < time
                            } else {
                                d > time
                            }
                        })
                    });
                }
                _ => return Err(Error::unsupported("Association filter")),
            }
        }
    }
    let mut result = page(ctx, action, input, values, 50)?;
    let values = result
        .as_object_mut()
        .unwrap()
        .remove("Parameters")
        .unwrap();
    result[if versions {
        "AssociationVersions"
    } else {
        "Associations"
    }] = values;
    Ok(result)
}

pub(super) fn handle(
    tx: &mut rusqlite::Transaction<'_>,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "DescribeEffectiveInstanceAssociations" | "DescribeInstanceAssociationsStatus" => {
            return nodes::list(tx, ctx, action, input);
        }
        "UpdateAssociationStatus" => return nodes::report(tx, ctx, input),
        "ListAssociations" | "ListAssociationVersions" => return list(tx, ctx, action, input),
        "CreateAssociation" | "UpdateAssociation" => {
            return Ok(
                json!({"AssociationDescription":put(tx,ctx,input,action=="UpdateAssociation")?}),
            );
        }
        "CreateAssociationBatch" => {
            if input.get("AssociationDispatchAssumeRole").is_some() {
                return Err(Error::unsupported("AssociationDispatchAssumeRole"));
            }
            let mut success = Vec::new();
            let mut failed = Vec::new();
            for entry in input["Entries"]
                .as_array()
                .filter(|v| !v.is_empty())
                .ok_or_else(|| invalid("Expected entries"))?
            {
                let sp = tx.savepoint()?;
                match put(&sp, ctx, entry, false) {
                    Ok(doc) => {
                        sp.commit()?;
                        success.push(doc);
                    }
                    Err(e) => {
                        sp.finish()?;
                        failed.push(json!({"Entry":entry,"Message":format!("{}: {}",e.code,e.message),"Fault":"Client"}));
                    }
                }
            }
            return Ok(json!({"Successful":success,"Failed":failed}));
        }
        "StartAssociationsOnce" => {
            let now = maintenance_windows::timestamp();
            for id in names(input, "AssociationIds", 10)? {
                execute(tx, ctx, &load(tx, ctx, &id, None)?, now, false)?;
            }
            return Ok(json!({}));
        }
        _ => {}
    }
    let doc = if matches!(action, "DescribeAssociation" | "DeleteAssociation")
        && (input.get("InstanceId").is_some() || input.get("Name").is_some())
    {
        if input.get("AssociationId").is_some() {
            return Err(invalid(
                "Specify either AssociationId or Name and InstanceId",
            ));
        }
        nodes::find(tx, ctx, input)?
    } else {
        load(
            tx,
            ctx,
            required(input, "AssociationId")?,
            input["AssociationVersion"].as_str(),
        )?
    };
    let id = required(&doc, "AssociationId")?;
    match action {
        "DescribeAssociation" => Ok(json!({"AssociationDescription":describe(tx,ctx,doc)?})),
        "DeleteAssociation" => {
            compliance::clear(tx, ctx, id)?;
            tx.execute("DELETE FROM ssm_association_runs WHERE account=?1 AND region=?2 AND association=?3",params![ctx.account,ctx.region,id])?;
            tx.execute(
                "DELETE FROM ssm_associations WHERE account=?1 AND region=?2 AND id=?3",
                params![ctx.account, ctx.region, id],
            )?;
            Ok(json!({}))
        }
        _ => history::handle(tx, ctx, action, input),
    }
}
