use super::*;

fn lookup(db: &Connection, ctx: &Context, input: &Value) -> Result<Option<Value>, Error> {
    let instance = inventory::node(input)?;
    let name = required(input, "Name")?;
    let raw: Option<String> = db
        .query_row(
            "SELECT document FROM ssm_associations WHERE account=?1 AND region=?2
         AND json_extract(document,'$.InstanceId')=?3 AND json_extract(document,'$.Name')=?4",
            params![ctx.account, ctx.region, instance, name],
            |r| r.get(0),
        )
        .optional()?;
    raw.map(|s| serde_json::from_str(&s).map_err(Error::from))
        .transpose()
}

pub(super) fn find(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    lookup(db, ctx, input)?.ok_or_else(|| {
        Error::new(
            "AssociationDoesNotExist",
            "No association for this document and instance",
        )
    })
}

fn node(db: &Connection, ctx: &Context, id: &str) -> Result<Value, Error> {
    instances::selected(db, ctx, Some(id))?
        .remove(id)
        .ok_or_else(|| Error::new("InvalidInstanceId", "No inventory for managed node"))
}

pub(super) fn create(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    doc: &mut Value,
    now: f64,
) -> Result<(), Error> {
    let instance = inventory::node(input)?;
    node(db, ctx, instance)?;
    if lookup(db, ctx, input)?.is_some() {
        return Err(Error::new(
            "AssociationAlreadyExists",
            "Document already associated with managed node",
        ));
    }
    let info = documents::handle(db, ctx, "DescribeDocument", &json!({"Name":doc["Name"]}))?;
    let version = &info["Document"];
    if version["DocumentType"] != "Command" || version["SchemaVersion"] != "1.2" {
        return Err(Error::new(
            "InvalidParameters",
            "InstanceId requires a schema 1.2 Command document",
        ));
    }
    let content = documents::handle(
        db,
        ctx,
        "GetDocument",
        &json!({"Name":doc["Name"],"DocumentFormat":"JSON"}),
    )?;
    let book: Value = serde_json::from_str(required(&content, "Content")?)?;
    automation::parameters(&book, input.get("Parameters"), None)
        .map_err(|e| Error::new("InvalidParameters", e.message))?;
    doc["DocumentVersion"] = version["DocumentVersion"].clone();
    doc["Status"] = json!({"Name":"Pending","Date":now,"Message":"Awaiting managed node status"});
    Ok(())
}

pub(super) fn report(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let mut doc = find(db, ctx, input)?;
    let status = &input["AssociationStatus"];
    let state = required(status, "Name")?;
    if !matches!(state, "Pending" | "Success" | "Failed")
        || !status["Date"].is_number()
        || required(status, "Message")?.chars().count() > 1024
        || status
            .get("AdditionalInfo")
            .is_some_and(|v| v.as_str().is_none_or(|s| s.chars().count() > 1024))
    {
        return Err(invalid("Invalid association status"));
    }
    if doc["Status"]["Name"] == state {
        return Err(Error::new(
            "StatusUnchanged",
            "Association already has this status",
        ));
    }
    if state != "Pending" {
        compliance::record(
            db,
            ctx,
            &doc,
            required(&doc, "InstanceId")?,
            state == "Success",
            &status["Date"],
            &doc["DocumentVersion"],
        )?;
    }
    doc["Status"] = status.clone();
    doc["LastExecutionDate"] = status["Date"].clone();
    if state == "Success" {
        doc["LastSuccessfulExecutionDate"] = status["Date"].clone();
    }
    db.execute("UPDATE ssm_associations SET document=?4 WHERE account=?1 AND region=?2 AND id=?3 AND version=1",
        params![ctx.account,ctx.region,doc["AssociationId"].as_str(),doc.to_string()])?;
    Ok(json!({"AssociationDescription":describe(db,ctx,doc)?}))
}

fn status(db: &Connection, ctx: &Context, doc: &Value, id: &str) -> Result<Value, Error> {
    let target = if doc.get("Status").is_none() {
        match latest_run(db, ctx, doc)? {
            Some(run) => history::targets(db, ctx, &run, Some(id))?
                .into_iter()
                .next(),
            None => None,
        }
    } else {
        None
    };
    Ok(node_status(doc, id, target.as_ref()))
}

fn node_status(doc: &Value, id: &str, target: Option<&Value>) -> Value {
    let mut result = json!({"InstanceId":id,"Status":"Pending"});
    for key in [
        "AssociationId",
        "AssociationVersion",
        "Name",
        "AssociationName",
        "DocumentVersion",
    ] {
        if let Some(v) = doc.get(key) {
            result[key] = v.clone();
        }
    }
    if let Some(report) = doc.get("Status") {
        result["Status"] = report["Name"].clone();
        result["DetailedStatus"] = report["Name"].clone();
        result["ExecutionSummary"] = report["Message"].clone();
        if let Some(date) = doc.get("LastExecutionDate") {
            result["ExecutionDate"] = date.clone();
        }
    } else if let Some(target) = target {
        result["Status"] = target["Status"].clone();
        result["DetailedStatus"] = target["DetailedStatus"].clone();
        result["ExecutionDate"] = target["LastExecutionDate"].clone();
    }
    result
}

fn target_type(db: &Connection, ctx: &Context, doc: &Value) -> Result<Value, Error> {
    if doc.get("InstanceId").is_some() || doc["Targets"].as_array().is_none() {
        return Ok(Value::Null);
    }
    let info = documents::handle(
        db,
        ctx,
        "DescribeDocument",
        &json!({"Name":doc["Name"],"DocumentVersion":doc["DocumentVersion"]}),
    )?;
    Ok(info["Document"]["TargetType"].clone())
}

fn selects(doc: &Value, node: &Value) -> bool {
    doc["InstanceId"] == node["InstanceId"]
        || doc["Targets"]
            .as_array()
            .is_some_and(|selectors| automation::matches_node(selectors, node))
}

fn matches_type(doc: &Value, kind: &Value, node: &Value) -> bool {
    if doc["InstanceId"] == node["InstanceId"] {
        return true;
    }
    match kind.as_str() {
        Some("/AWS::EC2::Instance") => node["ResourceType"] == "EC2Instance",
        Some("/AWS::SSM::ManagedInstance") => true,
        _ => false,
    }
}

pub(in crate::ssm) fn enrich(
    db: &Connection,
    ctx: &Context,
    nodes: &mut BTreeMap<String, Value>,
) -> Result<(), Error> {
    if nodes.is_empty() {
        return Ok(());
    }
    for doc in current(db, ctx, None)? {
        let selected: Vec<_> = if let Some(id) = doc["InstanceId"].as_str() {
            nodes.get_mut(id).into_iter().collect()
        } else {
            nodes
                .values_mut()
                .filter(|node| selects(&doc, node))
                .collect()
        };
        if selected.is_empty() {
            continue;
        }
        let kind = target_type(db, ctx, &doc)?;
        let run = if doc.get("Status").is_none() {
            latest_run(db, ctx, &doc)?
        } else {
            None
        };
        let targets: BTreeMap<String, Value> = match run {
            Some(run) => history::targets(db, ctx, &run, None)?
                .into_iter()
                .map(|target| Ok((required(&target, "ResourceId")?.to_owned(), target)))
                .collect::<Result<_, Error>>()?,
            None => BTreeMap::new(),
        };
        for node in selected {
            let id = required(node, "InstanceId")?.to_owned();
            if !matches_type(&doc, &kind, node) {
                continue;
            }
            let status = node_status(&doc, &id, targets.get(&id));
            let state = required(&status, "Status")?;
            if node.get("AssociationOverview").is_none() {
                node["AssociationOverview"] =
                    json!({"InstanceAssociationStatusAggregatedCount":{}});
                node["_Documents"] = json!([]);
            }
            let counts =
                &mut node["AssociationOverview"]["InstanceAssociationStatusAggregatedCount"];
            counts[state] = json!(counts[state].as_u64().unwrap_or(0) + 1);
            let documents = node["_Documents"].as_array_mut().unwrap();
            if !documents.contains(&doc["Name"]) {
                documents.push(doc["Name"].clone());
            }
            for (key, date) in [
                ("LastAssociationExecutionDate", &status["ExecutionDate"]),
                (
                    "LastSuccessfulAssociationExecutionDate",
                    if state == "Success" {
                        &status["ExecutionDate"]
                    } else if doc["InstanceId"] == id {
                        &doc["LastSuccessfulExecutionDate"]
                    } else {
                        &Value::Null
                    },
                ),
            ] {
                if let Some(date) = date.as_f64()
                    && node[key].as_f64().is_none_or(|old| date > old)
                {
                    node[key] = json!(date);
                }
            }
        }
    }
    for node in nodes.values_mut() {
        let Some(counts) =
            node["AssociationOverview"]["InstanceAssociationStatusAggregatedCount"].as_object()
        else {
            continue;
        };
        let status = if counts.contains_key("InProgress") {
            "InProgress"
        } else if counts.contains_key("Pending") {
            if counts.len() == 1 {
                "Pending"
            } else {
                "InProgress"
            }
        } else if counts.contains_key("Failed") || counts.contains_key("Skipped") {
            "Failed"
        } else {
            "Success"
        };
        node["AssociationStatus"] = json!(status);
        node["AssociationOverview"]["DetailedStatus"] = json!(status);
    }
    Ok(())
}

pub(super) fn current(
    db: &Connection,
    ctx: &Context,
    instance: Option<&str>,
) -> Result<Vec<Value>, Error> {
    let node = instance.map(|id| node(db, ctx, id)).transpose()?;
    let mut values = Vec::new();
    let mut stmt=db.prepare("SELECT document,max(version) FROM ssm_associations WHERE account=?1 AND region=?2 GROUP BY id ORDER BY id")?;
    for raw in stmt.query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))? {
        let doc: Value = serde_json::from_str(&raw?)?;
        if let Some(node) = node.as_ref()
            && (!selects(&doc, node) || !matches_type(&doc, &target_type(db, ctx, &doc)?, node))
        {
            continue;
        }
        values.push(doc);
    }
    Ok(values)
}

pub(super) fn list(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let id = inventory::node(input)?;
    let effective = action == "DescribeEffectiveInstanceAssociations";
    let values = current(db, ctx, Some(id))?;
    let mut result = page(ctx, action, input, values, if effective { 5 } else { 50 })?;
    let mut values = result
        .as_object_mut()
        .unwrap()
        .remove("Parameters")
        .unwrap();
    for doc in values.as_array_mut().unwrap() {
        *doc = if effective {
            let content = documents::handle(
                db,
                ctx,
                "GetDocument",
                &json!({"Name":doc["Name"],"DocumentVersion":doc["DocumentVersion"],"DocumentFormat":"JSON"}),
            )?;
            json!({"AssociationId":doc["AssociationId"],"AssociationVersion":doc["AssociationVersion"],"InstanceId":id,"Content":content["Content"]})
        } else {
            status(db, ctx, doc, id)?
        };
    }
    result[if effective {
        "Associations"
    } else {
        "InstanceAssociationStatusInfos"
    }] = values;
    Ok(result)
}
