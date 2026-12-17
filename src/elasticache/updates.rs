//! Local maintenance lifecycle scenarios; these do not install engine binaries.
use super::*;
use chrono::{DateTime, SecondsFormat, Utc};

const STATES: &[&str] = &[
    "not-applied",
    "waiting-to-start",
    "in-progress",
    "stopping",
    "stopped",
    "complete",
    "scheduling",
    "scheduled",
    "not-applicable",
];
fn clock() -> f64 {
    Utc::now().timestamp_millis() as f64 / 1000.0
}
fn date() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true)
}
fn selection(
    input: &Value,
    key: &str,
    max: usize,
    allowed: Option<&[&str]>,
) -> Result<Vec<String>, Error> {
    let values = members(input, key)?
        .into_values()
        .map(|item| required(&item, "Value").map(str::to_owned))
        .collect::<Result<Vec<_>, _>>()?;
    if values.len() > max
        || values.iter().collect::<BTreeSet<_>>().len() != values.len()
        || allowed.is_some_and(|allowed| {
            values
                .iter()
                .any(|value| !allowed.contains(&value.as_str()))
        })
    {
        return Err(invalid(format!("Invalid {key}")));
    }
    Ok(values)
}
fn timestamp(value: &str) -> Result<f64, Error> {
    DateTime::parse_from_rfc3339(value)
        .map(|time| time.timestamp_millis() as f64 / 1000.0)
        .or_else(|_| value.parse::<f64>())
        .ok()
        .filter(|time| time.is_finite())
        .ok_or_else(|| invalid("Invalid service update timestamp"))
}
fn update_name(engine: &str) -> String {
    format!("aws-emulated-{engine}-maintenance-1")
}
fn catalog(db: &Connection, ctx: &Context) -> Result<Vec<Value>, Error> {
    for engine in ["redis", "valkey", "memcached"] {
        let name = update_name(engine);
        match load(db, ctx, "serviceupdate", &name) {
            Ok(_) => continue,
            Err(error) if error.status == StatusCode::NOT_FOUND => {}
            Err(error) => return Err(error),
        }
        {
            let release = Utc::now();
            let doc = json!({"ServiceUpdateName":name,"Engine":engine,"ServiceUpdateReleaseDate":release.to_rfc3339(),
                "ServiceUpdateEndDate":(release+chrono::Duration::days(365)).to_rfc3339(),
                "ServiceUpdateRecommendedApplyByDate":(release+chrono::Duration::days(30)).to_rfc3339(),
                "ServiceUpdateSeverity":"low","ServiceUpdateStatus":"available","ServiceUpdateType":"security-update",
                "ServiceUpdateDescription":"Local maintenance lifecycle scenario; does not install patches or change engine binaries or versions.",
                "AutoUpdateAfterRecommendedApplyByDate":false,"EstimatedUpdateTime":"a few seconds"});
            save(db, ctx, "serviceupdate", &name, &doc)?;
        }
    }
    list(db, ctx, "serviceupdate")
}
fn resource_field(kind: &str) -> &'static str {
    if kind == "cluster" {
        "CacheClusterId"
    } else {
        "ReplicationGroupId"
    }
}
fn action_key(kind: &str, name: &str, update: &str) -> String {
    format!("{update}/{kind}/{name}")
}
fn applicable(resource: &Value, kind: &str) -> bool {
    resource["Local"].get("Serverless").is_none()
        && (kind != "cluster" || resource.get("ReplicationGroupId").is_none())
}
fn nodes(resource: &Value, kind: &str) -> usize {
    if kind == "cluster" {
        resource["CacheNodes"].as_array().map_or(0, Vec::len)
    } else {
        resource["NodeGroups"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|group| group["NodeGroupMembers"].as_array().map_or(0, Vec::len))
            .sum()
    }
}
fn identity(resource: &Value, kind: &str) -> Value {
    if kind == "cluster" {
        resource["Local"]["Id"].clone()
    } else {
        resource["ReplicationGroupCreateTime"].clone()
    }
}
fn action(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    resource: &Value,
    update: &Value,
) -> Result<Value, Error> {
    let name = required(resource, resource_field(kind))?;
    let key = action_key(kind, name, required(update, "ServiceUpdateName")?);
    match load(db, ctx, "updateaction", &key) {
        Ok(doc) if doc["Local"]["ResourceId"] == identity(resource, kind) => return Ok(doc),
        Ok(_) => {}
        Err(error) if error.status == StatusCode::NOT_FOUND => {}
        Err(error) => return Err(error),
    }
    let mut doc = json!({resource_field(kind):name,"UpdateActionAvailableDate":date(),"UpdateActionStatus":"not-applied",
        "UpdateActionStatusModifiedDate":date(),"SlaMet":"n/a","NodesUpdated":format!("0/{}",nodes(resource,kind)),
        "Local":{"Kind":kind,"ResourceId":identity(resource,kind),"Next":0}});
    for field in [
        "ServiceUpdateName",
        "ServiceUpdateReleaseDate",
        "ServiceUpdateSeverity",
        "ServiceUpdateStatus",
        "ServiceUpdateRecommendedApplyByDate",
        "ServiceUpdateType",
        "EstimatedUpdateTime",
        "Engine",
    ] {
        doc[field] = update[field].clone();
    }
    save(db, ctx, "updateaction", &key, &doc)?;
    Ok(doc)
}
fn transition(doc: &mut Value, status: &str) {
    doc["UpdateActionStatus"] = json!(status);
    doc["UpdateActionStatusModifiedDate"] = json!(date());
    doc["Local"]["Next"] = json!(clock() + 1.0);
    if status == "in-progress" {
        doc["Local"]["Started"] = json!(date());
    }
    if status == "complete" {
        doc["Local"]["Ended"] = json!(date());
    }
}
fn node_status(doc: &Value, mut node: Value) -> Value {
    node["NodeUpdateStatus"] = doc["UpdateActionStatus"].clone();
    node["NodeUpdateStatusModifiedDate"] = doc["UpdateActionStatusModifiedDate"].clone();
    for (source, target) in [
        ("Initiated", "NodeUpdateInitiatedDate"),
        ("Started", "NodeUpdateStartDate"),
        ("Ended", "NodeUpdateEndDate"),
    ] {
        if let Some(value) = doc["Local"].get(source) {
            node[target] = value.clone();
        }
    }
    if doc["Local"].get("Initiated").is_some() {
        node["NodeUpdateInitiatedBy"] = json!("customer");
    }
    node
}
fn visible(mut doc: Value, resource: &Value, kind: &str, show: bool) -> Value {
    let count = nodes(resource, kind);
    doc["NodesUpdated"] = json!(format!(
        "{}/{}",
        if doc["UpdateActionStatus"] == "complete" {
            count
        } else {
            0
        },
        count
    ));
    if show {
        if kind == "cluster" {
            doc["CacheNodeUpdateStatus"] = json!(
                resource["CacheNodes"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(|node| node_status(&doc, json!({"CacheNodeId":node["CacheNodeId"]})))
                    .collect::<Vec<_>>()
            );
        } else {
            doc["NodeGroupUpdateStatus"]=json!(resource["NodeGroups"].as_array().into_iter().flatten().map(|group|json!({"NodeGroupId":group["NodeGroupId"],"NodeGroupMemberUpdateStatus":group["NodeGroupMembers"].as_array().into_iter().flatten().map(|node|node_status(&doc,json!({"CacheClusterId":node["CacheClusterId"],"CacheNodeId":node["CacheNodeId"]}))).collect::<Vec<_>>()})).collect::<Vec<_>>());
        }
    }
    public(doc)
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    operation: &str,
    input: &Value,
) -> Result<Value, Error> {
    let updates = catalog(db, ctx)?;
    let requested = text(input, "ServiceUpdateName");
    let selected = updates
        .iter()
        .find(|update| update["ServiceUpdateName"] == requested.unwrap_or_default());
    if requested.is_some() && selected.is_none() && operation != "DescribeUpdateActions" {
        let mut error = Error::new(
            "ServiceUpdateNotFoundFault",
            "Service update does not exist",
        );
        error.status = StatusCode::NOT_FOUND;
        return Err(error);
    }
    let statuses = selection(
        input,
        "ServiceUpdateStatus",
        3,
        Some(&["available", "cancelled", "expired"]),
    )?;
    if operation == "DescribeServiceUpdates" {
        return page(
            ctx,
            operation,
            input,
            "ServiceUpdates",
            updates
                .into_iter()
                .filter(|update| {
                    requested.is_none_or(|name| update["ServiceUpdateName"] == name)
                        && (statuses.is_empty()
                            || statuses
                                .iter()
                                .any(|status| update["ServiceUpdateStatus"] == *status))
                })
                .collect(),
        );
    }
    let groups = selection(input, "ReplicationGroupIds", 20, None)?;
    let clusters = selection(input, "CacheClusterIds", 20, None)?;
    if operation.starts_with("Batch") {
        required(input, "ServiceUpdateName")?;
        let update = selected.ok_or_else(|| invalid("ServiceUpdateName is required"))?;
        if groups.is_empty() && clusters.is_empty() {
            return Err(invalid("Specify replication groups or cache clusters"));
        }
        let mut processed = Vec::new();
        let mut unprocessed = Vec::new();
        for (kind, names) in [("replicationgroup", groups), ("cluster", clusters)] {
            for name in names {
                let result = (|| {
                    let resource = load(db, ctx, kind, &name)?;
                    if !applicable(&resource, kind) {
                        return Err(invalid(
                            "Use the owning replication group or serverless API",
                        ));
                    }
                    if update["ServiceUpdateStatus"] != "available" {
                        return Err(invalid("Service update is not available"));
                    }
                    if resource["Engine"] != update["Engine"] {
                        return Err(invalid("Service update does not apply to this engine"));
                    }
                    let state = if kind == "cluster" {
                        "CacheClusterStatus"
                    } else {
                        "Status"
                    };
                    if resource[state] != "available" {
                        return Err(Error::new(
                            if kind == "cluster" {
                                "InvalidCacheClusterState"
                            } else {
                                "InvalidReplicationGroupState"
                            },
                            "Resource must be available",
                        ));
                    }
                    let mut doc = action(db, ctx, kind, &resource, update)?;
                    let status = required(&doc, "UpdateActionStatus")?;
                    if operation == "BatchApplyUpdateAction" {
                        if matches!(status, "not-applied" | "stopped") {
                            doc["Local"].as_object_mut().unwrap().remove("Started");
                            doc["Local"].as_object_mut().unwrap().remove("Ended");
                            transition(&mut doc, "waiting-to-start");
                            doc["Local"]["Initiated"] = json!(date());
                        } else if !matches!(status, "waiting-to-start" | "in-progress" | "complete")
                        {
                            return Err(invalid("Update cannot be applied in its current state"));
                        }
                    } else if matches!(
                        status,
                        "waiting-to-start" | "in-progress" | "scheduling" | "scheduled"
                    ) {
                        transition(&mut doc, "stopping");
                    } else if !matches!(status, "stopping" | "stopped") {
                        return Err(invalid("Update is not running"));
                    }
                    save(
                        db,
                        ctx,
                        "updateaction",
                        &action_key(kind, &name, required(update, "ServiceUpdateName")?),
                        &doc,
                    )?;
                    Ok(doc["UpdateActionStatus"].clone())
                })();
                let mut result_doc =
                    json!({resource_field(kind):name,"ServiceUpdateName":requested});
                match result {
                    Ok(status) => {
                        result_doc["UpdateActionStatus"] = status;
                        processed.push(result_doc);
                    }
                    Err(error) => {
                        result_doc["ErrorType"] = json!(error.code);
                        result_doc["ErrorMessage"] = json!(error.message);
                        unprocessed.push(result_doc);
                    }
                }
            }
        }
        return Ok(
            json!({"ProcessedUpdateActions":processed,"UnprocessedUpdateActions":unprocessed}),
        );
    }
    let action_status = selection(input, "UpdateActionStatus", 9, Some(STATES))?;
    let engine = text(input, "Engine");
    if engine.is_some_and(|engine| !matches!(engine, "redis" | "valkey" | "memcached")) {
        return Err(invalid("Invalid Engine"));
    }
    let from = text(input, "ServiceUpdateTimeRange.StartTime")
        .map(timestamp)
        .transpose()?;
    let to = text(input, "ServiceUpdateTimeRange.EndTime")
        .map(timestamp)
        .transpose()?;
    if from.zip(to).is_some_and(|(from, to)| from > to) {
        return Err(invalid("Invalid ServiceUpdateTimeRange"));
    }
    let show = boolean(input, "ShowNodeLevelUpdateStatus", false)?;
    let mut result = Vec::new();
    let has_ids = !groups.is_empty() || !clusters.is_empty();
    for (kind, names) in [("replicationgroup", groups), ("cluster", clusters)] {
        if has_ids && names.is_empty() {
            continue;
        }
        for resource in list(db, ctx, kind)? {
            if !applicable(&resource, kind) {
                continue;
            }
            let name = required(&resource, resource_field(kind))?;
            if !names.is_empty() && !names.iter().any(|value| value == name) {
                continue;
            }
            for update in &updates {
                if resource["Engine"] != update["Engine"]
                    || requested.is_some_and(|name| update["ServiceUpdateName"] != name)
                    || engine.is_some_and(|engine| update["Engine"] != engine)
                    || !statuses.is_empty()
                        && !statuses
                            .iter()
                            .any(|status| update["ServiceUpdateStatus"] == *status)
                {
                    continue;
                }
                let release = timestamp(required(update, "ServiceUpdateReleaseDate")?)?;
                if from.is_some_and(|from| release < from) || to.is_some_and(|to| release > to) {
                    continue;
                }
                let doc = action(db, ctx, kind, &resource, update)?;
                if !action_status.is_empty()
                    && !action_status
                        .iter()
                        .any(|status| doc["UpdateActionStatus"] == *status)
                {
                    continue;
                }
                result.push(visible(doc, &resource, kind, show));
            }
        }
    }
    page(ctx, operation, input, "UpdateActions", result)
}

pub(super) fn tick(store: &Store) -> Result<(), Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let rows = {
        let mut stmt=tx.prepare("SELECT account,region,name,document FROM elasticache_resources WHERE kind='updateaction' AND json_extract(document,'$.UpdateActionStatus') IN ('waiting-to-start','in-progress','stopping') AND json_extract(document,'$.Local.Next')<=?1 ORDER BY json_extract(document,'$.Local.Next'),name LIMIT 100")?;
        stmt.query_map([clock()], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for (account, region, key, raw) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let mut doc: Value = serde_json::from_str(&raw)?;
        let kind = required(&doc["Local"], "Kind")?.to_owned();
        let resource = load(&tx, &ctx, &kind, required(&doc, resource_field(&kind))?);
        let resource = match resource {
            Ok(resource) => Some(resource),
            Err(error) if error.status == StatusCode::NOT_FOUND => None,
            Err(error) => return Err(error),
        };
        if let Some(resource) = resource
            && identity(&resource, &kind) == doc["Local"]["ResourceId"]
        {
            let status = required(&doc, "UpdateActionStatus")?;
            if status == "stopping" {
                transition(&mut doc, "stopped");
            } else if resource[if kind == "cluster" {
                "CacheClusterStatus"
            } else {
                "Status"
            }] == "available"
            {
                let next = if status == "waiting-to-start" {
                    "in-progress"
                } else {
                    "complete"
                };
                transition(&mut doc, next);
                if next == "complete" {
                    let count = nodes(&resource, &kind);
                    doc["NodesUpdated"] = json!(format!("{count}/{count}"));
                    doc["SlaMet"] = json!("yes");
                }
            } else {
                doc["Local"]["Next"] = json!(clock() + 1.0);
            }
        } else {
            transition(&mut doc, "not-applicable");
        }
        save(&tx, &ctx, "updateaction", &key, &doc)?;
    }
    tx.commit()?;
    Ok(())
}
