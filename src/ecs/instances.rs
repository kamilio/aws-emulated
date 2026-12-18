//! Synthetic container-instance control plane; does not register or provision hosts.
use super::*;
mod attributes;
mod updates;
pub(super) use updates::advance;
fn missing() -> Error {
    Error::new("ClientException", "Container instance not found")
}
fn scoped(db: &Connection, ctx: &Context, input: &Value) -> Result<String, Error> {
    let cluster = cluster(db, ctx, input["cluster"].as_str().unwrap_or("default"))?;
    if cluster["status"] != "ACTIVE" {
        return Err(missing_cluster());
    }
    Ok(required(&cluster, "clusterArn")?.to_owned())
}
pub(super) fn resource(db: &Connection, ctx: &Context, reference: &str) -> Result<Value, Error> {
    let raw:Option<String>=db.query_row("SELECT document FROM ecs_container_instances WHERE account=?1 AND region=?2 AND arn=?3",params![ctx.account,ctx.region,reference],|r|r.get(0)).optional()?;
    serde_json::from_str(&raw.ok_or_else(missing)?).map_err(Into::into)
}
fn load(
    db: &Connection,
    ctx: &Context,
    cluster: &str,
    reference: &str,
) -> Result<Option<Value>, Error> {
    let target = if reference.starts_with("arn:") {
        reference.to_owned()
    } else {
        arn(
            ctx,
            "container-instance",
            &format!("{}/{}", cluster.rsplit('/').next().unwrap(), reference),
        )
    };
    let raw:Option<String>=db.query_row("SELECT document FROM ecs_container_instances WHERE account=?1 AND region=?2 AND cluster=?3 AND arn=?4",params![ctx.account,ctx.region,cluster,target],|r|r.get(0)).optional()?;
    let Some(raw) = raw else { return Ok(None) };
    let mut doc: Value = serde_json::from_str(&raw)?;
    let (running, pending): (i64, i64) = if doc["status"] == "INACTIVE" {
        (0, 0)
    } else {
        db.query_row("SELECT COALESCE(sum(json_extract(document,'$.lastStatus')='RUNNING'),0),COALESCE(sum(json_extract(document,'$.lastStatus') IN ('PENDING','PROVISIONING','ACTIVATING')),0) FROM ecs_tasks WHERE account=?1 AND region=?2 AND cluster=?3 AND json_extract(document,'$.containerInstanceArn')=?4",params![ctx.account,ctx.region,cluster,target],|r|Ok((r.get(0)?,r.get(1)?)))?
    };
    doc["runningTasksCount"] = json!(running);
    doc["pendingTasksCount"] = json!(pending);
    Ok(Some(doc))
}
pub(super) fn save(db: &Connection, ctx: &Context, doc: &Value) -> Result<(), Error> {
    db.execute(
        "UPDATE ecs_container_instances SET document=?4 WHERE account=?1 AND region=?2 AND arn=?3",
        params![
            ctx.account,
            ctx.region,
            required(doc, "containerInstanceArn")?,
            doc.to_string()
        ],
    )?;
    Ok(())
}
fn rows(
    db: &Connection,
    ctx: &Context,
    cluster: &str,
    with_counts: bool,
) -> Result<Vec<Value>, Error> {
    let mut stmt=db.prepare("SELECT document FROM ecs_container_instances WHERE account=?1 AND region=?2 AND cluster=?3 ORDER BY arn")?;
    let mut docs = stmt
        .query_map(params![ctx.account, ctx.region, cluster], |r| {
            r.get::<_, String>(0)
        })?
        .map(|r| Ok(serde_json::from_str::<Value>(&r?)?))
        .collect::<Result<Vec<_>, Error>>()?;
    if with_counts {
        let mut stmt=db.prepare("SELECT json_extract(document,'$.containerInstanceArn'),COALESCE(sum(json_extract(document,'$.lastStatus')='RUNNING'),0),COALESCE(sum(json_extract(document,'$.lastStatus') IN ('PENDING','PROVISIONING','ACTIVATING')),0) FROM ecs_tasks WHERE account=?1 AND region=?2 AND cluster=?3 AND json_extract(document,'$.containerInstanceArn') IS NOT NULL GROUP BY json_extract(document,'$.containerInstanceArn')")?;
        let counts = stmt
            .query_map(params![ctx.account, ctx.region, cluster], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    (r.get::<_, i64>(1)?, r.get::<_, i64>(2)?),
                ))
            })?
            .collect::<Result<std::collections::BTreeMap<_, _>, _>>()?;
        for doc in &mut docs {
            let (running, pending) = counts
                .get(required(doc, "containerInstanceArn")?)
                .copied()
                .unwrap_or((0, 0));
            doc["runningTasksCount"] = json!(running);
            doc["pendingTasksCount"] = json!(pending);
        }
    }
    Ok(docs)
}
fn resources(input: &Value) -> Result<Value, Error> {
    let values = input
        .as_array()
        .filter(|v| v.len() <= 100)
        .ok_or_else(|| invalid("totalResources must be a list of at most 100 resources"))?;
    let mut names = BTreeSet::new();
    for value in values {
        if !names.insert(required(value, "name")?) {
            return Err(invalid("Duplicate resource name"));
        }
        let field = match required(value, "type")? {
            "INTEGER" => "integerValue",
            "LONG" => "longValue",
            "DOUBLE" => "doubleValue",
            "STRINGSET" => "stringSetValue",
            _ => return Err(invalid("Invalid resource type")),
        };
        let valid = match field {
            "integerValue" => value[field]
                .as_i64()
                .is_some_and(|v| (0..=i32::MAX as i64).contains(&v)),
            "longValue" => value[field].as_i64().is_some_and(|v| v >= 0),
            "doubleValue" => value[field]
                .as_f64()
                .is_some_and(|v| v.is_finite() && v >= 0.0),
            _ => value[field]
                .as_array()
                .is_some_and(|v| v.len() <= 1000 && v.iter().all(Value::is_string)),
        };
        if !valid
            || ["integerValue", "longValue", "doubleValue", "stringSetValue"]
                .into_iter()
                .any(|f| f != field && value.get(f).is_some())
        {
            return Err(invalid("Resource value does not match its type"));
        }
    }
    Ok(input.clone())
}
fn filter(doc: &Value, expression: &str) -> Result<bool, Error> {
    let expression = expression.trim();
    if let Some(name) = expression
        .strip_prefix("attribute:")
        .and_then(|s| s.strip_suffix(" exists"))
    {
        return Ok(doc["attributes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|a| a["name"] == name.trim()));
    }
    let (left, right, negated) = if let Some((a, b)) = expression.split_once("==") {
        (a, b, false)
    } else if let Some((a, b)) = expression.split_once("!=") {
        (a, b, true)
    } else {
        return Err(Error::unsupported(
            "ECS container-instance filter expression",
        ));
    };
    let key = left.trim();
    let value = right.trim().trim_matches(['\'', '"']);
    if value.is_empty() || value.contains([' ', '\t', '\n', '=', '!', '(', ')']) {
        return Err(Error::unsupported("ECS compound container-instance filter"));
    }
    let found = if let Some(name) = key.strip_prefix("attribute:") {
        doc["attributes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["name"] == name)
            .and_then(|a| a["value"].as_str())
            .map(str::to_owned)
    } else if matches!(
        key,
        "ec2InstanceId" | "agentConnected" | "status" | "runningTasksCount" | "pendingTasksCount"
    ) {
        doc.get(key).map(|v| {
            v.as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| v.to_string())
        })
    } else {
        return Err(Error::unsupported("ECS container-instance filter field"));
    };
    Ok(if negated {
        found.as_deref() != Some(value)
    } else {
        found.as_deref() == Some(value)
    })
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let cluster = scoped(db, ctx, input)?;
    match action {
        "UpdateContainerAgent" => updates::start(db,ctx,&cluster,required(input,"containerInstance")?),
        "RegisterContainerInstance" => {
            let previous = input
                .get("containerInstanceArn")
                .map(|v| {
                    load(
                        db,
                        ctx,
                        &cluster,
                        v.as_str()
                            .ok_or_else(|| invalid("Invalid containerInstanceArn"))?,
                    )?
                    .ok_or_else(missing)
                })
                .transpose()?;
            if previous.as_ref().is_some_and(|v| v["status"] == "INACTIVE") {
                return Err(invalid(
                    "Deregistered container instances cannot re-register with their old ARN",
                ));
            }
            let id = previous
                .as_ref()
                .and_then(|v| v["containerInstanceArn"].as_str())
                .map(str::to_owned)
                .unwrap_or_else(|| {
                    arn(
                        ctx,
                        "container-instance",
                        &format!(
                            "{}/{}",
                            cluster.rsplit('/').next().unwrap(),
                            uuid::Uuid::new_v4().simple()
                        ),
                    )
                });
            let mut doc=previous.unwrap_or_else(||json!({"containerInstanceArn":id,"version":0,"status":"ACTIVE","registeredAt":chrono::Utc::now().timestamp_millis() as f64/1000.0,"attributes":[],"tags":[],"registeredResources":[],"remainingResources":[],"runningTasksCount":0,"pendingTasksCount":0,"attachments":[]}));
            doc["version"] = json!(doc["version"].as_u64().unwrap_or(0) + 1);
            doc["agentConnected"] = json!(true);
            if let Some(identity) = input.get("instanceIdentityDocument") {
                let identity: Value = serde_json::from_str(
                    identity
                        .as_str()
                        .ok_or_else(|| invalid("Identity document must be JSON text"))?,
                )
                .map_err(|_| invalid("Identity document must be valid JSON"))?;
                let instance = required(&identity, "instanceId")?;
                if !instance.strip_prefix("i-").is_some_and(|v| {
                    matches!(v.len(), 8 | 17) && v.bytes().all(|b| b.is_ascii_hexdigit())
                }) {
                    return Err(invalid("Invalid EC2 instance ID"));
                }
                if doc.get("ec2InstanceId").is_some_and(|v| v != instance) {
                    return Err(invalid(
                        "Re-registration cannot change the EC2 instance identity",
                    ));
                }
                doc["ec2InstanceId"] = json!(instance);
            }
            if let Some(version) = input.get("versionInfo") {
                if !version.is_object()
                    || ["agentVersion", "agentHash", "dockerVersion"]
                        .into_iter()
                        .any(|f| version.get(f).is_some_and(|v| !v.is_string()))
                {
                    return Err(invalid("Invalid versionInfo"));
                }
                doc["versionInfo"] = version.clone();
            }
            if let Some(devices) = input.get("platformDevices") {
                if !devices.as_array().is_some_and(Vec::is_empty) {
                    return Err(Error::unsupported(
                        "ECS synthetic platform-device registration",
                    ));
                }
            }
            if let Some(total) = input.get("totalResources") {
                let total = resources(total)?;
                doc["registeredResources"] = total.clone();
                doc["remainingResources"] = total;
            }
            if let Some(tags_value) = input.get("tags") {
                doc["tags"] = tags(tags_value)?;
            }
            if let Some(attrs) = input.get("attributes") {
                attributes::register(&mut doc, attrs)?;
            }
            db.execute("INSERT INTO ecs_container_instances(account,region,cluster,arn,document) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(account,region,arn) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.region,cluster,id,doc.to_string()])?;
            Ok(json!({"containerInstance":doc}))
        }
        "DescribeContainerInstances" | "UpdateContainerInstancesState" => {
            let ids = strings(
                &input["containerInstances"],
                if action == "UpdateContainerInstancesState" {
                    10
                } else {
                    100
                },
            )?;
            if ids.is_empty() {
                return Err(invalid("containerInstances cannot be empty"));
            }
            let include = if action == "DescribeContainerInstances" {
                includes(input, &["TAGS", "CONTAINER_INSTANCE_HEALTH"])?
            } else {
                vec![]
            };
            let update = action == "UpdateContainerInstancesState";
            if update && !matches!(input["status"].as_str(), Some("ACTIVE" | "DRAINING")) {
                return Err(invalid("status must be ACTIVE or DRAINING"));
            }
            let mut values = Vec::new();
            let mut failures = Vec::new();
            for id in ids {
                let Some(mut doc) = load(db, ctx, &cluster, &id)? else {
                    failures.push(json!({"arn":id,"reason":"MISSING"}));
                    continue;
                };
                if update {
                    if doc["status"] == "INACTIVE" {
                        failures.push(json!({"arn":id,"reason":"INACTIVE"}));
                        continue;
                    }
                    if doc["status"] != input["status"] {
                        doc["status"] = input["status"].clone();
                        doc["version"] = json!(doc["version"].as_u64().unwrap_or(0) + 1);
                        save(db, ctx, &doc)?;
                    }
                } else {
                    if !include.contains(&"TAGS") {
                        doc.as_object_mut().unwrap().remove("tags");
                    }
                    if include.contains(&"CONTAINER_INSTANCE_HEALTH") {
                        doc["healthStatus"] = json!({"overallStatus":"UNKNOWN","details":[]});
                    }
                }
                values.push(doc);
            }
            Ok(json!({"containerInstances":values,"failures":failures}))
        }
        "ListContainerInstances" => {
            if input.get("status").is_some_and(|v| {
                !matches!(
                    v.as_str(),
                    Some(
                        "ACTIVE"
                            | "DRAINING"
                            | "REGISTERING"
                            | "DEREGISTERING"
                            | "REGISTRATION_FAILED"
                    )
                )
            }) {
                return Err(invalid("Invalid container instance status"));
            }
            let mut values = Vec::new();
            if let Some(filter_value) = input.get("filter") {
                let expression = filter_value
                    .as_str()
                    .ok_or_else(|| invalid("filter must be a string"))?;
                filter(&json!({"attributes":[]}), expression)?;
            }
            for doc in rows(
                db,
                ctx,
                &cluster,
                input["filter"].as_str().is_some_and(|s| {
                    s.contains("runningTasksCount") || s.contains("pendingTasksCount")
                }),
            )? {
                if doc["status"] == "INACTIVE"
                    || input
                        .get("status")
                        .is_some_and(|status| doc["status"] != *status)
                {
                    continue;
                }
                if let Some(expression) = input["filter"].as_str() {
                    if !filter(&doc, expression)? {
                        continue;
                    }
                }
                values.push(doc["containerInstanceArn"].clone());
            }
            page(ctx, action, input, "containerInstanceArns", values)
        }
        "DeregisterContainerInstance" => {
            let mut doc = load(db, ctx, &cluster, required(input, "containerInstance")?)?
                .ok_or_else(missing)?;
            let force = input
                .get("force")
                .map(|v| v.as_bool().ok_or_else(|| invalid("force must be boolean")))
                .transpose()?
                .unwrap_or(false);
            if !force
                && (doc["runningTasksCount"].as_u64().unwrap_or(0) > 0
                    || doc["pendingTasksCount"].as_u64().unwrap_or(0) > 0)
            {
                return Err(Error::new(
                    "ClientException",
                    "Container instance still has running or pending tasks",
                ));
            }
            updates::cancel(db,ctx,&mut doc)?;
            doc["status"] = json!("INACTIVE");
            doc["agentConnected"] = json!(false);
            doc["runningTasksCount"] = json!(0);
            doc["pendingTasksCount"] = json!(0);
            doc["version"] = json!(doc["version"].as_u64().unwrap_or(0) + 1);
            save(db, ctx, &doc)?;
            Ok(json!({"containerInstance":doc}))
        }
        "PutAttributes" | "ListAttributes" | "DeleteAttributes" => {
            attributes::handle(db, ctx, &cluster, action, input)
        }
        _ => Err(Error::unsupported(action)),
    }
}

/// Select explicit local placement targets without invoking the RunTask scheduler.
pub(super) fn start(
    db: &Connection,
    ctx: &Context,
    input: &Value,
) -> Result<(Value, Vec<Value>), Error> {
    for field in [
        "count",
        "clientToken",
        "launchType",
        "capacityProviderStrategy",
        "placementConstraints",
        "placementStrategy",
        "platformVersion",
    ] {
        if input.get(field).is_some() {
            return Err(invalid(&format!("StartTask does not accept {field}")));
        }
    }
    let cluster = scoped(db, ctx, input)?;
    let references = strings(&input["containerInstances"], 10)?;
    if references.is_empty() {
        return Err(invalid("containerInstances requires 1 to 10 instances"));
    }
    let mut seen = BTreeSet::new();
    let mut selected = Vec::new();
    let mut failures = Vec::new();
    for reference in references {
        let doc = load(db, ctx, &cluster, &reference)?;
        let target = doc
            .as_ref()
            .and_then(|v| v["containerInstanceArn"].as_str())
            .unwrap_or(&reference);
        if !seen.insert(target.to_owned()) {
            return Err(invalid("Duplicate container instance"));
        }
        let reason = match doc.as_ref() {
            None => Some("MISSING"),
            Some(v) if v["status"] != "ACTIVE" => Some(if v["status"] == "DRAINING" {
                "DRAINING"
            } else {
                "INACTIVE"
            }),
            Some(v) if v["agentConnected"] != true => Some("AGENT"),
            _ => None,
        };
        if let Some(reason) = reason {
            failures.push(json!({"arn":target,"reason":reason}));
        } else {
            selected.push(json!(target));
        }
    }
    let mut request = input.clone();
    request["count"] = json!(selected.len().max(1));
    request["launchType"] = json!("EC2");
    request["containerInstances"] = json!(selected);
    Ok((request, failures))
}
