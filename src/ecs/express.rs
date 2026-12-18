use super::*;
mod definition;

const TASK_FIELDS: [&str; 6] = [
    "primaryContainer",
    "executionRoleArn",
    "taskRoleArn",
    "cpu",
    "memory",
    "cpuArchitecture",
];

fn normalize(db: &Connection, ctx: &Context, config: &mut Value) -> Result<(u64, u64), Error> {
    let fields = config.as_object_mut().expect("configuration");
    fields.entry("healthCheckPath").or_insert(json!("/ping"));
    if !required(config, "healthCheckPath")?.starts_with('/') {
        return Err(invalid("healthCheckPath must start with /"));
    }
    if config.get("networkConfiguration").is_none() {
        config["networkConfiguration"] = json!({});
    }
    let network = config["networkConfiguration"]
        .as_object_mut()
        .ok_or_else(|| invalid("Invalid networkConfiguration"))?;
    if !network.contains_key("subnets") {
        #[cfg(feature = "ec2")]
        {
            let subnets: Vec<_> = crate::ec2_catalog::list(db, ctx, "subnet")?
                .into_iter()
                .filter(|s| s["defaultForAz"] == true && s["state"] == "available")
                .map(|s| s["subnetId"].clone())
                .collect();
            if subnets.is_empty() {
                return Err(invalid("No default subnets available"));
            }
            network.insert("subnets".into(), Value::Array(subnets));
        }
        #[cfg(not(feature = "ec2"))]
        {
            let _ = (db, ctx);
            return Err(Error::unsupported(
                "Default Express networking requires EC2",
            ));
        }
    }
    if config.get("scalingTarget").is_none() {
        config["scalingTarget"] = json!({});
    }
    let scaling = config["scalingTarget"]
        .as_object_mut()
        .ok_or_else(|| invalid("Invalid scalingTarget"))?;
    let min = scaling
        .entry("minTaskCount")
        .or_insert(json!(1))
        .as_u64()
        .ok_or_else(|| invalid("Invalid minTaskCount"))?;
    let max = scaling
        .entry("maxTaskCount")
        .or_insert(json!(20))
        .as_u64()
        .ok_or_else(|| invalid("Invalid maxTaskCount"))?;
    let metric = scaling
        .entry("autoScalingMetric")
        .or_insert(json!("AVERAGE_CPU"))
        .clone();
    let target = scaling
        .entry("autoScalingTargetValue")
        .or_insert(json!(60))
        .as_u64()
        .unwrap_or(0);
    if max == 0
        || max > 10000
        || min > max
        || target == 0
        || !matches!(
            metric.as_str(),
            Some("AVERAGE_CPU" | "AVERAGE_MEMORY" | "REQUEST_COUNT_PER_TARGET")
        )
    {
        return Err(invalid("Invalid Express scaling target"));
    }
    Ok((min, max))
}

fn response(doc: &Value, state: &Value, include_tags: bool, update: bool) -> Result<Value, Error> {
    let mut result = json!({"cluster":doc["clusterArn"],"serviceName":doc["serviceName"],"serviceArn":doc["serviceArn"],
        "status":{"statusCode":doc["status"]},"createdAt":doc["createdAt"],"updatedAt":state["updatedAt"]});
    if update {
        result["targetConfiguration"] = state["revisions"][required(state, "target")?].clone();
    } else {
        result["infrastructureRoleArn"] = state["infrastructureRoleArn"].clone();
        if include_tags {
            result["tags"] = doc["tags"].clone();
        }
        let mut active = vec![];
        for deployment in doc["deployments"].as_array().into_iter().flatten() {
            let revision = deployments::revision_arn(doc, deployment)?;
            if deployment["status"] == "PRIMARY" {
                result["currentDeployment"] =
                    json!(revision.replacen(":service-revision/", ":service-deployment/", 1));
            }
            if let Some(config) = state["revisions"].get(&revision) {
                active.push(config.clone());
            }
        }
        result["activeConfigurations"] = Value::Array(active);
    }
    Ok(json!({"service":result}))
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    discovered: bool,
) -> Result<Value, Error> {
    let create = action == "CreateExpressGatewayService";
    let (cluster_id, name, mut state, desired) = if create {
        let selected = input
            .get("cluster")
            .map(|_| required(input, "cluster"))
            .transpose()?
            .unwrap_or("default");
        if selected == "default" && load_cluster(db, ctx, selected)?.is_none() {
            let mut cluster = new_cluster(db, ctx, &json!({}))?;
            settings::cluster_defaults(db, ctx, &mut cluster)?;
            save_cluster(db, ctx, &cluster)?;
        }
        let cluster = cluster(db, ctx, selected)?;
        let name = match input.get("serviceName") {
            Some(_) => required(input, "serviceName")?.to_owned(),
            None => format!("express-{}", uuid::Uuid::new_v4().simple()),
        };
        valid_name(&name, 255)?;
        let id = required(&cluster, "clusterArn")?;
        if services::load_optional(db, ctx, id, &name)?
            .is_some_and(|(doc, _)| doc["status"] != "INACTIVE")
        {
            return Err(Error::new("ClientException", "Service already exists"));
        }
        (
            id.to_owned(),
            name,
            json!({"infrastructureRoleArn":required(input,"infrastructureRoleArn")?,"revisions":{}}),
            0,
        )
    } else {
        let id = required(input, "serviceArn")?;
        let (cluster_name, name) = resource_name(ctx, "service", id)
            .and_then(|s| s.split_once('/'))
            .ok_or_else(|| invalid("Invalid serviceArn"))?;
        let cluster_id = arn(ctx, "cluster", cluster_name);
        let (doc, internal) = services::load_optional(db, ctx, &cluster_id, id)?
            .filter(|(_, v)| v["express"].is_object())
            .ok_or_else(|| {
                Error::new(
                    if action == "DescribeExpressGatewayService" {
                        "ResourceNotFoundException"
                    } else {
                        "ServiceNotFoundException"
                    },
                    "Express service not found",
                )
            })?;
        let state = internal["express"].clone();
        if action == "DescribeExpressGatewayService" {
            return response(
                &doc,
                &state,
                includes(input, &["TAGS"])?.contains(&"TAGS"),
                false,
            );
        }
        if doc["status"] != "ACTIVE" {
            return Err(Error::new(
                "ServiceNotActiveException",
                "Service is not active",
            ));
        }
        if action == "DeleteExpressGatewayService" {
            let deleted = services::handle(
                db,
                ctx,
                "DeleteService",
                &json!({"cluster":cluster_id,"service":id,"force":true}),
                &[],
                discovered,
                None,
                None,
            )?;
            return response(&deleted["service"], &state, true, false);
        }
        (
            cluster_id,
            name.to_owned(),
            state,
            doc["desiredCount"].as_u64().unwrap_or(0),
        )
    };
    let mut config = if create {
        json!({})
    } else {
        state["revisions"][required(&state, "target")?].clone()
    };
    let custom = input.get("taskDefinitionArn").is_some();
    let changed = TASK_FIELDS.iter().any(|k| input.get(*k).is_some());
    if custom {
        for key in TASK_FIELDS {
            config.as_object_mut().unwrap().remove(key);
        }
        config["taskDefinitionArn"] = input["taskDefinitionArn"].clone();
    } else if changed {
        if state["custom"] == true && input.get("primaryContainer").is_none() {
            return Err(invalid(
                "Supply a new taskDefinitionArn to change a custom definition",
            ));
        }
        config.as_object_mut().unwrap().remove("taskDefinitionArn");
    }
    for key in
        TASK_FIELDS
            .into_iter()
            .chain(["networkConfiguration", "healthCheckPath", "scalingTarget"])
    {
        if let Some(value) = input.get(key) {
            if matches!(key, "scalingTarget" | "networkConfiguration") && config[key].is_object() {
                let updates = value
                    .as_object()
                    .ok_or_else(|| invalid(format!("Invalid {key}")))?;
                config[key].as_object_mut().unwrap().extend(updates.clone());
            } else {
                config[key] = value.clone();
            }
        }
    }
    let (min, max) = normalize(db, ctx, &mut config)?;
    if create || custom || changed {
        definition::resolve(db, ctx, &name, &mut config)?;
        state["custom"] = json!(custom);
    }
    let mut request = json!({"cluster":cluster_id,"taskDefinition":config["taskDefinitionArn"],
        "desiredCount":desired.clamp(min,max),"networkConfiguration":{"awsvpcConfiguration":config["networkConfiguration"]}});
    if create {
        request["serviceName"] = json!(name);
        request["launchType"] = json!("FARGATE");
        if let Some(tags) = input.get("tags") {
            request["tags"] = tags.clone();
        }
    } else {
        request["service"] = json!(name);
        request["forceNewDeployment"] = json!(true);
    }
    let result = services::handle(
        db,
        ctx,
        if create {
            "CreateService"
        } else {
            "UpdateService"
        },
        &request,
        &[],
        discovered,
        None,
        None,
    )?;
    let doc = &result["service"];
    let id = required(doc, "serviceArn")?;
    if create {
        metrics::bind(db, ctx, id, discovered)?;
    }
    let deployment = doc["deployments"]
        .as_array()
        .and_then(|a| a.iter().find(|d| d["status"] == "PRIMARY"))
        .ok_or_else(|| Error::internal("Missing primary deployment"))?;
    let revision = deployments::revision_arn(doc, deployment)?;
    config["serviceRevisionArn"] = json!(revision);
    config["createdAt"] = deployment["createdAt"].clone();
    config["ingressPaths"] = json!([{"accessType":"PUBLIC","endpoint":format!("http://127.0.0.1:{}",config["primaryContainer"]["containerPort"])}]);
    let revisions = state["revisions"].as_object_mut().unwrap();
    revisions.retain(|key, _| {
        doc["deployments"]
            .as_array()
            .unwrap()
            .iter()
            .any(|d| deployments::revision_arn(doc, d).is_ok_and(|arn| arn == *key))
    });
    revisions.insert(revision.clone(), config);
    state["target"] = json!(revision);
    state["updatedAt"] = json!(now());
    db.execute(
        "UPDATE ecs_services SET internal=json_set(internal,'$.express',json(?1)) WHERE arn=?2",
        params![state.to_string(), id],
    )?;
    response(doc, &state, true, !create)
}
