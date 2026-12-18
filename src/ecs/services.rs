use super::*;
use runtime::Tasks;

pub(crate) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    zones: &[Value],
    discovered: bool,
    network: Option<&Value>,
    balancers: Option<&Value>,
) -> Result<Value, Error> {
    if action == "CreateService" && tasksets::external(input) {
        if input["serviceConnectConfiguration"]["enabled"] == true { return Err(Error::unsupported("Service Connect with external deployments")); }
        return tasksets::create_service(db, ctx, input);
    }
    if matches!(action, "CreateService" | "UpdateService")
        && input["deploymentConfiguration"]["alarms"]["enable"] == true
        && !cfg!(feature = "cloudwatch") && !discovered
    {
        return Err(Error::unsupported("Deployment alarms require CloudWatch or service discovery"));
    }
    let selected = input
        .get("cluster")
        .map_or(Ok("default"), |_| required(input, "cluster"))?;
    let cluster = cluster(db, ctx, selected)?;
    let cluster_arn = required(&cluster, "clusterArn")?;
    match action {
        "CreateService" => {
            if cluster["status"] != "ACTIVE" {
                return Err(missing_cluster());
            }
            let name = required(input, "serviceName")?;
            valid_name(name, 255)?;
            let service_arn = arn(
                ctx,
                "service",
                &format!("{}/{name}", required(&cluster, "clusterName")?),
            );
            if let Some(token) = input.get("clientToken")
                && !token.as_str().is_some_and(|v| {
                    !v.is_empty() && v.len() <= 36 && v.bytes().all(|b| (33..=126).contains(&b))
                })
            {
                return Err(invalid(
                    "clientToken must contain 1 to 36 printable ASCII characters",
                ));
            }
            let selected_definition = required(input, "taskDefinition")?;
            let mut parameters = input.clone();
            parameters
                .as_object_mut()
                .expect("object")
                .remove("clientToken");
            parameters["cluster"] = json!(cluster_arn);
            if let Some((doc, internal)) = load_optional(db, ctx, cluster_arn, &service_arn)?
                && doc["status"] != "INACTIVE"
            {
                if doc["status"] == "DRAINING" {
                    return Err(invalid("Unable to Start a service that is still Draining."));
                }
                // Retry against the original selector resolution, even when a
                // family advanced or the original revision is pending deletion.
                let original = required(&internal["createParameters"], "taskDefinition")?;
                let family_revision = original.rsplit('/').next().unwrap_or(original);
                let family = family_revision
                    .rsplit_once(':')
                    .map_or(family_revision, |(name, _)| name);
                if [original, family_revision, family].contains(&selected_definition) {
                    parameters["taskDefinition"] = json!(original);
                }
                if internal["createParameters"] == parameters {
                    return Ok(json!({"service":doc}));
                }
                return Err(invalid("Creation of service was not idempotent"));
            }
            let definition = definitions::load(db, ctx, selected_definition)?;
            if definition["status"] != "ACTIVE" {
                return Err(invalid("A new service requires an ACTIVE task definition"));
            }
            parameters["taskDefinition"] = definition["taskDefinitionArn"].clone();
            let mut doc = json!({"serviceArn":service_arn,"serviceName":name,"clusterArn":cluster_arn,"status":"ACTIVE","desiredCount":0,"runningCount":0,"pendingCount":0,"taskDefinition":definition["taskDefinitionArn"],"launchType":"EC2","schedulingStrategy":"REPLICA","deploymentController":{"type":"ECS"},"deploymentConfiguration":{"maximumPercent":200,"minimumHealthyPercent":100},"enableExecuteCommand":false,"enableECSManagedTags":false,"propagateTags":"NONE","healthCheckGracePeriodSeconds":0,"availabilityZoneRebalancing":"DISABLED","loadBalancers":[],"serviceRegistries":[],"placementConstraints":[],"placementStrategy":[],"capacityProviderStrategy":[],"events":[],"deployments":[],"createdAt":now(),"tags":[]});
            if input.get("desiredCount").is_none() {
                return Err(invalid("desiredCount is required for REPLICA services"));
            }
            let mut settings = input.clone();
            settings["capacityProviderStrategy"] = capacity::resolve(db, ctx, &cluster, input)?;
            update(db, ctx, &mut doc, &settings, &definition)?;
            if doc.get("gatewayConnectors").is_some() {
                gateway_routes::refresh(db, ctx, &mut doc)?;
            }
            secrets::validate_sources(db, &definition, discovered)?;
            credentials::validate_source(db, &definition, discovered)?;
            let network = network::checked(db, &definition, network)?;
            let balancer_binding = json!({"balancerSource":balancers::source(db,None)?});
            let balancer_token = balancers::validate(db, ctx, &doc, &definition, network, &balancer_binding, balancers)?;
            let registry_binding=json!({"registrySource":discovery::source(db,None)?});
            discovery::validate(db, ctx, &doc, &definition, zones, true, network, &registry_binding)?;
            if definition["networkMode"] == "awsvpc" {
                network::resources(db, ctx, &request(&doc), network)?;
            }
            if let Some(value) = input.get("tags") {
                doc["tags"] = tags(value)?;
            }
            deploy(&mut doc);
            let mut internal = json!({"registrySource":registry_binding["registrySource"],"balancerSource":balancer_binding["balancerSource"],"balancerToken":balancer_token,"scalingLifetime":uuid::Uuid::new_v4().to_string(),"scalingRevision":uuid::Uuid::new_v4().to_string(),"createParameters":parameters,"pending":null,"retryAt":0,"endpoint":ctx.endpoint});
            traffic::begin(&doc, &mut internal, None);
            // A recreated service must not inherit the previous lifetime's metric destination.
            metrics::remove(db, ctx, &service_arn)?;
            service_connect::deployment(db,&mut doc,input["serviceConnectConfiguration"]["enabled"] == false)?;
            save(db, ctx, &doc, &internal)?;
            Ok(json!({"service":doc}))
        }
        "DescribeServices" => {
            let include = includes(input, &["TAGS"])?;
            let mut docs = vec![];
            let mut failures = vec![];
            let names = strings(&input["services"], 10)?;
            if names.is_empty() {
                return Err(invalid("services cannot be empty"));
            }
            for name in names {
                match load_optional(db, ctx, cluster_arn, &name)? {
                    Some((mut doc, _)) => {
                        // A native build/start can hold the scheduler between ticks.
                        // Report the same observed task states as DescribeTasks.
                        observed_counts(db, ctx, &mut doc)?;
                        if !include.contains(&"TAGS") {
                            doc.as_object_mut().expect("service").remove("tags");
                            if let Some(sets) = doc["taskSets"].as_array_mut() { for set in sets { set.as_object_mut().expect("set").remove("tags"); } }
                        }
                        docs.push(doc);
                    }
                    None => failures.push(json!({"arn":name,"reason":"MISSING"})),
                }
            }
            Ok(json!({"services":docs,"failures":failures}))
        }
        "ListServices" => {
            let mut stmt=db.prepare("SELECT document FROM ecs_services WHERE account=?1 AND region=?2 AND cluster=?3 AND json_extract(document,'$.status')!='INACTIVE' ORDER BY arn")?;
            let rows = stmt
                .query_map(params![ctx.account, ctx.region, cluster_arn], |r| {
                    r.get::<_, String>(0)
                })?
                .collect::<Result<Vec<_>, _>>()?;
            let mut values = vec![];
            for row in rows {
                let doc: Value = serde_json::from_str(&row)?;
                let launch = capacity::launch(db, ctx, &doc)?;
                if input
                    .get("launchType")
                    .is_some_and(|v| v.as_str() != Some(launch))
                    || input
                        .get("schedulingStrategy")
                        .is_some_and(|v| *v != doc["schedulingStrategy"])
                {
                    continue;
                }
                values.push(doc["serviceArn"].clone());
            }
            page(ctx, action, input, "serviceArns", values)
        }
        "UpdateService" | "ScaleService" => {
            let (mut doc, mut internal) = load(db, ctx, cluster_arn, required(input, "service")?)?;
            if doc["status"] != "ACTIVE" {
                return Err(Error::new(
                    "ServiceNotActiveException",
                    "Service is not active",
                ));
            }
            if tasksets::external(&doc) {
                if input["serviceConnectConfiguration"]["enabled"] == true { return Err(Error::unsupported("Service Connect with external deployments")); }
                return tasksets::update_service(db, ctx, &mut doc, &mut internal, input);
            }
            let definition = definitions::load(
                db,
                ctx,
                input
                    .get("taskDefinition")
                    .map_or(required(&doc, "taskDefinition"), |_| {
                        required(input, "taskDefinition")
                    })?,
            )?;
            if definition["taskDefinitionArn"] != doc["taskDefinition"]
                && definition["status"] != "ACTIVE"
            {
                return Err(invalid("The new task definition must be ACTIVE"));
            }
            let before = doc.clone();
            if let Some(strategy) = input.get("capacityProviderStrategy") {
                capacity::validate(db, ctx, &cluster, strategy)?;
            }
            update(db, ctx, &mut doc, input, &definition)?;
            if action == "UpdateService" && doc.get("gatewayConnectors").is_some() {
                gateway_routes::refresh(db, ctx, &mut doc)?;
            }
            if traffic::configured(&before) != traffic::configured(&doc) {
                return Err(Error::unsupported("Changing between rolling and traffic shifting strategies on an existing service"));
            }
            if traffic::active(&before, &internal) && before["deploymentConfiguration"] != doc["deploymentConfiguration"] {
                return Err(Error::new("ConflictException", "Deployment configuration cannot change during a traffic shift"));
            }
            secrets::validate_sources(db, &definition, discovered)?;
            credentials::validate_source(db, &definition, discovered)?;
            if action != "ScaleService" {
                let network = network::checked(db, &definition, network)?;
                let token = balancers::validate(db, ctx, &doc, &definition, network, &internal, balancers)?;
                internal["balancerToken"] = json!(token);
                discovery::validate(db, ctx, &doc, &definition, zones, true, network, &internal)?;
                if definition["networkMode"] == "awsvpc" {
                    network::resources(db, ctx, &request(&doc), network)?;
                }
            }
            internal["scalingRevision"] = json!(uuid::Uuid::new_v4().to_string());
            if input.get("serviceConnectConfiguration").is_some() || input["forceNewDeployment"] == true
                || [
                    "taskDefinition",
                    "networkConfiguration",
                    "platformVersion",
                    "loadBalancers",
                    "serviceRegistries",
                    "gatewayConnectors",
                    "gatewayConnections",
                ]
                .iter()
                .any(|field| before[*field] != doc[*field])
            {
                let retry_initial = traffic::configured(&before) && before["deployments"][0]["rolloutState"] == "FAILED"
                    && internal["traffic"]["source"].is_null()
                    && !db.query_row("SELECT EXISTS(SELECT 1 FROM ecs_tasks WHERE account=?1 AND region=?2 AND json_extract(internal,'$.serviceArn')=?3 AND json_extract(document,'$.lastStatus')!='STOPPED')",
                        params![ctx.account,ctx.region,required(&before,"serviceArn")?], |r| r.get::<_,bool>(0))?;
                if traffic::configured(&before) && before["deployments"][0]["rolloutState"] != "COMPLETED" && !retry_initial || internal["rollbackStatus"] == "ROLLBACK_IN_PROGRESS" {
                    return Err(Error::new("ConflictException", "Finish or roll back the active traffic deployment before starting another"));
                }
                if traffic::configured(&before) && before["loadBalancers"] != doc["loadBalancers"] {
                    return Err(Error::unsupported("Changing traffic deployment target groups on an existing service"));
                }
                deploy(&mut doc);
                traffic::begin(&doc, &mut internal, if retry_initial {None} else {Some(&before)});
                for field in ["rollbackDeployment", "rollbackSource", "rollbackStatus", "rollbackReason", "rollbackAt"] {
                    internal.as_object_mut().expect("internal").remove(field);
                }
                internal.as_object_mut().expect("internal").remove("rollingBack");
                internal.as_object_mut().expect("internal").remove("launchFailures");
            }
            for deployment in doc["deployments"].as_array_mut().expect("deployments") {
                if deployment["status"] == "PRIMARY" {
                    deployment["desiredCount"] = doc_count(input, &before)?;
                }
            }
            // Recompute scheduler intent after any update; an already committed
            // task launch remains discoverable from its deployment identity.
            internal["pending"] = Value::Null;
            internal["retryAt"] = json!(0);
            if !ctx.endpoint.is_empty() {
                internal["endpoint"] = json!(ctx.endpoint);
            }
            service_connect::deployment(db,&mut doc,input["serviceConnectConfiguration"]["enabled"] == false)?;
            save(db, ctx, &doc, &internal)?;
            if before["gatewayConnections"] != doc["gatewayConnections"] {
                gateway_routes::finish(db, cluster_arn)?;
            }
            Ok(json!({"service":doc}))
        }
        "DeleteService" => {
            let (mut doc, mut internal) = load(db, ctx, cluster_arn, required(input, "service")?)?;
            if doc["desiredCount"].as_u64().unwrap_or(0) > 0 && input["force"] != true {
                return Err(invalid("Scale the service to zero or set force=true"));
            }
            service_connect::remove(db,ctx,required(&doc,"serviceArn")?)?;
            metrics::remove(db, ctx, required(&doc, "serviceArn")?)?;
            if doc["status"] != "INACTIVE" {
                doc["desiredCount"] = json!(0);
                doc["status"] = json!("DRAINING");
                internal["pending"] = Value::Null;
                internal["retryAt"] = json!(0);
                event(&mut doc, "Service is draining its tasks");
                save(db, ctx, &doc, &internal)?;
            }
            Ok(json!({"service":doc}))
        }
        _ => Err(Error::unsupported(action)),
    }
}
fn doc_count(input: &Value, doc: &Value) -> Result<Value, Error> {
    let value = input.get("desiredCount").unwrap_or(&doc["desiredCount"]);
    if !value.as_u64().is_some_and(|n| n <= 10000) {
        return Err(invalid("desiredCount must be between 0 and 10000"));
    }
    Ok(value.clone())
}
fn validate_connector(connector: &Value, definition: &Value) -> Result<(), Error> {
    let name = required(connector, "portName")?;
    if !definition["containerDefinitions"].as_array().into_iter().flatten()
        .flat_map(|c| c["portMappings"].as_array().into_iter().flatten())
        .any(|p| p["name"] == name && p["protocol"] != "udp") {
        return Err(invalid("Gateway connector requires a named TCP port"));
    }
    if let Some(filters) = connector.get("filters") {
        if !filters.is_object() { return Err(invalid("Invalid gateway connector filters")); }
        if let Some(types) = filters.get("accessTypes") {
            let values = strings(types, 2)?;
            if values.iter().any(|v| !matches!(v.as_str(), "PUBLIC" | "PRIVATE"))
                || values.len() == 2 && values[0] == values[1] {
                return Err(invalid("Invalid gateway connector access types"));
            }
        }
    }
    if let Some(delay) = connector.get("deregistrationDelay")
        && (!delay.is_object() || delay.get("timeoutSeconds").is_some_and(|v| v.as_u64().is_none_or(|n| n > 3600))) {
        return Err(invalid("Invalid gateway deregistration delay"));
    }
    if let Some(check) = connector.get("healthCheck")
        && (!check.is_object()
            || check.get("healthCheckProtocol").is_some_and(|v| !matches!(v.as_str(), Some("HTTP" | "HTTPS")))
            || check.get("healthCheckPort").is_some_and(|v| v.as_u64().is_none_or(|n| !(1..=65535).contains(&n)))) {
        return Err(invalid("Invalid gateway health check"));
    }
    Ok(())
}

fn update(db: &Connection, ctx: &Context, doc: &mut Value, input: &Value, definition: &Value) -> Result<(), Error> {
    for field in [
        "placementConstraints",
        "placementStrategy",
        "volumeConfigurations",
        "vpcLatticeConfigurations",
    ] {
        if input
            .get(field)
            .is_some_and(|v| !v.as_array().is_some_and(Vec::is_empty))
        {
            return Err(Error::unsupported(&format!("ECS service {field}")));
        }
    }
    if input
        .get("schedulingStrategy")
        .is_some_and(|v| v != "REPLICA")
        || input
            .get("deploymentController")
            .is_some_and(|v| v["type"] != "ECS")
    {
        return Err(Error::unsupported(
            "Non-REPLICA or external ECS deployments",
        ));
    }
    if input.get("monitoring").is_some() { return Err(Error::unsupported("ECS service monitoring")); }
    if input
        .get("availabilityZoneRebalancing")
        .is_some_and(|v| v != "DISABLED")
    {
        return Err(Error::unsupported("ECS availability-zone rebalancing"));
    }
    if input.get("role").is_some() {
        return Err(Error::unsupported("ECS service roles"));
    }
    if let Some(value) = input.get("healthCheckGracePeriodSeconds") {
        if !value.as_u64().is_some_and(|v| v <= 2147483647) {
            return Err(invalid("Invalid healthCheckGracePeriodSeconds"));
        }
        doc["healthCheckGracePeriodSeconds"] = value.clone();
    }
    if let Some(value) = input.get("serviceRegistries") {
        doc["serviceRegistries"] = value.clone();
    }
    if let Some(value) = input.get("loadBalancers") {
        doc["loadBalancers"] = value.clone();
    }
    doc["desiredCount"] = doc_count(input, doc)?;
    doc["taskDefinition"] = definition["taskDefinitionArn"].clone();
    for field in [
        "launchType",
        "networkConfiguration",
        "platformVersion",
        "propagateTags",
        "enableExecuteCommand",
        "enableECSManagedTags",
    ] {
        if let Some(value) = input.get(field) {
            doc[field] = value.clone();
        }
    }
    if let Some(strategy) = input.get("capacityProviderStrategy") {
        if !strategy.as_array().is_some_and(Vec::is_empty) {
            doc.as_object_mut().expect("service").remove("launchType");
        } else if doc["capacityProviderStrategy"]
            .as_array()
            .is_some_and(|v| !v.is_empty())
        {
            doc["launchType"] = json!(capacity::launch(db, ctx, doc)?);
        }
        doc["capacityProviderStrategy"] = strategy.clone();
    }
    if let Some(config) = input.get("deploymentConfiguration") {
        if !config.is_object() { return Err(invalid("deploymentConfiguration must be an object")); }
        for (field, min, max) in [
            ("minimumHealthyPercent", 0, 100),
            ("maximumPercent", 100, 200),
        ] {
            if let Some(value) = config.get(field) {
                if !value.as_u64().is_some_and(|n| (min..=max).contains(&n)) {
                    return Err(invalid("Invalid deployment percentages"));
                }
                doc["deploymentConfiguration"][field] = value.clone();
            }
        }
        if let Some(breaker) = config.get("deploymentCircuitBreaker") {
            if !breaker.is_object() || ["enable", "rollback"].iter().any(|key| !breaker[*key].is_boolean()) {
                return Err(invalid("deploymentCircuitBreaker requires enable and rollback booleans"));
            }
        }
        alarms::validate(config)?;
        if let Some(strategy) = config.get("strategy") {
            for (field, expected) in [("canaryConfiguration", "CANARY"), ("linearConfiguration", "LINEAR")] {
                if strategy != expected { doc["deploymentConfiguration"].as_object_mut().expect("configuration").remove(field); }
            }
        }
        for field in ["strategy", "alarms", "deploymentCircuitBreaker", "bakeTimeInMinutes", "lifecycleHooks", "canaryConfiguration", "linearConfiguration"] {
            if let Some(value) = config.get(field) {
                doc["deploymentConfiguration"][field] = value.clone();
            }
        }
    }
    if let Some(connectors) = input.get("gatewayConnectors") {
        doc["gatewayConnectors"] = connectors.clone();
    }
    if let Some(connectors) = doc.get("gatewayConnectors") {
        let connectors = connectors.as_array().filter(|v| v.len() <= 1)
            .ok_or_else(|| invalid("A service supports at most one gateway connector"))?;
        if let Some(connector) = connectors.first() {
            validate_connector(connector, definition)?;
        }
    }
    service_connect::configure(db,ctx,doc,input,definition)?;
    traffic::validate(doc)?;
    if !matches!(
        doc["propagateTags"].as_str(),
        Some("NONE" | "TASK_DEFINITION" | "SERVICE")
    ) {
        return Err(invalid("Invalid propagateTags"));
    }
    if doc["desiredCount"] == 0 {
        // Retain task definitions without requiring runtime support until a
        // service is actually scaled up. Launch/network validation still applies.
        runtime::validate_launch(db, ctx, &request(doc), definition)
    } else {
        runtime::validate_run(db, ctx, &request(doc), definition)
    }
}
pub(super) fn request(doc: &Value) -> Value {
    let mut input = json!({"cluster":doc["clusterArn"],"taskDefinition":doc["taskDefinition"],"group":format!("service:{}",doc["serviceName"].as_str().unwrap_or_default())});
    for field in [
        "launchType",
        "capacityProviderStrategy",
        "networkConfiguration",
        "platformVersion",
        "propagateTags",
        "enableExecuteCommand",
        "enableECSManagedTags",
    ] {
        if let Some(value) = doc.get(field) {
            input[field] = value.clone();
        }
    }
    if doc["propagateTags"] == "SERVICE" {
        input["propagateTags"] = json!("NONE");
        input["tags"] = doc["tags"].clone();
    }
    input
}
fn deploy(doc: &mut Value) {
    for old in doc["deployments"].as_array_mut().expect("deployments") {
        old["status"] = json!("ACTIVE");
        old["desiredCount"] = json!(0);
    }
    let mut deployment = json!({"id":format!("ecs-svc/{}",uuid::Uuid::new_v4().simple()),"status":"PRIMARY","taskDefinition":doc["taskDefinition"],"desiredCount":doc["desiredCount"],"pendingCount":0,"runningCount":0,"failedTasks":0,"createdAt":now(),"updatedAt":now(),"rolloutState":"IN_PROGRESS","rolloutStateReason":"Starting service tasks"});
    for field in [
        "launchType",
        "capacityProviderStrategy",
        "networkConfiguration",
        "platformVersion",
    ] {
        if let Some(v) = doc.get(field) {
            deployment[field] = v.clone();
        }
    }
    doc["deployments"]
        .as_array_mut()
        .expect("deployments")
        .insert(0, deployment);
    event(doc, "Started a new deployment");
}
fn observed_counts(db: &Connection, ctx: &Context, doc: &mut Value) -> Result<(), Error> {
    if tasksets::external(doc) { return tasksets::observe(db, ctx, doc); }
    let mut statement = db.prepare("SELECT json_extract(document,'$.startedBy'), json_extract(document,'$.lastStatus'), count(*) FROM ecs_tasks WHERE account=?1 AND region=?2 AND cluster=?3 AND json_extract(internal,'$.serviceArn')=?4 GROUP BY 1,2")?;
    let rows = statement
        .query_map(
            params![
                ctx.account,
                ctx.region,
                required(doc, "clusterArn")?,
                required(doc, "serviceArn")?
            ],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            },
        )?
        .collect::<Result<Vec<_>, _>>()?;
    for (status, field) in [("RUNNING", "runningCount"), ("PENDING", "pendingCount")] {
        doc[field] = json!(
            rows.iter()
                .filter(|(_, state, _)| state == status)
                .map(|(_, _, count)| count)
                .sum::<i64>()
        );
        for deployment in doc["deployments"].as_array_mut().expect("deployments") {
            deployment[field] = json!(
                rows.iter()
                    .filter(|(id, state, _)| deployment["id"] == *id && state == status)
                    .map(|(_, _, count)| count)
                    .sum::<i64>()
            );
        }
    }
    Ok(())
}
fn event(doc: &mut Value, message: &str) {
    let events = doc["events"].as_array_mut().expect("events");
    events.insert(
        0,
        json!({"id":uuid::Uuid::new_v4().to_string(),"createdAt":now(),"message":message}),
    );
    events.truncate(100);
}
pub(super) fn load_optional(
    db: &Connection,
    ctx: &Context,
    cluster: &str,
    name: &str,
) -> Result<Option<(Value, Value)>, Error> {
    let id = if name.starts_with("arn:") {
        name.to_owned()
    } else {
        format!("{}/{}", cluster.replacen(":cluster/", ":service/", 1), name)
    };
    let row:Option<(String,String)>=db.query_row("SELECT document,internal FROM ecs_services WHERE account=?1 AND region=?2 AND cluster=?3 AND arn=?4",params![ctx.account,ctx.region,cluster,id],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    row.map(|(doc, internal)| {
        Ok((
            serde_json::from_str(&doc)?,
            serde_json::from_str(&internal)?,
        ))
    })
    .transpose()
}
pub(crate) fn load(
    db: &Connection,
    ctx: &Context,
    cluster: &str,
    name: &str,
) -> Result<(Value, Value), Error> {
    load_optional(db, ctx, cluster, name)?
        .ok_or_else(|| Error::new("ServiceNotFoundException", "Service not found"))
}
pub(super) fn save(db: &Connection, ctx: &Context, doc: &Value, internal: &Value) -> Result<(), Error> {
    deployments::record(db, ctx, doc)?;
    traffic::record(db, ctx, doc, internal)?;
    db.execute("INSERT INTO ecs_services(account,region,cluster,arn,document,internal) VALUES (?1,?2,?3,?4,?5,?6) ON CONFLICT(account,region,cluster,arn) DO UPDATE SET document=excluded.document,internal=excluded.internal",params![ctx.account,ctx.region,required(doc,"clusterArn")?,required(doc,"serviceArn")?,doc.to_string(),internal.to_string()])?;
    if doc.get("gatewayConnectors").is_some() && doc["status"] == "INACTIVE" {
        gateway_routes::finish(db, required(doc, "clusterArn")?)?;
    }
    Ok(())
}

pub(super) async fn reconcile(tasks: &Tasks) -> Result<(), Error> {
    if let Err(error) = traffic::events::deliver(tasks).await {
        tracing::warn!(%error,"ECS hook notifications will retry");
    }
    let rows = {
        let db = tasks.store.lock()?;
        let mut stmt=db.prepare("SELECT account,region,cluster,arn,coalesce(json_extract(internal,'$.endpoint'),'') FROM ecs_services WHERE json_extract(document,'$.status')!='INACTIVE' ORDER BY arn")?;
        stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for (account, region, cluster, arn, endpoint) in rows {
        let ctx = Context {
            account,
            region,
            access_key: String::new(),
            identity: None,
            endpoint,
        };
        if let Err(error) = reconcile_one(tasks, &ctx, &cluster, &arn).await {
            tracing::warn!(%arn,%error,"ECS service reconciliation will retry");
        }
    }
    Ok(())
}
async fn reconcile_one(tasks: &Tasks, ctx: &Context, cluster: &str, arn: &str) -> Result<(), Error> {
    #[cfg(feature = "discovery")]
    traffic::deliver(tasks, ctx, cluster, arn).await?;
    #[cfg(any(feature = "cloudwatch", feature = "discovery"))]
    if let Err(error) = alarms::observe(tasks, ctx, cluster, arn).await {
        tracing::warn!(%arn,%error,"ECS deployment alarm monitoring will retry");
    }
    let pending = {
        let mut db = tasks.store.lock()?;
        let tx = db.transaction()?;
        let (mut doc, mut internal) = load(&tx, ctx, cluster, arn)?;
        if tasksets::external(&doc) {
            let pending = tasksets::prepare(&tx, ctx, &mut doc, &mut internal)?;
            tx.commit()?;
            pending
        } else {
        if !cfg!(any(feature = "cloudwatch", feature = "discovery"))
            && doc["deploymentConfiguration"]["alarms"]["enable"] == true
            && doc["status"] == "ACTIVE"
        {
            return Err(Error::unsupported("Deployment alarms require CloudWatch or service discovery"));
        }
        if !cfg!(feature = "elbv2")
            && !balancers::remote(&internal)
            && balancers::configured(&doc)
            && doc["status"] == "ACTIVE"
            && doc["desiredCount"].as_u64().unwrap_or(0) > 0
        {
            return Err(Error::unsupported(
                "ECS load balancers require the ELBv2 module",
            ));
        }
        if !cfg!(feature = "servicediscovery")
            && !discovery::remote(&internal)
            && discovery::configured(&doc)
            && doc["status"] == "ACTIVE"
            && doc["desiredCount"].as_u64().unwrap_or(0) > 0
        {
            return Err(Error::unsupported(
                "ECS service discovery requires the Cloud Map module",
            ));
        }
        if internal["retryAt"].as_f64().unwrap_or(0.0) > now() {
            return Ok(());
        }
        if internal["pending"].is_object() {
            internal["pending"].clone()
        } else {
            let before = doc.clone();
            let internal_before = internal.clone();
            let mut stmt=tx.prepare("SELECT document,internal FROM ecs_tasks WHERE account=?1 AND region=?2 AND cluster=?3 AND json_extract(internal,'$.serviceArn')=?4 ORDER BY json_extract(document,'$.createdAt'),arn")?;
            let rows = stmt
                .query_map(
                    params![
                        ctx.account,
                        ctx.region,
                        cluster,
                        required(&doc, "serviceArn")?
                    ],
                    |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
                )?
                .collect::<Result<Vec<_>, _>>()?;
            let ids = doc["deployments"]
                .as_array()
                .expect("deployments")
                .iter()
                .map(|d| d["id"].clone())
                .collect::<Vec<_>>();
            let mut checked = BTreeSet::new();
            let mut all = Vec::new();
            let mut target_health = std::collections::BTreeMap::new();
            let observed_at = now();
            let mut protected = BTreeSet::new();
            for (task, internal) in rows {
                let task: Value = serde_json::from_str(&task)?;
                let internal: Value = serde_json::from_str(&internal)?;
                if protection::enabled(&internal, observed_at) {
                    protected.insert(required(&task, "taskArn")?.to_owned());
                }
                let definitions = internal["definition"]["containerDefinitions"]
                    .as_array()
                    .expect("containers");
                if let Some(status) = balancers::status(&tx, ctx, &internal)? {
                    target_health.insert(required(&task, "taskArn")?.to_owned(), status);
                }
                if definitions.iter().any(health::monitored) {
                    checked.insert(required(&task, "taskArn")?.to_owned());
                }
                if ids.contains(&task["startedBy"]) {
                    all.push(task);
                }
            }
            let ready = |task: &Value| {
                task["lastStatus"] == "RUNNING"
                    && task["desiredStatus"] == "RUNNING"
                    && target_health
                        .get(task["taskArn"].as_str().unwrap_or_default())
                        .is_none_or(|s| *s == "HEALTHY")
                    && if checked.contains(task["taskArn"].as_str().unwrap_or_default()) {
                        task["healthStatus"] == "HEALTHY"
                    } else if target_health
                        .contains_key(task["taskArn"].as_str().unwrap_or_default())
                    {
                        true
                    } else {
                        task["startedAt"]
                            .as_f64()
                            .is_some_and(|time| observed_at >= time + 40.0)
                    }
            };
            let grace = doc["healthCheckGracePeriodSeconds"].as_u64().unwrap_or(0) as f64;
            let unhealthy = |task: &Value| {
                task["lastStatus"] == "RUNNING"
                    && task["desiredStatus"] == "RUNNING"
                    && (task["healthStatus"] == "UNHEALTHY"
                        || target_health.get(task["taskArn"].as_str().unwrap_or_default())
                            == Some(&"UNHEALTHY"))
                    && task["startedAt"]
                        .as_f64()
                        .is_some_and(|time| observed_at >= time + grace)
            };
            let live = all
                .iter()
                .filter(|t| t["lastStatus"] != "STOPPED")
                .collect::<Vec<_>>();
            let primary = doc["deployments"][0]["id"].clone();
            let desired = doc["desiredCount"].as_u64().unwrap_or(0) as usize;
            let current = live
                .iter()
                .filter(|t| t["startedBy"] == primary && t["desiredStatus"] == "RUNNING")
                .copied()
                .collect::<Vec<_>>();
            let healthy = live.iter().filter(|t| ready(t)).count();
            let usable_current = current.iter().filter(|t| !unhealthy(t)).count();
            let ready_current = current.iter().filter(|t| ready(t)).count();
            let unhealthy_tasks = live
                .iter()
                .copied()
                .filter(|t| unhealthy(t))
                .collect::<Vec<_>>();
            let running = live.iter().filter(|t| t["lastStatus"] == "RUNNING").count();
            let waiting = live.iter().filter(|t| t["lastStatus"] == "PENDING").count();
            doc["runningCount"] = json!(running);
            doc["pendingCount"] = json!(waiting);
            if doc["status"] == "ACTIVE" && traffic::configured(&doc)
                && (traffic::active(&doc, &internal) || internal["traffic"]["rollbackReason"].is_string()) {
                if internal["alarmDeployment"] == primary && internal["alarmConfiguration"] == doc["deploymentConfiguration"]["alarms"]
                    && doc["deploymentConfiguration"]["alarms"]["enable"] == true && internal["alarmIgnored"] != true
                    && internal["alarmFailure"].is_string() {
                    let reason = format!("Deployment CloudWatch alarm entered ALARM: {}", internal["alarmFailure"].as_str().unwrap_or_default());
                    if doc["deploymentConfiguration"]["alarms"]["rollback"] == true {
                        internal["traffic"]["rollbackReason"] = json!(reason);
                    } else {
                        doc["deployments"][0]["rolloutState"] = json!("FAILED");
                        doc["deployments"][0]["rolloutStateReason"] = json!(reason);
                    }
                }
                traffic::advance(&tx, ctx, &doc, &mut internal, ready_current == desired)?;
                if traffic::rollback(&tx, ctx, &mut doc, &mut internal)? {
                    save(&tx, ctx, &doc, &internal)?;
                    drop(stmt);
                    tx.commit()?;
                    return Ok(());
                }
            }
            let ready_for_completion = live.len() == desired && current.len() == desired && healthy == desired;
            if ready_for_completion && internal["rollbackStatus"] == "ROLLBACK_IN_PROGRESS" {
                internal["rollbackStatus"] = json!("ROLLBACK_SUCCESSFUL");
            }
            let complete = if traffic::configured(&doc) {
                ready_for_completion && internal["traffic"]["stage"] == "CLEAN_UP"
            } else { alarms::complete(&doc, &mut internal, ready_for_completion) };
            let hold_source = traffic::retain_source(&doc, &internal);
            let traffic_reason = traffic::configured(&doc).then(|| format!("Deployment lifecycle stage: {}", internal["traffic"]["stage"].as_str().unwrap_or_default()));
            for deployment in doc["deployments"].as_array_mut().expect("deployments") {
                let previous = deployment.clone();
                if hold_source && deployment["id"] == internal["traffic"]["source"]["deployments"][0]["id"] {
                    deployment["desiredCount"] = json!(desired);
                }
                let assigned = all
                    .iter()
                    .filter(|t| t["startedBy"] == deployment["id"])
                    .collect::<Vec<_>>();
                deployment["runningCount"] = json!(
                    assigned
                        .iter()
                        .filter(|t| t["lastStatus"] == "RUNNING")
                        .count()
                );
                deployment["pendingCount"] = json!(
                    assigned
                        .iter()
                        .filter(|t| t["lastStatus"] == "PENDING")
                        .count()
                );
                deployment["failedTasks"] = json!(
                    assigned
                        .iter()
                        .filter(|t| t["stopCode"] == "TaskFailedToStart"
                            || t["stopCode"] == "EssentialContainerExited"
                            || t["stoppedReason"] == health::FAILED
                            || t["stoppedReason"] == balancers::FAILED)
                        .count()
                );
                if deployment["status"] == "PRIMARY" {
                    deployment["failedTasks"] = json!(deployment["failedTasks"].as_u64().unwrap_or(0)
                        + internal["launchFailures"].as_u64().unwrap_or(0));
                    deployment["desiredCount"] = json!(desired);
                    // A completed rollout stays completed while its service
                    // replaces tasks or scales. Only a new rollout can trip.
                    if deployment["rolloutState"] == "IN_PROGRESS" {
                        deployment["rolloutState"] = json!(if complete { "COMPLETED" } else { "IN_PROGRESS" });
                        deployment["rolloutStateReason"] = json!(if complete {
                            "Service has reached a steady state"
                        } else if let Some(reason) = &traffic_reason {
                            reason.as_str()
                        } else if ready_for_completion {
                            "Waiting for deployment alarm bake time"
                        } else {
                            "Reconciling the desired tasks"
                        });
                    }
                }
                if *deployment != previous {
                    deployment["updatedAt"] = json!(now());
                }
            }
            let breaker = doc["deploymentConfiguration"]["deploymentCircuitBreaker"].clone();
            let alarm_failure = if doc["deploymentConfiguration"]["alarms"]["enable"] == true
                && internal["alarmConfiguration"] == doc["deploymentConfiguration"]["alarms"]
                && internal["alarmDeployment"] == doc["deployments"][0]["id"] && internal["alarmIgnored"] != true {
                internal["alarmFailure"].as_str().map(str::to_owned)
            } else { None };
            let breaker_failed = desired > 0 && breaker["enable"] == true
                && doc["deployments"][0]["failedTasks"].as_u64().unwrap_or(0) >= desired.div_ceil(2).clamp(3, 200) as u64;
            if !traffic::configured(&doc) && doc["status"] == "ACTIVE" && doc["deployments"][0]["rolloutState"] == "IN_PROGRESS"
                && (breaker_failed || alarm_failure.is_some())
            {
                doc["deployments"][0]["rolloutState"] = json!("FAILED");
                let reason = if breaker_failed { "Deployment circuit breaker: task failure threshold reached".to_owned() }
                    else { format!("Deployment CloudWatch alarm entered ALARM: {}", alarm_failure.as_deref().expect("alarm")) };
                doc["deployments"][0]["rolloutStateReason"] = json!(reason);
                event(&mut doc, &reason);
                let rollback = if breaker_failed { breaker["rollback"] == true } else { doc["deploymentConfiguration"]["alarms"]["rollback"] == true };
                if rollback && internal["rollingBack"] != true {
                    // Reuse the immutable revision catalog, scoped to this service
                    // lifetime so recreating a service cannot revive old settings.
                    let previous: Option<String> = tx.query_row(
                        "SELECT revision FROM ecs_service_deployments WHERE account=?1 AND region=?2 AND service=?3 AND json_extract(document,'$.status')='SUCCESSFUL' AND json_extract(document,'$.createdAt')>=?4 ORDER BY json_extract(document,'$.createdAt') DESC,arn DESC LIMIT 1",
                        params![ctx.account,ctx.region,arn,doc["createdAt"].as_f64().unwrap_or(0.0)], |row| row.get(0)).optional()?;
                    if let Some(previous) = previous {
                        let previous: Value = serde_json::from_str(&previous)?;
                        for field in ["taskDefinition", "launchType", "networkConfiguration", "platformVersion", "loadBalancers", "serviceRegistries", "capacityProviderStrategy"] {
                            if let Some(value) = previous.get(field) {
                                doc[field] = value.clone();
                            } else {
                                doc.as_object_mut().expect("service").remove(field);
                            }
                        }
                        deploy(&mut doc);
                        internal["rollingBack"] = json!(true);
                        internal.as_object_mut().expect("internal").remove("launchFailures");
                        internal["scalingRevision"] = json!(uuid::Uuid::new_v4().to_string());
                        event(&mut doc, "Rolling back to the last completed service revision");
                        save(&tx, ctx, &doc, &internal)?;
                        drop(stmt);
                        tx.commit()?;
                        return Ok(());
                    }
                }
            }
            if doc["deployments"][0]["rolloutState"] == "COMPLETED" {
                internal.as_object_mut().expect("internal").remove("rollingBack");
            }
            let failed = doc["deployments"][0]["rolloutState"] == "FAILED";
            let retain_source = traffic::retain_source(&doc, &internal);
            doc["deployments"]
                .as_array_mut()
                .expect("deployments")
                .retain(|d| {
                    d["status"] == "PRIMARY" || live.iter().any(|t| t["startedBy"] == d["id"])
                        || retain_source && internal["traffic"]["source"]["deployments"][0]["id"] == d["id"]
                });
            // Terraform may delete target groups as soon as the service is inactive.
            // Keep draining until the independent owner has acknowledged every reference.
            if doc["status"] == "DRAINING" && live.is_empty()
                && !tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM ecs_balancer_requests WHERE owner=?1)",
                    [arn],
                    |r| r.get::<_, bool>(0),
                )?
            {
                service_connect::remove(&tx,&ctx,required(&doc,"serviceArn")?)?;
                doc["status"] = json!("INACTIVE");
                doc["deployments"] = json!([]);
                event(&mut doc, "Service has been deleted");
            }
            let maximum = if traffic::configured(&doc) { desired * 2 } else { desired
                * doc["deploymentConfiguration"]["maximumPercent"]
                    .as_u64()
                    .unwrap_or(200) as usize
                / 100 };
            let minimum = (desired
                * doc["deploymentConfiguration"]["minimumHealthyPercent"]
                    .as_u64()
                    .unwrap_or(100) as usize)
                .div_ceil(100);
            // Installed Express workers share a host port. Drain the old process before rebinding it.
            let (minimum, maximum) = if tasks.local.is_some() && internal["express"].is_object() {
                (0, desired)
            } else {
                (minimum, maximum)
            };
            let older = live
                .iter()
                .copied()
                .filter(|t| t["startedBy"] != primary && t["desiredStatus"] == "RUNNING")
                .collect::<Vec<_>>();
            let unprotected = |t: &Value| !protected.contains(t["taskArn"].as_str().unwrap_or_default());
            let may_stop = |t: &&Value| unprotected(t) && (!ready(t) || healthy > minimum);
            let stop = if doc["status"] == "DRAINING" || desired == 0 {
                live.iter()
                    .copied()
                    .find(|t| t["desiredStatus"] == "RUNNING" && (doc["status"] == "DRAINING" || unprotected(t)))
            } else if failed {
                if traffic::configured(&doc) && !internal["traffic"]["source"].is_null() { None } else { current.iter().copied().find(|task| unprotected(task)) }
            } else if !unhealthy_tasks.is_empty() {
                // Keep the unhealthy task until a replacement is ready when capacity permits.
                // At the deployment ceiling, free one slot if no sufficient replacement is in flight.
                if ready_current >= desired || (live.len() >= maximum && usable_current < desired) {
                    unhealthy_tasks.first().copied()
                } else {
                    None
                }
            } else if retain_source && older.len() > desired {
                older.iter().rev().copied().find(may_stop)
            } else if current.len() > desired {
                let strategy = doc["capacityProviderStrategy"]
                    .as_array()
                    .expect("strategy");
                let mut target = vec![0; strategy.len()];
                if !strategy.is_empty() {
                    for _ in 0..desired {
                        let selected = capacity::choose(strategy, &target);
                        target[selected] += 1;
                    }
                }
                let counts = strategy
                    .iter()
                    .map(|p| {
                        current
                            .iter()
                            .filter(|t| t["capacityProviderName"] == p["capacityProvider"])
                            .count() as u64
                    })
                    .collect::<Vec<_>>();
                current
                    .iter()
                    .rev()
                    .copied()
                    .filter(may_stop)
                    .find(|task| {
                        strategy
                            .iter()
                            .position(|p| p["capacityProvider"] == task["capacityProviderName"])
                            .is_none_or(|i| counts[i] > target[i])
                    })
                    .or_else(|| current.iter().rev().copied().find(may_stop))
            } else if current.len() >= desired || live.len() >= maximum {
                if traffic::retain_source(&doc, &internal) { None } else { older.iter().copied().find(may_stop) }
            } else {
                None
            };
            if let Some(task) = stop {
                let reason = if unhealthy(task) && doc["status"] == "ACTIVE" && desired > 0 {
                    if task["healthStatus"] == "UNHEALTHY" {
                        health::FAILED
                    } else {
                        balancers::FAILED
                    }
                    .to_owned()
                } else {
                    format!(
                        "Scaling activity initiated by (deployment {})",
                        required(task, "startedBy")?
                    )
                };
                internal["pending"] = json!({"action":"StopTask","request":{"cluster":cluster,"task":task["taskArn"],"reason":reason}});
            } else if doc["status"] == "ACTIVE" && !failed && retain_source
                && older.iter().filter(|t| !unhealthy(t)).count() < desired && live.len() < maximum
                && !internal["traffic"]["source"].is_null()
            {
                let source = &internal["traffic"]["source"];
                let source_id = &source["deployments"][0]["id"];
                let recent_failure = all.iter().any(|t| t["startedBy"] == *source_id && t["lastStatus"] == "STOPPED"
                    && t["stoppedAt"].as_f64().unwrap_or(0.0) > now() - 5.0);
                if !recent_failure {
                    let mut input = request(source);
                    input["count"] = json!((desired - older.iter().filter(|t| !unhealthy(t)).count()).min(maximum - live.len()).min(10));
                    input["clientToken"] = json!(uuid::Uuid::new_v4().simple().to_string());
                    input["startedBy"] = source_id.clone();
                    internal["pending"] = json!({"action":"RunTask","request":input});
                }
            } else if doc["status"] == "ACTIVE" && !failed && usable_current < desired && live.len() < maximum
                && (!traffic::active(&doc, &internal) || traffic::launch(&internal))
            {
                let recent_failure = all.iter().any(|t| {
                    t["startedBy"] == primary
                        && t["lastStatus"] == "STOPPED"
                        && (matches!(
                            t["stopCode"].as_str(),
                            Some("TaskFailedToStart" | "EssentialContainerExited")
                        ) || t["stoppedReason"] == health::FAILED
                            || t["stoppedReason"] == balancers::FAILED)
                        && t["stoppedAt"].as_f64().unwrap_or(0.0) > now() - 5.0
                });
                if !recent_failure {
                    let mut input = request(&doc);
                    input["count"] =
                        json!((desired - usable_current).min(maximum - live.len()).min(10));
                    input["clientToken"] = json!(uuid::Uuid::new_v4().simple().to_string());
                    input["startedBy"] = primary;
                    internal["pending"] = json!({"action":"RunTask","request":input});
                }
            }
            if doc != before || internal != internal_before {
                save(&tx, ctx, &doc, &internal)?;
            }
            let pending = internal["pending"].clone();
            drop(stmt);
            tx.commit()?;
            pending
        }
        }
    };
    if !pending.is_object() {
        return Ok(());
    }
    let action = required(&pending, "action")?;
    #[cfg(feature = "discovery")]
    let result = tasks.dispatch_discovered(ctx, action, &pending["request"], true).await;
    #[cfg(not(feature = "discovery"))]
    let result = tasks.dispatch(ctx, action, &pending["request"], true);
    let mut db = tasks.store.lock()?;
    let tx = db.transaction()?;
    let (mut doc, mut internal) = load(&tx, ctx, cluster, arn)?;
    if internal["pending"] != pending {
        return Ok(());
    }
    internal["pending"] = Value::Null;
    match result {
        Ok(output) => {
            internal["retryAt"] = json!(0);
            if action == "RunTask" {
                let failures = output["failures"].as_array().map_or(0, Vec::len) as u64;
                if failures > 0 {
                    internal["launchFailures"] = json!(internal["launchFailures"].as_u64().unwrap_or(0) + failures);
                }
                event(
                    &mut doc,
                    &format!(
                        "Started {} service task(s)",
                        output["tasks"].as_array().map_or(0, Vec::len)
                    ),
                );
            }
        }
        Err(error) => {
            if action == "RunTask" {
                internal["launchFailures"] = json!(internal["launchFailures"].as_u64().unwrap_or(0) + 1);
            }
            internal["retryAt"] = json!(now() + 5.0);
            event(
                &mut doc,
                &format!("Unable to reconcile service: {}", error.message),
            );
        }
    }
    save(&tx, ctx, &doc, &internal)?;
    tx.commit()?;
    Ok(())
}
