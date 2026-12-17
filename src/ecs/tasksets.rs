//! External-controller task sets share the service's durable dispatch journal.
use super::*;

pub(super) fn external(doc: &Value) -> bool {
    doc["deploymentController"]["type"] == "EXTERNAL"
}
const CONFIG: &[&str] = &[
    "taskDefinition",
    "launchType",
    "capacityProviderStrategy",
    "networkConfiguration",
    "platformVersion",
    "loadBalancers",
    "serviceRegistries",
];

pub(super) fn create_service(
    db: &Connection,
    ctx: &Context,
    input: &Value,
) -> Result<Value, Error> {
    for field in input
        .as_object()
        .ok_or_else(|| invalid("Expected object"))?
        .keys()
    {
        if ![
            "cluster",
            "serviceName",
            "desiredCount",
            "deploymentController",
            "schedulingStrategy",
            "tags",
            "clientToken",
            "enableECSManagedTags",
            "propagateTags",
            "enableExecuteCommand",
        ]
        .contains(&field.as_str())
        {
            return Err(Error::unsupported(&format!(
                "External CreateService {field}; configure the task set instead"
            )));
        }
    }
    if let Some(token) = input.get("clientToken") {
        if !token.as_str().is_some_and(|v| {
            !v.is_empty() && v.len() <= 36 && v.bytes().all(|b| (33..=126).contains(&b))
        }) {
            return Err(invalid("Invalid clientToken"));
        }
    }
    if input["enableExecuteCommand"] == true {
        return Err(Error::unsupported("ECS Exec"));
    }
    let cluster = cluster(db, ctx, input["cluster"].as_str().unwrap_or("default"))?;
    if cluster["status"] != "ACTIVE" {
        return Err(missing_cluster());
    }
    let name = required(input, "serviceName")?;
    valid_name(name, 255)?;
    if input
        .get("schedulingStrategy")
        .is_some_and(|v| v != "REPLICA")
    {
        return Err(invalid("External services require REPLICA scheduling"));
    }
    let cluster_arn = required(&cluster, "clusterArn")?;
    let service_arn = arn(
        ctx,
        "service",
        &format!("{}/{name}", required(&cluster, "clusterName")?),
    );
    let mut parameters = input.clone();
    parameters
        .as_object_mut()
        .ok_or_else(|| invalid("Expected object"))?
        .remove("clientToken");
    parameters["cluster"] = json!(cluster_arn);
    if let Some((doc, private)) = services::load_optional(db, ctx, cluster_arn, &service_arn)? {
        if doc["status"] != "INACTIVE" {
            return if private["createParameters"] == parameters && doc["status"] == "ACTIVE" {
                Ok(json!({"service":doc}))
            } else {
                Err(invalid("Creation of service was not idempotent"))
            };
        }
    }
    let count = input["desiredCount"]
        .as_u64()
        .filter(|n| *n <= 10000)
        .ok_or_else(|| invalid("desiredCount must be between 0 and 10000"))?;
    let mut doc = json!({"serviceArn":service_arn,"serviceName":name,"clusterArn":cluster_arn,"status":"ACTIVE","desiredCount":count,"runningCount":0,"pendingCount":0,"deploymentController":{"type":"EXTERNAL"},"schedulingStrategy":"REPLICA","deployments":[],"taskSets":[],"events":[],"enableExecuteCommand":false,"enableECSManagedTags":false,"propagateTags":"NONE","tags":[],"loadBalancers":[],"serviceRegistries":[],"createdAt":now()});
    if let Some(value) = input.get("tags") {
        doc["tags"] = tags(value)?;
    }
    for field in ["enableECSManagedTags", "enableExecuteCommand"] {
        if let Some(v) = input.get(field) {
            if !v.is_boolean() {
                return Err(invalid(format!("Invalid {field}")));
            }
            doc[field] = v.clone();
        }
    }
    if let Some(v) = input.get("propagateTags") {
        if !matches!(v.as_str(), Some("NONE" | "TASK_DEFINITION" | "SERVICE")) {
            return Err(invalid("Invalid propagateTags"));
        }
        doc["propagateTags"] = v.clone();
    }
    let private = json!({"createParameters":parameters,"pending":null,"retryAt":0,"endpoint":ctx.endpoint,"scalingLifetime":uuid::Uuid::new_v4().to_string(),"scalingRevision":uuid::Uuid::new_v4().to_string(),"taskSetRequests":{}});
    services::save(db, ctx, &doc, &private)?;
    Ok(json!({"service":doc}))
}

pub(super) fn update_service(
    db: &Connection,
    ctx: &Context,
    doc: &mut Value,
    private: &mut Value,
    input: &Value,
) -> Result<Value, Error> {
    for field in input
        .as_object()
        .ok_or_else(|| invalid("Expected object"))?
        .keys()
    {
        if !["cluster", "service", "desiredCount"].contains(&field.as_str()) {
            return Err(Error::unsupported(&format!(
                "External UpdateService {field}; update the task set instead"
            )));
        }
    }
    if let Some(value) = input.get("desiredCount") {
        if !value.as_u64().is_some_and(|n| n <= 10000) {
            return Err(invalid("Invalid desiredCount"));
        }
        doc["desiredCount"] = value.clone();
    }
    private["pending"] = Value::Null;
    private["retryAt"] = json!(0);
    private["scalingRevision"] = json!(uuid::Uuid::new_v4().to_string());
    observe(db, ctx, doc)?;
    services::save(db, ctx, doc, private)?;
    Ok(json!({"service":doc}))
}
fn scale(value: Option<&Value>) -> Result<Value, Error> {
    let default = json!({"value":100.0,"unit":"PERCENT"});
    let value = value.unwrap_or(&default);
    let number = value["value"]
        .as_f64()
        .filter(|n| n.is_finite() && (0.0..=100.0).contains(n))
        .ok_or_else(|| invalid("Scale value must be between 0 and 100"))?;
    if value.get("unit").is_some_and(|v| v != "PERCENT") {
        return Err(invalid("Scale unit must be PERCENT"));
    }
    Ok(json!({"value":number,"unit":"PERCENT"}))
}
fn index(doc: &Value, selected: &str) -> Result<usize, Error> {
    doc["taskSets"]
        .as_array()
        .and_then(|sets| {
            sets.iter()
                .position(|s| s["id"] == selected || s["taskSetArn"] == selected)
        })
        .ok_or_else(|| Error::new("TaskSetNotFoundException", "Task set not found"))
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    discovered: bool,
    network: Option<&Value>,
) -> Result<Value, Error> {
    let cluster = cluster(db, ctx, required(input, "cluster")?)?;
    let (mut doc, mut private) = services::load(
        db,
        ctx,
        required(&cluster, "clusterArn")?,
        required(input, "service")?,
    )?;
    if !external(&doc) {
        return Err(Error::new(
            "UnsupportedFeatureException",
            "Task sets require an EXTERNAL deployment controller",
        ));
    }
    if doc["status"] != "ACTIVE" {
        return Err(Error::new(
            "ServiceNotActiveException",
            "Service is not active",
        ));
    }
    observe(db, ctx, &mut doc)?;
    if action == "DescribeTaskSets" {
        let include = includes(input, &["TAGS"])?;
        let selected = input
            .get("taskSets")
            .map(|v| strings(v, 10))
            .transpose()?
            .unwrap_or_default();
        let mut sets = Vec::new();
        let mut failures = Vec::new();
        if selected.is_empty() {
            sets = doc["taskSets"].as_array().expect("sets").clone();
        } else {
            for id in selected {
                match index(&doc, &id) {
                    Ok(i) => sets.push(doc["taskSets"][i].clone()),
                    Err(_) => failures.push(json!({"arn":id,"reason":"MISSING"})),
                }
            }
        }
        if !include.contains(&"TAGS") {
            for set in &mut sets {
                set.as_object_mut().expect("set").remove("tags");
            }
        }
        return Ok(json!({"taskSets":sets,"failures":failures}));
    }
    let output = if action == "CreateTaskSet" {
        let mut parameters = input.clone();
        parameters
            .as_object_mut()
            .expect("object")
            .remove("clientToken");
        parameters["cluster"] = doc["clusterArn"].clone();
        parameters["service"] = doc["serviceArn"].clone();
        if let Some(token) = input.get("clientToken") {
            let token = token
                .as_str()
                .filter(|v| !v.is_empty() && v.len() <= 36)
                .ok_or_else(|| invalid("Invalid clientToken"))?;
            if let Some(saved) = private["taskSetRequests"].get(token) {
                if saved["parameters"] != parameters {
                    return Err(Error::new(
                        "ConflictException",
                        "Client token already used with different parameters",
                    ));
                }
                return Ok(json!({"taskSet":doc["taskSets"][index(&doc,required(saved,"id")?)?]}));
            }
        }
        let definition = definitions::load(db, ctx, required(input, "taskDefinition")?)?;
        if definition["status"] != "ACTIVE" {
            return Err(invalid("Task definition must be ACTIVE"));
        }
        for field in ["loadBalancers", "serviceRegistries"] {
            if input
                .get(field)
                .is_some_and(|v| !v.as_array().is_some_and(Vec::is_empty))
            {
                return Err(Error::unsupported(&format!("External task-set {field}")));
            }
        }
        let mut settings = input.clone();
        settings["capacityProviderStrategy"] = capacity::resolve(db, ctx, &cluster, input)?;
        runtime::validate_run(db, ctx, &settings, &definition)?;
        secrets::validate_sources(db, &definition, discovered)?;
        credentials::validate_source(db, &definition, discovered)?;
        let network = network::checked(db, &definition, network)?;
        if definition["networkMode"] == "awsvpc" {
            network::resources(db, ctx, &settings, network)?;
        }
        let id = format!("ecs-svc/{}", uuid::Uuid::new_v4().simple());
        let task_arn = arn(
            ctx,
            "task-set",
            &format!(
                "{}/{}/{}",
                required(&cluster, "clusterName")?,
                required(&doc, "serviceName")?,
                id
            ),
        );
        let mut set = json!({"id":id,"taskSetArn":task_arn,"serviceArn":doc["serviceArn"],"clusterArn":doc["clusterArn"],"status":"ACTIVE","taskDefinition":definition["taskDefinitionArn"],"scale":scale(input.get("scale"))?,"computedDesiredCount":0,"runningCount":0,"pendingCount":0,"createdAt":now(),"updatedAt":now(),"stabilityStatus":"STABILIZING","stabilityStatusAt":now(),"loadBalancers":[],"serviceRegistries":[],"tags":[]});
        for field in [
            "launchType",
            "capacityProviderStrategy",
            "networkConfiguration",
            "platformVersion",
            "externalId",
        ] {
            if let Some(v) = settings.get(field) {
                set[field] = v.clone();
            }
        }
        if set.get("launchType").is_none()
            && set["capacityProviderStrategy"]
                .as_array()
                .is_none_or(Vec::is_empty)
        {
            set["launchType"] = json!("EC2");
        }
        if let Some(v) = input.get("tags") {
            set["tags"] = tags(v)?;
        }
        if let Some(token) = input["clientToken"].as_str() {
            private["taskSetRequests"][token] = json!({"parameters":parameters,"id":id});
        }
        doc["taskSets"].as_array_mut().expect("sets").push(set);
        let i = doc["taskSets"].as_array().expect("sets").len() - 1;
        observe(db, ctx, &mut doc)?;
        doc["taskSets"][i].clone()
    } else {
        let selected = required(
            input,
            if action == "UpdateServicePrimaryTaskSet" {
                "primaryTaskSet"
            } else {
                "taskSet"
            },
        )?;
        let i = index(&doc, selected)?;
        if doc["taskSets"][i]["status"] == "DRAINING" {
            return Err(invalid("Task set is draining"));
        }
        match action {
            "UpdateTaskSet" => {
                doc["taskSets"][i]["scale"] = scale(Some(&input["scale"]))?;
            }
            "DeleteTaskSet" => {
                if input.get("force").is_some_and(|v| !v.is_boolean()) {
                    return Err(invalid("force must be boolean"));
                }
                if doc["taskSets"][i]["computedDesiredCount"] != 0 && input["force"] != true {
                    return Err(invalid("Scale the task set to zero or set force=true"));
                }
                doc["taskSets"][i]["status"] = json!("DRAINING");
            }
            "UpdateServicePrimaryTaskSet" => {
                for set in doc["taskSets"].as_array_mut().expect("sets") {
                    if set["status"] == "PRIMARY" {
                        set["status"] = json!("ACTIVE");
                    }
                }
                doc["taskSets"][i]["status"] = json!("PRIMARY");
                let set = doc["taskSets"][i].clone();
                for field in CONFIG {
                    doc.as_object_mut().expect("service").remove(*field);
                    if let Some(v) = set.get(*field) {
                        doc[*field] = v.clone();
                    }
                }
            }
            _ => return Err(Error::unsupported(action)),
        }
        doc["taskSets"][i]["updatedAt"] = json!(now());
        observe(db, ctx, &mut doc)?;
        doc["taskSets"][i].clone()
    };
    private["pending"] = Value::Null;
    private["retryAt"] = json!(0);
    services::save(db, ctx, &doc, &private)?;
    Ok(json!({"taskSet":output}))
}

pub(super) fn observe(db: &Connection, ctx: &Context, doc: &mut Value) -> Result<(), Error> {
    let all = tasks(db, ctx, doc)?;
    let desired = doc["desiredCount"].as_u64().unwrap_or(0);
    let active = doc["status"] == "ACTIVE";
    let mut running = 0;
    let mut pending = 0;
    for set in doc["taskSets"].as_array_mut().expect("sets") {
        let count = if active && set["status"] != "DRAINING" {
            (desired as f64 * set["scale"]["value"].as_f64().unwrap_or(0.0) / 100.0).ceil() as u64
        } else {
            0
        };
        set["computedDesiredCount"] = json!(count);
        let live = all
            .iter()
            .filter(|t| t["startedBy"] == set["id"] && t["lastStatus"] != "STOPPED")
            .collect::<Vec<_>>();
        let r = live.iter().filter(|t| t["lastStatus"] == "RUNNING").count();
        let p = live.iter().filter(|t| t["lastStatus"] == "PENDING").count();
        set["runningCount"] = json!(r);
        set["pendingCount"] = json!(p);
        running += r;
        pending += p;
        let status = if r as u64 == count
            && live.len() == r
            && live
                .iter()
                .all(|t| t["desiredStatus"] == "RUNNING" && t["healthStatus"] != "UNHEALTHY")
        {
            "STEADY_STATE"
        } else {
            "STABILIZING"
        };
        if set["stabilityStatus"] != status {
            set["stabilityStatus"] = json!(status);
            set["stabilityStatusAt"] = json!(now());
        }
    }
    doc["runningCount"] = json!(running);
    doc["pendingCount"] = json!(pending);
    Ok(())
}
fn tasks(db: &Connection, ctx: &Context, doc: &Value) -> Result<Vec<Value>, Error> {
    let mut stmt=db.prepare("SELECT document FROM ecs_tasks WHERE account=?1 AND region=?2 AND cluster=?3 AND json_extract(internal,'$.serviceArn')=?4 ORDER BY rowid")?;
    let rows = stmt
        .query_map(
            params![
                ctx.account,
                ctx.region,
                required(doc, "clusterArn")?,
                required(doc, "serviceArn")?
            ],
            |r| r.get::<_, String>(0),
        )?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(|s| serde_json::from_str(&s).map_err(Into::into))
        .collect()
}
pub(super) fn prepare(
    db: &Connection,
    ctx: &Context,
    doc: &mut Value,
    private: &mut Value,
) -> Result<Value, Error> {
    if private["retryAt"].as_f64().unwrap_or(0.0) > now() {
        return Ok(Value::Null);
    }
    if private["pending"].is_object() {
        return Ok(private["pending"].clone());
    }
    let before = doc.clone();
    let private_before = private.clone();
    observe(db, ctx, doc)?;
    let all = tasks(db, ctx, doc)?;
    for set in doc["taskSets"].as_array().expect("sets") {
        let live = all
            .iter()
            .filter(|t| t["startedBy"] == set["id"] && t["lastStatus"] != "STOPPED")
            .collect::<Vec<_>>();
        let current = live
            .iter()
            .filter(|t| t["desiredStatus"] == "RUNNING")
            .collect::<Vec<_>>();
        let desired = set["computedDesiredCount"].as_u64().unwrap_or(0) as usize;
        if let Some(task) = current
            .iter()
            .find(|t| current.len() > desired || t["healthStatus"] == "UNHEALTHY")
        {
            private["pending"] = json!({"action":"StopTask","request":{"cluster":doc["clusterArn"],"task":task["taskArn"],"reason":"External task set reconciliation"}});
            break;
        }
        let recent_failure = all.iter().any(|t| {
            t["startedBy"] == set["id"]
                && t["lastStatus"] == "STOPPED"
                && t["stoppedAt"].as_f64().unwrap_or(0.0) > now() - 5.0
        });
        if current.len() < desired && !recent_failure {
            let mut source = doc.clone();
            for field in CONFIG {
                source.as_object_mut().expect("service").remove(*field);
                if let Some(v) = set.get(*field) {
                    source[*field] = v.clone();
                }
            }
            let mut request = services::request(&source);
            request["startedBy"] = set["id"].clone();
            request["count"] = json!((desired - current.len()).min(10));
            request["clientToken"] = json!(uuid::Uuid::new_v4().simple().to_string());
            private["pending"] = json!({"action":"RunTask","request":request});
            break;
        }
    }
    doc["taskSets"].as_array_mut().expect("sets").retain(|s| {
        s["status"] != "DRAINING"
            || all
                .iter()
                .any(|t| t["startedBy"] == s["id"] && t["lastStatus"] != "STOPPED")
    });
    if doc["status"] == "DRAINING" && all.iter().all(|t| t["lastStatus"] == "STOPPED") {
        doc["status"] = json!("INACTIVE");
    }
    if *doc != before || *private != private_before {
        services::save(db, ctx, doc, private)?;
    }
    Ok(private["pending"].clone())
}

pub(super) fn resource(
    db: &Connection,
    ctx: &Context,
    resource: &str,
) -> Result<(Value, Value, usize), Error> {
    let saved:Option<(String,String)>=db.query_row("SELECT document,internal FROM ecs_services WHERE account=?1 AND region=?2 AND EXISTS(SELECT 1 FROM json_each(document,'$.taskSets') WHERE json_extract(value,'$.taskSetArn')=?3)",params![ctx.account,ctx.region,resource],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let (doc, private) =
        saved.ok_or_else(|| Error::new("TaskSetNotFoundException", "Task set not found"))?;
    let doc: Value = serde_json::from_str(&doc)?;
    let i = index(&doc, resource)?;
    Ok((doc, serde_json::from_str(&private)?, i))
}
