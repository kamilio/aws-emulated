use super::*;
use crate::elbv2_catalog as catalog;
#[cfg(feature = "discovery")]
pub(super) mod discovered;

pub(super) fn remote(internal: &Value) -> bool {
    internal["balancerSource"] == "elbv2"
}
pub(super) fn source(db: &Connection, saved: Option<&Value>) -> Result<String, Error> {
    if let Some(saved) = saved {
        return Ok(saved["balancerSource"].as_str().unwrap_or("local").into());
    }
    let local: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='elbv2_resources')",
        [],
        |r| r.get(0),
    )?;
    Ok(if local { "local" } else { "elbv2" }.into())
}

pub(super) const FAILED: &str = "Task failed load balancer health checks";
pub(super) fn configured(value: &Value) -> bool {
    value["loadBalancers"]
        .as_array()
        .is_some_and(|v| !v.is_empty())
}
pub(super) fn validate(
    db: &Connection,
    ctx: &Context,
    service: &Value,
    definition: &Value,
    network: Option<&Value>,
    binding: &Value,
    checked: Option<&Value>,
) -> Result<Option<String>, Error> {
    let bindings = service["loadBalancers"]
        .as_array()
        .filter(|v| v.len() <= 5)
        .ok_or_else(|| invalid("Specify at most five service load balancers"))?;
    if bindings.is_empty() {
        return Ok(None);
    }
    if !remote(binding) && !cfg!(feature = "elbv2") {
        return Err(Error::unsupported(
            "ECS load balancers require the ELBv2 module",
        ));
    }
    if definition["networkMode"] != "awsvpc" {
        return Err(Error::unsupported(
            "ECS load balancers currently require awsvpc IP targets",
        ));
    }
    let subnets = network::resources(db, ctx, service, network)?;
    let checked = if remote(binding) {
        Some(
            checked
                .filter(|v| {
                    v["bindings"] == service["loadBalancers"]
                        && v["definition"] == definition["taskDefinitionArn"]
                        && v["networkConfiguration"] == service["networkConfiguration"]
                        && v["lifetime"] == binding["scalingLifetime"]
                })
                .ok_or_else(|| {
                    Error::new(
                        "ConflictException",
                        "ECS load balancer configuration changed or requires discovered validation",
                    )
                })?,
        )
    } else {
        None
    };
    let mut groups = BTreeSet::new();
    for binding in bindings {
        if !binding.is_object()
            || binding.as_object().expect("binding").keys().any(|k| {
                !matches!(
                    k.as_str(),
                    "targetGroupArn" | "containerName" | "containerPort" | "advancedConfiguration"
                )
            })
        {
            return Err(Error::unsupported(
                "ECS classic or advanced load balancer configuration",
            ));
        }
        let arn = required(binding, "targetGroupArn")?;
        if !groups.insert(arn) {
            return Err(invalid("Duplicate target group"));
        }
        let group = if let Some(checked) = checked {
            checked["groups"][arn].clone()
        } else {
            catalog::load(db, ctx, "targetgroup", arn)
                .map_err(|e| invalid(e.message))?
                .0
        };
        if group["TargetType"] != "ip" || group["VpcId"] != subnets[0]["vpcId"] {
            return Err(invalid(
                "awsvpc services require an IP target group in the task VPC",
            ));
        }
        if checked.map_or_else(
            || catalog::associations(db, ctx, arn).map(|v| v.is_empty()),
            |v| {
                Ok(v["groups"][arn]["LoadBalancerArns"]
                    .as_array()
                    .is_none_or(Vec::is_empty))
            },
        )? {
            return Err(invalid("The target group has no associated load balancer"));
        }
        let name = required(binding, "containerName")?;
        let container = definition["containerDefinitions"]
            .as_array()
            .expect("containers")
            .iter()
            .find(|c| c["name"] == name)
            .ok_or_else(|| invalid("Load balancer container not found"))?;
        let port = binding["containerPort"]
            .as_u64()
            .filter(|v| (1..=65535).contains(v))
            .ok_or_else(|| invalid("Invalid load balancer container port"))?;
        if !container["portMappings"]
            .as_array()
            .expect("ports")
            .iter()
            .any(|p| p["containerPort"] == port && p["protocol"] == "tcp")
        {
            return Err(invalid(
                "Load balancer port must match a container TCP port mapping",
            ));
        }
    }
    if bindings.iter().any(|v| v.get("advancedConfiguration").is_some()) {
        if checked.is_none() {
            catalog::deployments::validate(db, ctx, &service["loadBalancers"], required(&subnets[0], "vpcId")?)?;
            catalog::deployments::validate_owner(db, ctx, required(service, "serviceArn")?, &service["loadBalancers"])?;
        }
    }
    checked
        .map(|v| required(v, "token").map(str::to_owned))
        .transpose()
}
fn context(task: &Value) -> Context {
    let arn = task["taskArn"].as_str().expect("task ARN");
    Context {
        account: arn.split(':').nth(4).unwrap_or_default().into(),
        region: arn.split(':').nth(3).unwrap_or_default().into(),
        endpoint: String::new(),
        access_key: String::new(),
        identity: None,
    }
}
fn request(binding: &Value, internal: &Value) -> Value {
    json!({"TargetGroupArn":binding["targetGroupArn"],"Targets":[{"Id":internal["network"]["privateIp"],"Port":binding["containerPort"].as_u64().expect("port").to_string()}]})
}
pub(super) fn register(db: &Connection, task: &Value, internal: &Value) -> Result<(), Error> {
    if remote(internal)
        || !configured(internal)
        || task["lastStatus"] != "RUNNING"
        || task["desiredStatus"] != "RUNNING"
    {
        return Ok(());
    }
    let ctx = context(task);
    for binding in internal["loadBalancers"].as_array().expect("bindings") {
        catalog::targets(db, &ctx, "RegisterTargets", &request(binding, internal))?;
    }
    Ok(())
}
pub(super) fn status(
    db: &Connection,
    ctx: &Context,
    internal: &Value,
) -> Result<Option<&'static str>, Error> {
    if internal["expressProbe"].is_null() && !configured(internal) {
        return Ok(None);
    }
    if internal["expressProbe"].is_string() || remote(internal) {
        return Ok(Some(match internal["balancerHealth"].as_str() {
            Some("HEALTHY") => "HEALTHY",
            Some("UNHEALTHY") => "UNHEALTHY",
            _ => "UNKNOWN",
        }));
    }
    if !cfg!(feature = "elbv2") {
        return Ok(Some("UNKNOWN"));
    }
    let mut healthy = true;
    for binding in internal["loadBalancers"].as_array().expect("bindings") {
        let result =
            match catalog::targets(db, ctx, "DescribeTargetHealth", &request(binding, internal)) {
                Ok(value) => value,
                Err(error) if error.code == "TargetGroupNotFound" => return Ok(Some("UNHEALTHY")),
                Err(error) => return Err(error),
            };
        let state = &result["TargetHealthDescriptions"][0]["TargetHealth"]["State"];
        if state == "unhealthy" || state == "unused" {
            return Ok(Some("UNHEALTHY"));
        }
        healthy &= state == "healthy";
    }
    Ok(Some(if healthy { "HEALTHY" } else { "UNKNOWN" }))
}
pub(super) fn drain(tasks: &Tasks, task: &Value, internal: &Value) -> Result<bool, Error> {
    if !configured(internal) || task["desiredStatus"] != "STOPPED" {
        return Ok(false);
    }
    let ctx = context(task);
    let mut db = tasks.store.lock()?;
    let tx = db.transaction()?;
    let mut draining = false;
    for binding in internal["loadBalancers"].as_array().expect("bindings") {
        let request = request(binding, internal);
        match catalog::targets(&tx, &ctx, "DeregisterTargets", &request) {
            Ok(_) => {}
            Err(error) if error.code == "TargetGroupNotFound" => continue,
            Err(error) => return Err(error),
        }
        let state = catalog::targets(&tx, &ctx, "DescribeTargetHealth", &request)?;
        draining |= state["TargetHealthDescriptions"][0]["TargetHealth"]["State"] == "draining";
    }
    tx.commit()?;
    Ok(draining)
}
