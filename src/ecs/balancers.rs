use super::*;
use crate::elbv2_catalog as catalog;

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
) -> Result<(), Error> {
    let bindings = service["loadBalancers"]
        .as_array()
        .filter(|v| v.len() <= 5)
        .ok_or_else(|| invalid("Specify at most five service load balancers"))?;
    if bindings.is_empty() {
        return Ok(());
    }
    if !cfg!(feature = "elbv2") {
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
    let mut groups = BTreeSet::new();
    for binding in bindings {
        if !binding.is_object()
            || binding.as_object().expect("binding").keys().any(|k| {
                !matches!(
                    k.as_str(),
                    "targetGroupArn" | "containerName" | "containerPort"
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
        let (group, _) =
            catalog::load(db, ctx, "targetgroup", arn).map_err(|e| invalid(e.message))?;
        if group["TargetType"] != "ip" || group["VpcId"] != subnets[0]["vpcId"] {
            return Err(invalid(
                "awsvpc services require an IP target group in the task VPC",
            ));
        }
        if catalog::associations(db, ctx, arn)?.is_empty() {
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
    Ok(())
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
    if !configured(internal)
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
    if !configured(internal) {
        return Ok(None);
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
