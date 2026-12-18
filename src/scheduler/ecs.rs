use super::*;
use std::collections::BTreeSet;

pub(super) fn validate(ctx: &Context, parameters: &Value) -> Result<(), Error> {
    let definition = required(parameters, "TaskDefinitionArn")?;
    let prefix = format!(
        "arn:{}:ecs:{}:{}:task-definition/",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let name = definition
        .strip_prefix(&prefix)
        .filter(|v| !v.is_empty() && definition.len() <= 1600)
        .ok_or_else(|| invalid("TaskDefinitionArn must identify a local task definition"))?;
    let (family, revision) = name
        .split_once(':')
        .map_or((name, None), |(a, b)| (a, Some(b)));
    if family.is_empty()
        || family.len() > 255
        || !family
            .bytes()
            .all(|v| v.is_ascii_alphanumeric() || b"_-".contains(&v))
        || revision.is_some_and(|v| !v.parse::<u64>().is_ok_and(|v| v > 0))
    {
        return Err(invalid("Invalid task definition ARN"));
    }
    if parameters
        .get("TaskCount")
        .is_some_and(|v| !v.as_u64().is_some_and(|v| (1..=10).contains(&v)))
    {
        return Err(invalid("TaskCount must be between 1 and 10"));
    }
    if let Some(launch) = parameters.get("LaunchType") {
        match launch.as_str() {
            Some("EC2" | "FARGATE") => {}
            Some("EXTERNAL") => return Err(Error::unsupported("ECS external launch type")),
            _ => return Err(invalid("Invalid ECS LaunchType")),
        }
    }
    for (field, min, max) in [
        ("PlatformVersion", 1, 64),
        ("Group", 1, 255),
        ("ReferenceId", 0, 1024),
    ] {
        if parameters
            .get(field)
            .is_some_and(|v| !v.as_str().is_some_and(|v| (min..=max).contains(&v.len())))
        {
            return Err(invalid(format!("Invalid ECS {field}")));
        }
    }
    for field in ["EnableECSManagedTags", "EnableExecuteCommand"] {
        if let Some(value) = parameters.get(field) {
            if !value.is_boolean() {
                return Err(invalid(format!("{field} must be boolean")));
            }
            if field == "EnableExecuteCommand" && value == true {
                return Err(Error::unsupported(&format!("Scheduler ECS {field}")));
            }
        }
    }
    for field in ["PlacementConstraints", "PlacementStrategy"] {
        if let Some(value) = parameters.get(field) {
            let values = value
                .as_array()
                .ok_or_else(|| invalid(format!("{field} must be an array")))?;
            if !values.is_empty() {
                return Err(Error::unsupported(&format!("Scheduler ECS {field}")));
            }
        }
    }
    if parameters
        .get("PropagateTags")
        .is_some_and(|v| v != "TASK_DEFINITION")
    {
        return Err(invalid("PropagateTags must be TASK_DEFINITION"));
    }
    if let Some(strategy) = parameters.get("CapacityProviderStrategy") {
        let values = strategy
            .as_array()
            .filter(|v| v.len() <= 6)
            .ok_or_else(|| invalid("Invalid CapacityProviderStrategy"))?;
        if !values.is_empty() && parameters.get("LaunchType").is_some() {
            return Err(invalid(
                "LaunchType and CapacityProviderStrategy cannot both be set",
            ));
        }
        for value in values {
            if required(value, "capacityProvider")?.len() > 255 {
                return Err(invalid("Invalid capacityProvider"));
            }
            for (field, max) in [("weight", 1000), ("base", 100000)] {
                if value
                    .get(field)
                    .is_some_and(|v| !v.as_u64().is_some_and(|v| v <= max))
                {
                    return Err(invalid(format!("Invalid capacity provider {field}")));
                }
            }
        }
    }
    if let Some(network) = parameters.get("NetworkConfiguration") {
        let config = network
            .get("awsvpcConfiguration")
            .filter(|v| v.is_object())
            .ok_or_else(|| invalid("NetworkConfiguration requires awsvpcConfiguration"))?;
        for (field, maximum, required) in [("Subnets", 16, true), ("SecurityGroups", 5, false)] {
            if (required || config.get(field).is_some())
                && !config[field].as_array().is_some_and(|v| {
                    !v.is_empty()
                        && v.len() <= maximum
                        && v.iter().all(|v| v.as_str().is_some_and(|v| !v.is_empty()))
                })
            {
                return Err(invalid(format!("Invalid awsvpcConfiguration {field}")));
            }
        }
        if config
            .get("AssignPublicIp")
            .is_some_and(|v| v != "ENABLED" && v != "DISABLED")
        {
            return Err(invalid("Invalid AssignPublicIp"));
        }
        if config["AssignPublicIp"] == "ENABLED"
            && parameters["LaunchType"]
                .as_str()
                .is_some_and(|launch| launch != "FARGATE")
        {
            return Err(invalid(
                "AssignPublicIp=ENABLED requires the FARGATE launch type",
            ));
        }
    }
    task_tags(parameters)?;
    Ok(())
}
fn task_tags(parameters: &Value) -> Result<(), Error> {
    let Some(tags) = parameters.get("Tags") else {
        return Ok(());
    };
    let values = tags
        .as_array()
        .filter(|v| v.len() <= 50)
        .ok_or_else(|| invalid("Tags must contain at most fifty ECS tags"))?;
    let mut keys = BTreeSet::new();
    for tag in values {
        let key = required(tag, "key")?;
        if key.chars().count() > 128
            || key.to_ascii_lowercase().starts_with("aws:")
            || !tag["value"]
                .as_str()
                .is_some_and(|v| v.chars().count() <= 256)
            || !keys.insert(key)
            || tag
                .as_object()
                .is_some_and(|v| v.keys().any(|k| k != "key" && k != "value"))
        {
            return Err(invalid("Invalid or duplicate ECS tag"));
        }
    }
    Ok(())
}
#[cfg(any(feature = "ecs", feature = "discovery"))]
pub(super) fn check(request: &Value, response: &Value) -> Result<(), Error> {
    if response["failures"].as_array().is_some_and(|v| !v.is_empty()) {
        return Err(Error::new("TaskAdmissionFailed", response["failures"].to_string()));
    }
    let count = request["count"].as_u64().unwrap_or(1);
    if response["tasks"].as_array().is_none_or(|tasks| tasks.len() as u64 != count) {
        return Err(Error::internal("ECS did not return the requested tasks"));
    }
    Ok(())
}

pub(super) fn request(target: &Value, payload: &str) -> Result<Value, Error> {
    let parameters = &target["EcsParameters"];
    let mut request =
        json!({"cluster":target["Arn"],"taskDefinition":parameters["TaskDefinitionArn"]});
    for (from, to) in [
        ("TaskCount", "count"),
        ("LaunchType", "launchType"),
        ("PlatformVersion", "platformVersion"),
        ("Group", "group"),
        ("CapacityProviderStrategy", "capacityProviderStrategy"),
        ("EnableECSManagedTags", "enableECSManagedTags"),
        ("EnableExecuteCommand", "enableExecuteCommand"),
        ("PropagateTags", "propagateTags"),
        ("ReferenceId", "referenceId"),
        ("Tags", "tags"),
    ] {
        if let Some(value) = parameters.get(from) {
            request[to] = value.clone();
        }
    }
    if let Some(network) = parameters.get("NetworkConfiguration") {
        let mut config = json!({});
        for (from, to) in [
            ("Subnets", "subnets"),
            ("SecurityGroups", "securityGroups"),
            ("AssignPublicIp", "assignPublicIp"),
        ] {
            if let Some(value) = network["awsvpcConfiguration"].get(from) {
                config[to] = value.clone();
            }
        }
        request["networkConfiguration"] = json!({"awsvpcConfiguration":config});
    }
    if target.get("Input").is_some() {
        request["overrides"] = serde_json::from_str::<Value>(payload)
            .map_err(|_| invalid("ECS target input must contain JSON overrides"))?;
        if !request["overrides"].is_object() {
            return Err(invalid("ECS target input must be an overrides object"));
        }
    }
    Ok(request)
}

// Universal targets use SDK PascalCase members, unlike ECS's JSON protocol.
// Each structure is checked before conversion so misspelled settings cannot vanish.
fn sdk_members(value: &Value, shape: &str) -> Result<Value, Error> {
    let fields = value
        .as_object()
        .ok_or_else(|| invalid(format!("{shape} must be an object")))?;
    let allowed: &[&str] = match shape {
        "RunTask" => &[
            "Cluster",
            "TaskDefinition",
            "Count",
            "LaunchType",
            "PlatformVersion",
            "Group",
            "CapacityProviderStrategy",
            "EnableECSManagedTags",
            "EnableExecuteCommand",
            "PropagateTags",
            "ReferenceId",
            "Tags",
            "NetworkConfiguration",
            "Overrides",
            "ClientToken",
            "StartedBy",
        ],
        "NetworkConfiguration" => &["AwsvpcConfiguration"],
        "AwsvpcConfiguration" => &["Subnets", "SecurityGroups", "AssignPublicIp"],
        "CapacityProviderStrategy" => &["CapacityProvider", "Weight", "Base"],
        "Tags" => &["Key", "Value"],
        "Overrides" => &["ContainerOverrides", "Cpu", "Memory"],
        "ContainerOverrides" => &[
            "Name",
            "Command",
            "Environment",
            "Cpu",
            "Memory",
            "MemoryReservation",
        ],
        "Environment" => &["Name", "Value"],
        _ => unreachable!(),
    };
    let mut converted = serde_json::Map::new();
    for (key, value) in fields {
        if !allowed.contains(&key.as_str()) {
            return Err(invalid(format!("Unsupported ECS {shape} field {key}")));
        }
        let value = match key.as_str() {
            "NetworkConfiguration" | "AwsvpcConfiguration" | "Overrides" => {
                sdk_members(value, key)?
            }
            "CapacityProviderStrategy" | "Tags" | "ContainerOverrides" | "Environment" => {
                Value::Array(
                    value
                        .as_array()
                        .ok_or_else(|| invalid(format!("{key} must be an array")))?
                        .iter()
                        .map(|v| sdk_members(v, key))
                        .collect::<Result<_, _>>()?,
                )
            }
            _ => value.clone(),
        };
        let mut name = key.clone();
        name[..1].make_ascii_lowercase();
        converted.insert(name, value);
    }
    Ok(Value::Object(converted))
}

pub(super) fn universal_request(payload: &str) -> Result<Value, Error> {
    let input: Value = serde_json::from_str(payload)
        .map_err(|_| invalid("Universal ECS Input must be a JSON RunTask request object"))?;
    sdk_members(&input, "RunTask")
}

pub(super) fn validate_universal(ctx: &Context, target: &Value) -> Result<(), Error> {
    if target.get("EcsParameters").is_some() {
        return Err(invalid("Put RunTask fields inside universal target Input"));
    }
    let request = universal_request(required(target, "Input")?)?;
    let definition = required(&request, "taskDefinition")?;
    let prefix = format!(
        "arn:{}:ecs:{}:{}:",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let definition = if definition.starts_with("arn:") {
        definition.to_owned()
    } else {
        format!("{prefix}task-definition/{definition}")
    };
    if let Some(cluster) = request.get("cluster") {
        let cluster = cluster
            .as_str()
            .ok_or_else(|| invalid("Cluster must be a string"))?;
        let name = if cluster.starts_with("arn:") {
            cluster
                .strip_prefix(&format!("{prefix}cluster/"))
                .ok_or_else(|| invalid("Cluster must identify a local ECS cluster"))?
        } else {
            cluster
        };
        if name.is_empty()
            || name.len() > 255
            || !name
                .bytes()
                .all(|v| v.is_ascii_alphanumeric() || b"_-".contains(&v))
        {
            return Err(invalid("Invalid ECS Cluster"));
        }
    }
    // Reuse the templated target's limits and local task-definition checks.
    let mut parameters = json!({"TaskDefinitionArn":definition});
    for (from, to) in [
        ("count", "TaskCount"),
        ("launchType", "LaunchType"),
        ("platformVersion", "PlatformVersion"),
        ("group", "Group"),
        ("capacityProviderStrategy", "CapacityProviderStrategy"),
        ("enableECSManagedTags", "EnableECSManagedTags"),
        ("enableExecuteCommand", "EnableExecuteCommand"),
        ("referenceId", "ReferenceId"),
        ("tags", "Tags"),
    ] {
        if let Some(value) = request.get(from) {
            parameters[to] = value.clone();
        }
    }
    if let Some(value) = request.get("propagateTags") {
        if value != "NONE" {
            parameters["PropagateTags"] = value.clone();
        }
    }
    if let Some(network) = request.get("networkConfiguration") {
        let config = network
            .get("awsvpcConfiguration")
            .ok_or_else(|| invalid("NetworkConfiguration requires AwsvpcConfiguration"))?;
        let mut translated = json!({});
        for (from, to) in [
            ("subnets", "Subnets"),
            ("securityGroups", "SecurityGroups"),
            ("assignPublicIp", "AssignPublicIp"),
        ] {
            if let Some(value) = config.get(from) {
                // ECS permits an empty security-group list (the VPC default).
                if from != "securityGroups" || !value.as_array().is_some_and(Vec::is_empty) {
                    translated[to] = value.clone();
                }
            }
        }
        parameters["NetworkConfiguration"] = json!({"awsvpcConfiguration":translated});
    }
    validate(ctx, &parameters)?;
    for (field, limit) in [("clientToken", 64), ("startedBy", 128)] {
        if request.get(field).is_some_and(|v| {
            !v.as_str()
                .is_some_and(|v| !v.is_empty() && v.len() <= limit && v.is_ascii()
                        && (field != "clientToken" || v.bytes().all(|b| b.is_ascii_graphic())))
        }) {
            return Err(invalid(format!("Invalid ECS {field}")));
        }
    }
    if let Some(overrides) = request.get("overrides") {
        if overrides.to_string().chars().count() > 8192 {
            return Err(invalid("Overrides must not exceed 8192 characters"));
        }
        for field in ["cpu", "memory"] {
            if overrides.get(field).is_some_and(|v| {
                !v.as_str()
                    .is_some_and(|v| v.parse::<u64>().is_ok_and(|v| v > 0))
            }) {
                return Err(invalid(format!("Invalid ECS task {field} override")));
            }
        }
        if let Some(containers) = overrides["containerOverrides"].as_array() {
            for container in containers {
                if container.as_object().is_some_and(|v| v.is_empty()) {
                    continue;
                }
                required(container, "name")?;
                for field in ["cpu", "memory", "memoryReservation"] {
                    if container
                        .get(field)
                        .is_some_and(|v| !v.as_u64().is_some_and(|v| field == "cpu" || v > 0))
                    {
                        return Err(invalid("Invalid ECS container resource override"));
                    }
                }
                if container.get("command").is_some_and(|v| {
                    !v.as_array()
                        .is_some_and(|v| v.len() <= 1000 && v.iter().all(Value::is_string))
                }) {
                    return Err(invalid("Command must be an array of strings"));
                }
                if let Some(environment) = container["environment"].as_array() {
                    for variable in environment {
                        required(variable, "name")?;
                        if !variable["value"].is_string() {
                            return Err(invalid("Environment Value must be a string"));
                        }
                    }
                }
            }
        }
    }
    Ok(())
}
