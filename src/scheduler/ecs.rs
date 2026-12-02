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
