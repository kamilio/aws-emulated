use super::*;

pub(super) fn resolve(
    db: &Connection,
    ctx: &Context,
    name: &str,
    config: &mut Value,
) -> Result<(), Error> {
    let definition = if config.get("taskDefinitionArn").is_some() {
        for field in [
            "primaryContainer",
            "executionRoleArn",
            "taskRoleArn",
            "cpu",
            "memory",
            "cpuArchitecture",
        ] {
            if config.get(field).is_some() {
                return Err(invalid(format!(
                    "{field} cannot be supplied with taskDefinitionArn"
                )));
            }
        }
        let definition = definitions::load(db, ctx, required(config, "taskDefinitionArn")?)?;
        if definition["status"] != "ACTIVE"
            || definition["networkMode"] != "awsvpc"
            || !definition["compatibilities"]
                .as_array()
                .is_some_and(|values| values.iter().any(|v| v == "FARGATE"))
        {
            return Err(invalid(
                "Express services require an active Fargate task definition using awsvpc",
            ));
        }
        definition
    } else {
        let mut primary = config
            .get("primaryContainer")
            .cloned()
            .filter(Value::is_object)
            .ok_or_else(|| invalid("primaryContainer or taskDefinitionArn is required"))?;
        required(&primary, "image")?;
        if primary.get("containerPort").is_none() {
            primary["containerPort"] = json!(80);
        }
        let port = primary["containerPort"]
            .as_u64()
            .filter(|port| (1..=65535).contains(port))
            .ok_or_else(|| invalid("containerPort must be between 1 and 65535"))?;
        let mut container = json!({
            "name": "Main", "image": primary["image"], "essential": true,
            "portMappings": [{"name": "http", "containerPort": port, "protocol": "tcp"}]
        });
        for field in ["command", "environment", "secrets", "repositoryCredentials"] {
            if let Some(value) = primary.get(field) {
                container[field] = value.clone();
            }
        }
        if let Some(command) = primary.get("command") {
            if !command
                .as_array()
                .is_some_and(|values| values.iter().all(Value::is_string))
            {
                return Err(invalid("command must be a list of strings"));
            }
        }
        if let Some(credentials) = primary.get("repositoryCredentials") {
            required(credentials, "credentialsParameter")?;
        }
        if let Some(logs) = primary.get("awsLogsConfiguration") {
            container["logConfiguration"] = json!({
                "logDriver": "awslogs",
                "options": {
                    "awslogs-group": required(logs, "logGroup")?,
                    "awslogs-stream-prefix": required(logs, "logStreamPrefix")?,
                    "awslogs-region": ctx.region
                }
            });
        }
        let mut definition = json!({
            "family": name, "networkMode": "awsvpc", "requiresCompatibilities": ["FARGATE"],
            "cpu": config.get("cpu").cloned().unwrap_or(json!("256")),
            "memory": config.get("memory").cloned().unwrap_or(json!("512")),
            "runtimePlatform": {
                "cpuArchitecture": config.get("cpuArchitecture").cloned().unwrap_or(json!("X86_64")),
                "operatingSystemFamily": "LINUX"
            },
            "containerDefinitions": [container]
        });
        for field in ["executionRoleArn", "taskRoleArn"] {
            if config.get(field).is_some() {
                definition[field] = json!(required(config, field)?);
            }
        }
        definitions::handle(db, ctx, "RegisterTaskDefinition", &definition)?["taskDefinition"]
            .clone()
    };
    let container = definition["containerDefinitions"]
        .as_array()
        .and_then(|containers| {
            containers
                .iter()
                .find(|container| container["name"] == "Main")
        })
        .ok_or_else(|| invalid("Express task definitions require a container named Main"))?;
    let mappings = container["portMappings"]
        .as_array()
        .filter(|mappings| mappings.len() == 1)
        .ok_or_else(|| invalid("The Main container must have exactly one TCP port mapping"))?;
    let mapping = &mappings[0];
    if mapping["protocol"] != "tcp" {
        return Err(invalid("The Main container port mapping must use TCP"));
    }
    required(mapping, "name")?;
    let port = mapping["containerPort"]
        .as_u64()
        .filter(|port| (1..=65535).contains(port))
        .ok_or_else(|| invalid("The Main container must have a valid container port"))?;
    if let Some(requested) = config.get_mut("primaryContainer") {
        requested["containerPort"] = json!(port);
    } else {
        let mut primary = json!({"image": container["image"], "containerPort": port});
        for field in ["command", "environment", "secrets", "repositoryCredentials"] {
            if let Some(value) = container.get(field) {
                primary[field] = value.clone();
            }
        }
        if container["logConfiguration"]["logDriver"] == "awslogs" {
            let options = &container["logConfiguration"]["options"];
            primary["awsLogsConfiguration"] = json!({
                "logGroup": options["awslogs-group"],
                "logStreamPrefix": options["awslogs-stream-prefix"]
            });
        }
        config["primaryContainer"] = primary;
    }
    for field in [
        "executionRoleArn",
        "taskRoleArn",
        "cpu",
        "memory",
        "taskDefinitionArn",
    ] {
        if let Some(value) = definition.get(field) {
            config[field] = value.clone();
        }
    }
    if let Some(architecture) = definition["runtimePlatform"].get("cpuArchitecture") {
        config["cpuArchitecture"] = architecture.clone();
    }
    Ok(())
}
