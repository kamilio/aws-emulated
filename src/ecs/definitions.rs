use super::*;

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "RegisterTaskDefinition" => {
            let family = required(input, "family")?;
            valid_name(family, 255)?;
            let mut value = input.clone();
            validate(&mut value)?;
            let revision:i64=db.query_row("SELECT coalesce(max(revision),0)+1 FROM ecs_task_definitions WHERE account=?1 AND region=?2 AND family=?3",params![ctx.account,ctx.region,family],|r|r.get(0))?;
            value["taskDefinitionArn"] =
                json!(arn(ctx, "task-definition", &format!("{family}:{revision}")));
            value["revision"] = json!(revision);
            value["status"] = json!("ACTIVE");
            value["registeredAt"] = json!(now());
            value["registeredBy"] = ctx
                .identity
                .as_ref()
                .and_then(|v| v.get("Arn"))
                .cloned()
                .unwrap_or(json!(format!("arn:aws:iam::{}:root", ctx.account)));
            value["tags"] = if let Some(value) = input.get("tags") {
                tags(value)?
            } else {
                json!([])
            };
            db.execute("INSERT INTO ecs_task_definitions(account,region,arn,family,revision,document) VALUES (?1,?2,?3,?4,?5,?6)",params![ctx.account,ctx.region,required(&value,"taskDefinitionArn")?,family,revision,value.to_string()])?;
            let tags = value
                .as_object_mut()
                .expect("definition")
                .remove("tags")
                .expect("tags");
            Ok(json!({"taskDefinition":value,"tags":tags}))
        }
        "DescribeTaskDefinition" | "DeregisterTaskDefinition" => {
            let mut value = load(db, ctx, required(input, "taskDefinition")?)?;
            let include = includes(input, &["TAGS"])?;
            if action == "DeregisterTaskDefinition" && value["status"] == "ACTIVE" {
                value["status"] = json!("INACTIVE");
                value["deregisteredAt"] = json!(now());
                save(db, ctx, &value)?;
            }
            let tags = value
                .as_object_mut()
                .expect("definition")
                .remove("tags")
                .unwrap_or(json!([]));
            let mut result = json!({"taskDefinition":value});
            if include.contains(&"TAGS") {
                result["tags"] = tags;
            }
            Ok(result)
        }
        "ListTaskDefinitions" | "ListTaskDefinitionFamilies" => {
            let families = action == "ListTaskDefinitionFamilies";
            let status = input
                .get("status")
                .map_or(Ok(if families { "ALL" } else { "ACTIVE" }), |v| {
                    v.as_str().ok_or_else(|| invalid("Invalid status"))
                })?;
            if !matches!(status, "ACTIVE" | "INACTIVE")
                && !(families && status == "ALL")
                && !(!families && status == "DELETE_IN_PROGRESS")
            {
                return Err(invalid("Invalid status"));
            }
            let prefix = input.get("familyPrefix").map_or(Ok(""), |v| {
                v.as_str().ok_or_else(|| invalid("Invalid familyPrefix"))
            })?;
            let sort = input.get("sort").map_or(Ok("ASC"), |v| {
                v.as_str().ok_or_else(|| invalid("Invalid sort"))
            })?;
            if !matches!(sort, "ASC" | "DESC") {
                return Err(invalid("Invalid sort"));
            }
            let mut stmt=db.prepare("SELECT document FROM ecs_task_definitions WHERE account=?1 AND region=?2 AND deleted=0 ORDER BY family,revision")?;
            let docs = stmt
                .query_map(params![ctx.account, ctx.region], |row| {
                    row.get::<_, String>(0)
                })?
                .collect::<Result<Vec<_>, _>>()?;
            let mut values = vec![];
            let mut family_status = std::collections::BTreeMap::new();
            for saved in docs {
                let value: Value = serde_json::from_str(&saved)?;
                let name = required(&value, "family")?;
                if families {
                    if name.starts_with(prefix) {
                        *family_status.entry(name.to_owned()).or_insert(false) |=
                            value["status"] == "ACTIVE";
                    }
                } else if value["status"] == status && (prefix.is_empty() || name == prefix) {
                    values.push(value["taskDefinitionArn"].clone());
                }
            }
            if families {
                values = family_status
                    .into_iter()
                    .filter(|(_, active)| {
                        status == "ALL"
                            || (*active && status == "ACTIVE")
                            || (!*active && status == "INACTIVE")
                    })
                    .map(|(name, _)| json!(name))
                    .collect();
            }
            if sort == "DESC" {
                values.reverse();
            }
            page(
                ctx,
                action,
                input,
                if action == "ListTaskDefinitionFamilies" {
                    "families"
                } else {
                    "taskDefinitionArns"
                },
                values,
            )
        }
        "DeleteTaskDefinitions" => {
            let names = strings(&input["taskDefinitions"], 10)?;
            if names.is_empty() {
                return Err(invalid("taskDefinitions cannot be empty"));
            }
            let mut deleted = vec![];
            let mut failures = vec![];
            for name in names {
                match load(db,ctx,&name) {
                    Ok(mut value) if value["status"]=="INACTIVE"=>{
                        value["status"]=json!("DELETE_IN_PROGRESS");value["deleteRequestedAt"]=json!(now());
                        save(db,ctx,&value)?;
                        purge(db)?;
                        value.as_object_mut().expect("definition").remove("tags");deleted.push(value);
                    }
                    Ok(_)=>failures.push(json!({"arn":name,"reason":"CLIENT_ERROR","detail":"The task definition must be INACTIVE before deletion"})),
                    Err(error) if error.code=="ClientException"=>failures.push(json!({"arn":name,"reason":"MISSING"})),
                    Err(error)=>return Err(error),
                }
            }
            Ok(json!({"taskDefinitions":deleted,"failures":failures}))
        }
        _ => Err(Error::unsupported(action)),
    }
}

// A service can scale even while its definition is pending deletion. Retain
// every referenced deployment until its service and tasks release it.
pub(super) fn purge(db: &Connection) -> Result<(), Error> {
    db.execute("UPDATE ecs_task_definitions SET deleted=1
        WHERE deleted=0 AND json_extract(document,'$.status')='DELETE_IN_PROGRESS'
        AND NOT EXISTS(SELECT 1 FROM ecs_tasks
            WHERE json_extract(ecs_tasks.document,'$.taskDefinitionArn')=ecs_task_definitions.arn
            AND json_extract(ecs_tasks.document,'$.lastStatus')!='STOPPED')
        AND NOT EXISTS(SELECT 1 FROM ecs_services, json_each(ecs_services.document,'$.deployments') AS deployment
            WHERE json_extract(ecs_services.document,'$.status')!='INACTIVE'
            AND json_extract(deployment.value,'$.taskDefinition')=ecs_task_definitions.arn)", [])?;
    Ok(())
}

pub(super) fn load(db: &Connection, ctx: &Context, name: &str) -> Result<Value, Error> {
    let name = if name.starts_with("arn:") {
        name.strip_prefix(&arn(ctx, "task-definition", ""))
            .ok_or_else(missing)?
    } else {
        name
    };
    let (family, revision) = match name.rsplit_once(':') {
        Some((family, revision)) => (
            family,
            Some(
                revision
                    .parse::<i64>()
                    .ok()
                    .filter(|n| *n > 0)
                    .ok_or_else(missing)?,
            ),
        ),
        None => (name, None),
    };
    let saved:Option<String>=db.query_row("SELECT document FROM ecs_task_definitions WHERE account=?1 AND region=?2 AND family=?3 AND deleted=0 AND ((?4 IS NULL AND json_extract(document,'$.status')='ACTIVE') OR revision=?4) ORDER BY revision DESC LIMIT 1",params![ctx.account,ctx.region,family,revision],|r|r.get(0)).optional()?;
    serde_json::from_str(&saved.ok_or_else(missing)?).map_err(Into::into)
}
pub(super) fn save(db: &Connection, ctx: &Context, value: &Value) -> Result<(), Error> {
    db.execute(
        "UPDATE ecs_task_definitions SET document=?1 WHERE account=?2 AND region=?3 AND arn=?4",
        params![
            value.to_string(),
            ctx.account,
            ctx.region,
            required(value, "taskDefinitionArn")?
        ],
    )?;
    Ok(())
}
fn missing() -> Error {
    Error::new("ClientException", "Unable to describe task definition")
}

fn validate(value: &mut Value) -> Result<(), Error> {
    let network = value
        .get("networkMode")
        .map_or(Ok("bridge"), |v| {
            v.as_str().ok_or_else(|| invalid("Invalid network mode"))
        })?
        .to_owned();
    if !matches!(network.as_str(), "bridge" | "host" | "awsvpc" | "none") {
        return Err(invalid("Invalid network mode"));
    }
    value["networkMode"] = json!(network);
    for field in ["cpu", "memory"] {
        if let Some(raw) = value.get(field) {
            let raw = raw
                .as_str()
                .ok_or_else(|| invalid(format!("Invalid {field}")))?
                .trim()
                .to_ascii_lowercase();
            let suffix = if field == "cpu" { "vcpu" } else { "gb" };
            let number = if let Some(raw) = raw.strip_suffix(suffix) {
                raw.trim().parse::<f64>().map(|n| n * 1024.0).ok()
            } else {
                raw.parse::<u32>().map(f64::from).ok()
            };
            let number = number
                .filter(|n| n.is_finite() && *n > 0.0 && n.fract() == 0.0 && *n <= u32::MAX as f64)
                .ok_or_else(|| invalid(format!("Invalid {field}")))?
                as u64;
            if field == "cpu" && !(128..=196608).contains(&number) {
                return Err(invalid("Task CPU must be between 128 and 196608 units"));
            }
            value[field] = json!(number.to_string());
        }
    }
    let platform = &value["runtimePlatform"];
    if let Some(arch) = platform.get("cpuArchitecture")
        && !matches!(arch.as_str(), Some("X86_64" | "ARM64"))
    {
        return Err(invalid("Invalid CPU architecture"));
    }
    if let Some(os) = platform.get("operatingSystemFamily")
        && os != "LINUX"
    {
        return Err(Error::unsupported("Non-Linux ECS task definitions"));
    }
    for (field, allowed) in [
        ("pidMode", vec!["host", "task"]),
        ("ipcMode", vec!["host", "task", "none"]),
    ] {
        if let Some(v) = value.get(field)
            && !v.as_str().is_some_and(|v| allowed.contains(&v))
        {
            return Err(invalid(format!("Invalid {field}")));
        }
    }
    let containers = value["containerDefinitions"]
        .as_array_mut()
        .filter(|v| !v.is_empty() && v.len() <= 10)
        .ok_or_else(|| invalid("Between 1 and 10 container definitions are required"))?;
    let mut names = BTreeSet::new();
    let mut essential = false;
    let mut ports = BTreeSet::new();
    for container in containers.iter_mut() {
        let name = required(container, "name")?.to_owned();
        valid_name(&name, 255)?;
        if !names.insert(name) {
            return Err(invalid("Container names must be unique"));
        }
        required(container, "image")?;
        secrets::validate(container)?;
        health::validate(container)?;
        if container.get("essential").is_none() {
            container["essential"] = json!(true);
        }
        essential |= container["essential"]
            .as_bool()
            .ok_or_else(|| invalid("essential must be boolean"))?;
        if container.get("cpu").is_none() {
            container["cpu"] = json!(0);
        }
        if container["cpu"].as_u64().is_none() {
            return Err(invalid("Container cpu must be nonnegative"));
        }
        for field in ["memory", "memoryReservation"] {
            if let Some(v) = container.get(field)
                && !v.as_u64().is_some_and(|v| v > 0)
            {
                return Err(invalid("Container memory must be positive"));
            }
        }
        if let (Some(hard), Some(soft)) = (
            container["memory"].as_u64(),
            container["memoryReservation"].as_u64(),
        ) && soft > hard
        {
            return Err(invalid("memoryReservation cannot exceed memory"));
        }
        for field in ["environment", "mountPoints", "volumesFrom", "portMappings"] {
            if container.get(field).is_none() {
                container[field] = json!([]);
            }
            if !container[field].is_array() {
                return Err(invalid(format!("{field} must be a list")));
            }
        }
        for env in container["environment"].as_array().expect("environment") {
            required(env, "name")?;
            if env["value"].as_str().is_none() {
                return Err(invalid("Environment values must be strings"));
            }
        }
        if network == "none"
            && !container["portMappings"]
                .as_array()
                .expect("ports")
                .is_empty()
        {
            return Err(invalid("Port mappings require a network interface"));
        }
        for mapping in container["portMappings"].as_array_mut().expect("ports") {
            let port = mapping["containerPort"]
                .as_u64()
                .filter(|p| *p > 0 && *p <= 65535)
                .ok_or_else(|| invalid("Invalid container port"))?;
            if mapping.get("protocol").is_none() {
                mapping["protocol"] = json!("tcp");
            }
            let protocol = required(mapping, "protocol")?.to_owned();
            if !matches!(protocol.as_str(), "tcp" | "udp") {
                return Err(invalid("Invalid port protocol"));
            }
            let default = if matches!(network.as_str(), "host" | "awsvpc") {
                port
            } else {
                0
            };
            if mapping.get("hostPort").is_none() {
                mapping["hostPort"] = json!(default);
            }
            let host = mapping["hostPort"]
                .as_u64()
                .filter(|p| *p <= 65535)
                .ok_or_else(|| invalid("Invalid host port"))?;
            if matches!(network.as_str(), "host" | "awsvpc") && host != port {
                return Err(invalid(
                    "Host and container ports must match in host and awsvpc modes",
                ));
            }
            if host > 0 && !ports.insert((host, protocol)) {
                return Err(invalid("Host port mappings cannot overlap"));
            }
        }
    }
    if !essential {
        return Err(invalid("At least one container must be essential"));
    }
    let mut completed = BTreeSet::new();
    loop {
        let before = completed.len();
        for container in containers.iter() {
            let dependencies = container.get("dependsOn").map_or(Ok(&[][..]), |v| {
                v.as_array()
                    .map(Vec::as_slice)
                    .ok_or_else(|| invalid("Invalid container dependencies"))
            })?;
            for dep in dependencies {
                let name = required(dep, "containerName")?;
                if !names.contains(name)
                    || !matches!(
                        required(dep, "condition")?,
                        "START" | "COMPLETE" | "SUCCESS" | "HEALTHY"
                    )
                {
                    return Err(invalid("Invalid container dependency"));
                }
                let target = containers
                    .iter()
                    .find(|c| c["name"] == name)
                    .expect("validated dependency");
                if matches!(dep["condition"].as_str(), Some("COMPLETE" | "SUCCESS"))
                    && target["essential"] == true
                {
                    return Err(invalid(
                        "Completion dependencies must reference nonessential containers",
                    ));
                }
                if dep["condition"] == "HEALTHY" && target.get("healthCheck").is_none() {
                    return Err(invalid(
                        "HEALTHY dependencies require a container health check",
                    ));
                }
            }
            if dependencies
                .iter()
                .all(|v| completed.contains(v["containerName"].as_str().unwrap_or_default()))
            {
                completed.insert(required(container, "name")?.to_owned());
            }
        }
        if completed.len() == containers.len() {
            break;
        }
        if completed.len() == before {
            return Err(invalid("Container dependencies contain a cycle"));
        }
    }
    let fargate = network == "awsvpc"
        && fargate_size(value)
        && value["ipcMode"].is_null()
        && value["pidMode"] != "host"
        && value["containerDefinitions"]
            .as_array()
            .expect("containers")
            .iter()
            .all(|c| {
                c["privileged"] != true
                    && ["links", "dockerSecurityOptions", "extraHosts"]
                        .iter()
                        .all(|field| {
                            c.get(*field)
                                .is_none_or(|v| v.as_array().is_some_and(Vec::is_empty))
                        })
                    && [
                        "devices",
                        "sharedMemorySize",
                        "tmpfs",
                        "maxSwap",
                        "swappiness",
                    ]
                    .iter()
                    .all(|field| c["linuxParameters"].get(*field).is_none())
                    && c.get("hostname").is_none()
            });
    let required_types = value
        .get("requiresCompatibilities")
        .map_or(Ok(vec![]), |v| strings(v, 3))?;
    for kind in &required_types {
        if !matches!(kind.as_str(), "EC2" | "FARGATE" | "EXTERNAL") {
            return Err(invalid("Invalid launch compatibility"));
        }
        if kind == "FARGATE" && !fargate {
            return Err(invalid(
                "Fargate requires awsvpc networking, a valid CPU/memory pair and supported namespace modes",
            ));
        }
        if kind == "EXTERNAL" && network == "awsvpc" {
            return Err(invalid("EXTERNAL does not support awsvpc"));
        }
    }
    let mut compatible = vec!["EC2"];
    if fargate {
        compatible.push("FARGATE");
    }
    if network != "awsvpc" {
        compatible.push("EXTERNAL");
    }
    value["compatibilities"] = json!(compatible);
    value["requiresAttributes"] = json!([]);
    for field in ["volumes", "placementConstraints", "requiresCompatibilities"] {
        if value.get(field).is_none() {
            value[field] = json!([]);
        }
        if !value[field].is_array() {
            return Err(invalid(format!("{field} must be a list")));
        }
    }
    if value.get("enableFaultInjection").is_none() {
        value["enableFaultInjection"] = json!(false);
    }
    if let Some(storage) = value.get("ephemeralStorage")
        && !storage["sizeInGiB"]
            .as_u64()
            .is_some_and(|n| (21..=200).contains(&n))
    {
        return Err(invalid("ephemeralStorage must be between 21 and 200 GiB"));
    }
    Ok(())
}
fn fargate_size(value: &Value) -> bool {
    let cpu = value["cpu"]
        .as_str()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0);
    let memory = value["memory"]
        .as_str()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0);
    match cpu {
        256 => matches!(memory, 512 | 1024 | 2048),
        512 => (1024..=4096).contains(&memory) && memory.is_multiple_of(1024),
        1024 => (2048..=8192).contains(&memory) && memory.is_multiple_of(1024),
        2048 => (4096..=16384).contains(&memory) && memory.is_multiple_of(1024),
        4096 => (8192..=30720).contains(&memory) && memory.is_multiple_of(1024),
        8192 => (16384..=61440).contains(&memory) && memory.is_multiple_of(4096),
        16384 => (32768..=122880).contains(&memory) && memory.is_multiple_of(8192),
        _ => false,
    }
}
