//! Native daemon-definition registry only. No daemon scheduling or containers.
//! Deletion completes immediately locally; tombstones preserve revision numbers.
use super::*;
fn missing() -> Error {
    Error::new(
        "ClientException",
        "Unable to describe daemon task definition",
    )
}
pub(super) fn load(db: &Connection, ctx: &Context, reference: &str) -> Result<Value, Error> {
    let reference = if reference.starts_with("arn:") {
        reference
            .strip_prefix(&arn(ctx, "daemon-task-definition", ""))
            .ok_or_else(missing)?
    } else {
        reference
    };
    let (family, revision) = if let Some((family, revision)) = reference.split_once(':') {
        let revision = revision
            .parse::<i64>()
            .ok()
            .filter(|n| *n > 0)
            .ok_or_else(|| invalid("Invalid revision"))?;
        (family, Some(revision))
    } else {
        (reference, None)
    };
    valid_name(family, 255)?;
    let raw:Option<String>=db.query_row("SELECT document FROM ecs_daemon_task_definitions WHERE partition=?1 AND account=?2 AND region=?3 AND family=?4 AND ((?5 IS NULL AND json_extract(document,'$.status')='ACTIVE') OR revision=?5) ORDER BY revision DESC LIMIT 1",params![ctx.partition(),ctx.account,ctx.region,family,revision],|r|r.get(0)).optional()?;
    Ok(serde_json::from_str(&raw.ok_or_else(missing)?)?)
}
fn validate(value: &mut Value) -> Result<(), Error> {
    valid_name(required(value, "family")?, 255)?;
    for field in ["pidMode", "ipcMode"] {
        if value.get(field).is_none() {
            value[field] = json!("none");
        }
        if !matches!(value[field].as_str(), Some("none" | "shared")) {
            return Err(invalid(format!("Invalid {field}")));
        }
    }
    for field in ["taskRoleArn", "executionRoleArn"] {
        if let Some(value) = value.get(field) {
            let role = value
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or_else(|| invalid(format!("Invalid {field}")))?;
            if role.starts_with("arn:") {
                let parts: Vec<_> = role.splitn(6, ':').collect();
                if parts.len() != 6
                    || parts[2] != "iam"
                    || !parts[3].is_empty()
                    || parts[4].len() != 12
                    || !parts[4].bytes().all(|b| b.is_ascii_digit())
                    || !parts[5]
                        .strip_prefix("role/")
                        .is_some_and(|s| !s.is_empty())
                {
                    return Err(invalid(format!("Invalid {field}")));
                }
            } else {
                valid_name(role, 64)?;
            }
        }
    }
    for field in ["cpu", "memory"] {
        if let Some(raw) = value.get(field) {
            if !raw.as_str().is_some_and(|s| {
                !s.is_empty()
                    && s.bytes().all(|b| b.is_ascii_digit())
                    && s.parse::<u32>().is_ok_and(|n| n > 0)
            }) {
                return Err(invalid(format!(
                    "{field} must be a positive integer string"
                )));
            }
        }
    }
    if value.get("volumes").is_none() {
        value["volumes"] = json!([]);
    }
    let volumes = value["volumes"]
        .as_array()
        .ok_or_else(|| invalid("volumes must be a list"))?;
    let mut volume_names = BTreeSet::new();
    for volume in volumes {
        let name = required(volume, "name")?;
        valid_name(name, 255)?;
        if !volume_names.insert(name.to_owned()) {
            return Err(invalid("Duplicate volume name"));
        }
        if volume.get("host").is_some() && volume.get("logDriverVolumeConfiguration").is_some() {
            return Err(invalid(
                "Volume cannot combine host and logDriverVolumeConfiguration",
            ));
        }
        if let Some(log) = volume.get("logDriverVolumeConfiguration") {
            required(log, "driver")?;
        }
    }
    let containers = value["containerDefinitions"]
        .as_array_mut()
        .filter(|v| !v.is_empty() && v.len() <= 10)
        .ok_or_else(|| invalid("Between 1 and 10 container definitions are required"))?;
    let mut names = BTreeSet::new();
    let mut essential = false;
    for container in containers.iter_mut() {
        let name = required(container, "name")?;
        valid_name(name, 255)?;
        if !names.insert(name.to_owned()) {
            return Err(invalid("Container names must be unique"));
        }
        required(container, "image")?;
        if container.get("essential").is_none() {
            container["essential"] = json!(true);
        }
        essential |= container["essential"]
            .as_bool()
            .ok_or_else(|| invalid("essential must be boolean"))?;
        for field in ["cpu", "memory", "memoryReservation"] {
            if let Some(v) = container.get(field) {
                if !v
                    .as_u64()
                    .is_some_and(|v| v <= i32::MAX as u64 && (field == "cpu" || v > 0))
                {
                    return Err(invalid(format!("Invalid container {field}")));
                }
            }
        }
        if let (Some(hard), Some(soft)) = (
            container["memory"].as_u64(),
            container["memoryReservation"].as_u64(),
        ) {
            if soft > hard {
                return Err(invalid("memoryReservation cannot exceed memory"));
            }
        }
        if let Some(mounts) = container.get("mountPoints") {
            for mount in mounts
                .as_array()
                .ok_or_else(|| invalid("mountPoints must be a list"))?
            {
                if !volume_names.contains(required(mount, "sourceVolume")?) {
                    return Err(invalid("Unknown mount sourceVolume"));
                }
                required(mount, "containerPath")?;
            }
        }
        if let Some(environment) = container.get("environment") {
            for entry in environment
                .as_array()
                .ok_or_else(|| invalid("environment must be a list"))?
            {
                required(entry, "name")?;
                if !entry["value"].is_string() {
                    return Err(invalid("Environment values must be strings"));
                }
            }
        }
        health::validate(container)?;
        restart::validate(container)?;
        dependencies::validate_timeouts(container)?;
    }
    if !essential {
        return Err(invalid("At least one container must be essential"));
    }
    dependencies::order(containers)?;
    Ok(())
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "RegisterDaemonTaskDefinition" => {
            let mut value = input.clone();
            validate(&mut value)?;
            let tagset = tags(input.get("tags").unwrap_or(&json!([])))?;
            value.as_object_mut().expect("definition").remove("tags");
            let family = required(&value, "family")?.to_owned();
            let revision:i64=db.query_row("SELECT coalesce(max(revision),0)+1 FROM ecs_daemon_task_definitions WHERE partition=?1 AND account=?2 AND region=?3 AND family=?4",params![ctx.partition(),ctx.account,ctx.region,family],|r|r.get(0))?;
            let resource = arn(
                ctx,
                "daemon-task-definition",
                &format!("{family}:{revision}"),
            );
            value["daemonTaskDefinitionArn"] = json!(resource);
            value["revision"] = json!(revision);
            value["status"] = json!("ACTIVE");
            value["registeredAt"] = json!(now());
            value["registeredBy"] = ctx
                .identity
                .as_ref()
                .and_then(|v| v.get("Arn"))
                .cloned()
                .unwrap_or_else(|| {
                    json!(format!("arn:{}:iam::{}:root", ctx.partition(), ctx.account))
                });
            db.execute("INSERT INTO ecs_daemon_task_definitions(partition,account,region,arn,family,revision,document,tags) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",params![ctx.partition(),ctx.account,ctx.region,resource,family,revision,value.to_string(),tagset.to_string()])?;
            Ok(json!({"daemonTaskDefinitionArn":resource}))
        }
        "DescribeDaemonTaskDefinition" => Ok(
            json!({"daemonTaskDefinition":load(db,ctx,required(input,"daemonTaskDefinition")?)?}),
        ),
        "DeleteDaemonTaskDefinition" => {
            let reference = required(input, "daemonTaskDefinition")?;
            if !reference.contains(':') {
                return Err(invalid("Deletion requires family:revision or an ARN"));
            }
            let mut doc = load(db, ctx, reference)?;
            if doc["status"] != "ACTIVE" {
                return Err(Error::new(
                    "ClientException",
                    "Daemon task definition must be ACTIVE to delete",
                ));
            }
            doc["status"] = json!("DELETED");
            doc["deleteRequestedAt"] = json!(now());
            db.execute("UPDATE ecs_daemon_task_definitions SET document=?1 WHERE arn=?2 AND partition=?3 AND account=?4 AND region=?5",params![doc.to_string(),required(&doc,"daemonTaskDefinitionArn")?,ctx.partition(),ctx.account,ctx.region])?;
            Ok(json!({"daemonTaskDefinitionArn":doc["daemonTaskDefinitionArn"]}))
        }
        "ListDaemonTaskDefinitions" => {
            let status = input.get("status").map_or(Ok("ACTIVE"), |v| {
                v.as_str().ok_or_else(|| invalid("Invalid status"))
            })?;
            if !matches!(status, "ACTIVE" | "DELETE_IN_PROGRESS" | "ALL") {
                return Err(invalid("Invalid status"));
            }
            let sort = input.get("sort").map_or(Ok("ASC"), |v| {
                v.as_str().ok_or_else(|| invalid("Invalid sort"))
            })?;
            if !matches!(sort, "ASC" | "DESC") {
                return Err(invalid("Invalid sort"));
            }
            if input.get("revision").is_some() && input["revision"] != "LAST_REGISTERED" {
                return Err(invalid("Invalid revision filter"));
            }
            for field in ["family", "familyPrefix"] {
                if let Some(value) = input.get(field) {
                    valid_name(
                        value
                            .as_str()
                            .ok_or_else(|| invalid(format!("Invalid {field}")))?,
                        255,
                    )?;
                }
            }
            let mut statement=db.prepare("SELECT document FROM ecs_daemon_task_definitions WHERE partition=?1 AND account=?2 AND region=?3 ORDER BY family,revision")?;
            let rows = statement
                .query_map(params![ctx.partition(), ctx.account, ctx.region], |r| {
                    r.get::<_, String>(0)
                })?
                .collect::<Result<Vec<_>, _>>()?;
            let mut selected: Vec<Value> = vec![];
            for raw in rows {
                let doc: Value = serde_json::from_str(&raw)?;
                let family = required(&doc, "family")?;
                if status != "ALL" && doc["status"] != status
                    || input.get("family").is_some_and(|v| v != family)
                    || input["familyPrefix"]
                        .as_str()
                        .is_some_and(|prefix| !family.starts_with(prefix))
                {
                    continue;
                }
                if input.get("revision").is_some() {
                    selected.retain(|old| old["family"] != family);
                }
                selected.push(doc);
            }
            if sort == "DESC" {
                selected.reverse();
            }
            let values=selected.into_iter().map(|doc|{let mut value=json!({"arn":doc["daemonTaskDefinitionArn"],"registeredAt":doc["registeredAt"],"registeredBy":doc["registeredBy"],"status":doc["status"]});if let Some(at)=doc.get("deleteRequestedAt"){value["deleteRequestedAt"]=at.clone();}value}).collect();
            let mut scoped = input.clone();
            scoped["_partition"] = json!(ctx.partition());
            page(ctx, action, &scoped, "daemonTaskDefinitions", values)
        }
        "ListTagsForResource" | "TagResource" | "UntagResource" => {
            let resource = required(input, "resourceArn")?;
            load(db, ctx, resource)?;
            let raw:String=db.query_row("SELECT tags FROM ecs_daemon_task_definitions WHERE arn=?1 AND partition=?2 AND account=?3 AND region=?4",params![resource,ctx.partition(),ctx.account,ctx.region],|r|r.get(0))?;
            let mut current: Vec<Value> = serde_json::from_str(&raw)?;
            if action == "ListTagsForResource" {
                return Ok(json!({"tags":current}));
            }
            if action == "TagResource" {
                for tag in tags(&input["tags"])?.as_array().expect("tags") {
                    current.retain(|old| old["key"] != tag["key"]);
                    current.push(tag.clone());
                }
            } else {
                let keys = strings(&input["tagKeys"], 50)?;
                current.retain(|tag| {
                    !keys.contains(&tag["key"].as_str().unwrap_or_default().to_owned())
                });
            }
            let value = tags(&json!(current))?;
            db.execute("UPDATE ecs_daemon_task_definitions SET tags=?1 WHERE arn=?2 AND partition=?3 AND account=?4 AND region=?5",params![value.to_string(),resource,ctx.partition(),ctx.account,ctx.region])?;
            Ok(json!({}))
        }
        _ => Err(Error::unsupported(action)),
    }
}
