use super::*;
use axum::http::{Method, StatusCode};
use std::time::Duration;

mod efs;
pub(super) use efs::{bind, source};

const REMOTE: [&str; 3] = [
    "efsVolumeConfiguration",
    "s3filesVolumeConfiguration",
    "fsxWindowsFileServerVolumeConfiguration",
];

pub(super) fn validate(definition: &Value) -> Result<(), Error> {
    let volumes = definition.get("volumes").map_or(Ok(&[][..]), |v| {
        v.as_array()
            .map(Vec::as_slice)
            .ok_or_else(|| invalid("volumes must be a list"))
    })?;
    let mut names = BTreeSet::new();
    let mut at_launch = 0;
    for volume in volumes {
        let name = required(volume, "name")?;
        valid_name(name, 255)?;
        if !names.insert(name) {
            return Err(invalid("Volume names must be unique"));
        }
        let mut kinds = 0;
        for key in ["host", "dockerVolumeConfiguration"]
            .into_iter()
            .chain(REMOTE)
        {
            if let Some(value) = volume.get(key) {
                if !value.is_object() {
                    return Err(invalid(format!("Invalid {key}")));
                }
                kinds += 1;
            }
        }
        boolean(volume, "configuredAtLaunch")?;
        if volume["configuredAtLaunch"] == true {
            kinds += 1;
            at_launch += 1;
        }
        if kinds > 1 || at_launch > 1 {
            return Err(invalid("Conflicting volume configurations"));
        }
        if let Some(path) = volume["host"].get("sourcePath") {
            let path = path
                .as_str()
                .ok_or_else(|| invalid("Invalid host sourcePath"))?;
            if !path.is_empty() {
                absolute(path)?;
            }
        }
        if let Some(config) = volume.get("efsVolumeConfiguration") {
            efs::validate(config)?;
        }
        if let Some(config) = volume.get("dockerVolumeConfiguration") {
            if config
                .get("scope")
                .is_some_and(|v| !matches!(v.as_str(), Some("task" | "shared")))
            {
                return Err(invalid("Invalid Docker volume scope"));
            }
            boolean(config, "autoprovision")?;
            if config["autoprovision"] == true && config["scope"] != "shared" {
                return Err(invalid("autoprovision requires shared scope"));
            }
            if config.get("driver").is_some() {
                required(config, "driver")?;
            }
            for field in ["driverOpts", "labels"] {
                if let Some(map) = config.get(field) {
                    let map = map
                        .as_object()
                        .ok_or_else(|| invalid(format!("Invalid volume {field}")))?;
                    if map.values().any(|v| !v.is_string()) {
                        return Err(invalid(format!("Invalid volume {field}")));
                    }
                    if field == "labels" && map.keys().any(|k| k.starts_with("aws-emulated.ecs.")) {
                        return Err(invalid("Docker ownership labels are reserved"));
                    }
                }
            }
        }
    }
    for container in definition["containerDefinitions"]
        .as_array()
        .expect("containers")
    {
        let mut paths = BTreeSet::new();
        for mount in container["mountPoints"].as_array().expect("mount points") {
            if !names.contains(required(mount, "sourceVolume")?) {
                return Err(invalid("Mount references an unknown volume"));
            }
            let path = required(mount, "containerPath")?;
            absolute(path)?;
            if path == "/" || !paths.insert(path.trim_end_matches('/')) {
                return Err(invalid("Invalid or duplicate mount destination"));
            }
            boolean(mount, "readOnly")?;
        }
        for source in container["volumesFrom"].as_array().expect("volume sources") {
            boolean(source, "readOnly")?;
        }
    }
    Ok(())
}
fn boolean(value: &Value, field: &str) -> Result<(), Error> {
    if value.get(field).is_some_and(|v| !v.is_boolean()) {
        return Err(invalid(format!("{field} must be boolean")));
    }
    Ok(())
}
fn absolute(path: &str) -> Result<(), Error> {
    if !path.starts_with('/') || path.contains('\0') {
        return Err(invalid("Volume paths must be absolute Linux paths"));
    }
    Ok(())
}
pub(super) fn fargate(definition: &Value) -> bool {
    definition["volumes"]
        .as_array()
        .into_iter()
        .flatten()
        .all(|v| {
            v.get("dockerVolumeConfiguration").is_none()
                && v["host"]["sourcePath"].as_str().is_none_or(str::is_empty)
        })
}
pub(super) fn validate_run(definition: &Value) -> Result<(), Error> {
    validate(definition)?;
    for volume in definition["volumes"].as_array().into_iter().flatten() {
        if volume["configuredAtLaunch"] == true
            || REMOTE[1..].iter().any(|key| volume.get(*key).is_some())
        {
            return Err(Error::unsupported(
                "ECS managed EBS, S3 Files and FSx volume execution",
            ));
        }
    }
    Ok(())
}
fn host(volume: &Value) -> Option<&str> {
    volume["host"]["sourcePath"]
        .as_str()
        .filter(|v| !v.is_empty())
}
fn shared(volume: &Value) -> bool {
    volume["dockerVolumeConfiguration"]["scope"] == "shared"
}
fn native_name(internal: &Value, volume: &Value, index: usize) -> String {
    if volume.get("efsVolumeConfiguration").is_some() {
        internal["efsVolumes"][volume["name"].as_str().expect("volume name")]["name"]
            .as_str().expect("prepared EFS volume").to_owned()
    } else if shared(volume) {
        volume["name"].as_str().expect("volume name").to_owned()
    } else {
        // Both the container names and definition are committed before native creation.
        // Deriving names from that snapshot makes retries and crash adoption stable.
        format!(
            "{}-volume-{index}",
            internal["names"][0].as_str().expect("native name")
        )
    }
}
async fn request(
    tasks: &Tasks,
    method: Method,
    path: &str,
    body: Value,
) -> Result<(StatusCode, Value), Error> {
    let (status, bytes) = tokio::time::timeout(
        Duration::from_secs(120),
        crate::docker::request_engine(
            &tasks.docker,
            method,
            path,
            if body.is_null() {
                vec![]
            } else {
                serde_json::to_vec(&body)?
            },
        ),
    )
    .await
    .map_err(|_| {
        Error::new(
            "DockerOperationTimedOut",
            "Docker volume operation timed out",
        )
    })??;
    let value = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes)?
    };
    Ok((status, value))
}
fn owned(tasks: &Tasks, task: &Value, native: &Value) -> bool {
    native["Labels"]["aws-emulated.ecs.owner"] == tasks.owner
        && native["Labels"]["aws-emulated.ecs.task"] == task["taskArn"]
}
pub(super) async fn prepare(tasks: &Tasks, task: &Value, internal: &mut Value) -> Result<(), Error> {
    efs::prepare(tasks, task, internal).await?;
    for (index, volume) in internal["definition"]["volumes"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
    {
        if host(volume).is_some() || volume.get("efsVolumeConfiguration").is_some() {
            continue;
        }
        let name = native_name(internal, volume, index);
        let (status, native) =
            request(tasks, Method::GET, &format!("/volumes/{name}"), Value::Null).await?;
        if status.is_success() {
            if !shared(volume) && !owned(tasks, task, &native) {
                return Err(Error::new(
                    "TaskVolumeSetupFailed",
                    "Docker volume name belongs to another owner",
                ));
            }
            continue;
        }
        if status != StatusCode::NOT_FOUND {
            return Err(Error::internal("Cannot inspect Docker task volume"));
        }
        let config = &volume["dockerVolumeConfiguration"];
        if shared(volume) && config["autoprovision"] != true {
            return Err(Error::new(
                "TaskVolumeSetupFailed",
                format!("Shared Docker volume {name} does not exist"),
            ));
        }
        let mut labels = config.get("labels").cloned().unwrap_or(json!({}));
        if !shared(volume) {
            labels["aws-emulated.ecs.owner"] = json!(tasks.owner);
            labels["aws-emulated.ecs.task"] = task["taskArn"].clone();
        }
        let (status, native) = request(
            tasks,
            Method::POST,
            "/volumes/create",
            json!({
                "Name":name, "Driver":config["driver"].as_str().unwrap_or("local"),
                "DriverOpts":config.get("driverOpts").cloned().unwrap_or(json!({})), "Labels":labels
            }),
        )
        .await?;
        if !status.is_success() || (!shared(volume) && !owned(tasks, task, &native)) {
            return Err(Error::new(
                "TaskVolumeSetupFailed",
                format!("Cannot create Docker volume {name}"),
            ));
        }
    }
    Ok(())
}
pub(super) fn mounts(container: &Value, internal: &Value, config: &mut Value) {
    let mut mounts = vec![];
    let mut binds = vec![];
    for mount in container["mountPoints"].as_array().into_iter().flatten() {
        let (index, volume) = internal["definition"]["volumes"]
            .as_array()
            .expect("volumes")
            .iter()
            .enumerate()
            .find(|(_, v)| v["name"] == mount["sourceVolume"])
            .expect("validated mount");
        let mut native =
            json!({"Target":mount["containerPath"],"ReadOnly":mount["readOnly"]==true});
        if let Some(path) = host(volume) {
            let target = mount["containerPath"].as_str().expect("mount destination");
            if !path.contains(':') && !target.contains(':') {
                // Legacy binds create missing directories on the Docker host on
                // every supported Engine version. Docker 20 ignores the newer
                // Mounts.BindOptions.CreateMountpoint flag.
                let mode = if mount["readOnly"] == true {
                    "ro"
                } else {
                    "rw"
                };
                binds.push(format!("{path}:{target}:{mode}"));
                continue;
            }
            // A colon is a delimiter in Binds, so retain the structured form for
            // these paths rather than mounting a different source/destination.
            native["Type"] = json!("bind");
            native["Source"] = json!(path);
            native["BindOptions"] = json!({"CreateMountpoint":true});
        } else {
            native["Type"] = json!("volume");
            native["Source"] = json!(native_name(internal, volume, index));
            if volume.get("efsVolumeConfiguration").is_some() {
                native["VolumeOptions"] = json!({"NoCopy":true});
            }
        }
        mounts.push(native);
    }
    efs::groups(container, internal, config);
    config["HostConfig"]["Mounts"] = json!(mounts);
    config["HostConfig"]["Binds"] = json!(binds);
    let mut sources = vec![];
    for source in container["volumesFrom"].as_array().into_iter().flatten() {
        let index = internal["definition"]["containerDefinitions"]
            .as_array()
            .expect("containers")
            .iter()
            .position(|v| v["name"] == source["sourceContainer"])
            .expect("validated volume source");
        sources.push(format!(
            "{}:{}",
            internal["names"][index].as_str().expect("native name"),
            if source["readOnly"] == true {
                "ro"
            } else {
                "rw"
            }
        ));
    }
    config["HostConfig"]["VolumesFrom"] = json!(sources);
}
pub(super) async fn cleanup(tasks: &Tasks, task: &Value, internal: &Value) -> Result<(), Error> {
    for (index, volume) in internal["definition"]["volumes"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
    {
        if host(volume).is_some() || shared(volume) || volume.get("efsVolumeConfiguration").is_some() {
            continue;
        }
        let name = native_name(internal, volume, index);
        let path = format!("/volumes/{name}");
        let (status, native) = request(tasks, Method::GET, &path, Value::Null).await?;
        if status == StatusCode::NOT_FOUND {
            continue;
        }
        if !status.is_success() {
            return Err(Error::internal(
                "Cannot inspect Docker task volume during cleanup",
            ));
        }
        // A collision is a launch failure, never authority to delete someone else's data.
        if !owned(tasks, task, &native) {
            continue;
        }
        let (status, _) = request(tasks, Method::DELETE, &path, Value::Null).await?;
        if !status.is_success() && status != StatusCode::NOT_FOUND {
            return Err(Error::internal("Cannot remove Docker task volume"));
        }
    }
    Ok(())
}
