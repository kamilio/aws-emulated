use super::*;
use sha2::{Digest, Sha256};

// Already used by ECS's network helpers; supplies BusyBox without requiring tools
// in the application's image. Both Docker and native Podman use this image.
const INIT_IMAGE: &str = "docker.io/alpine/socat@sha256:beb4a68d9e4fe6b0f21ea774a0fde6c31f580dde6368939ed70100c5385b015e";

pub(super) fn validate(config: &Value) -> Result<(), Error> {
    identifier(required(config, "fileSystemId")?, "fs-")?;
    if let Some(root) = config.get("rootDirectory") {
        let root = root
            .as_str()
            .ok_or_else(|| invalid("Invalid EFS rootDirectory"))?;
        if root.contains('\0') || root.len() > 4096 {
            return Err(invalid("Invalid EFS rootDirectory"));
        }
    }
    let enabled = |v: &Value| matches!(v.as_str(), Some("ENABLED" | "DISABLED"));
    if config.get("transitEncryption").is_some_and(|v| !enabled(v)) {
        return Err(invalid("Invalid EFS transitEncryption"));
    }
    if config
        .get("transitEncryptionPort")
        .is_some_and(|v| !v.as_u64().is_some_and(|p| (1..=65535).contains(&p)))
    {
        return Err(invalid("Invalid EFS transitEncryptionPort"));
    }
    if let Some(auth) = config.get("authorizationConfig") {
        if !auth.is_object() || auth.get("iam").is_some_and(|v| !enabled(v)) {
            return Err(invalid("Invalid EFS authorizationConfig"));
        }
        if let Some(ap) = auth.get("accessPointId") {
            identifier(
                ap.as_str()
                    .ok_or_else(|| invalid("Invalid EFS accessPointId"))?,
                "fsap-",
            )?;
        }
        if (auth.get("accessPointId").is_some() || auth["iam"] == "ENABLED")
            && config["transitEncryption"] != "ENABLED"
        {
            return Err(invalid(
                "EFS access points and IAM authorization require transit encryption",
            ));
        }
    }
    Ok(())
}
fn identifier(value: &str, prefix: &str) -> Result<(), Error> {
    if !value.strip_prefix(prefix).is_some_and(|s| {
        !s.is_empty() && s.len() <= 64 && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
    }) {
        return Err(invalid("Invalid EFS resource ID"));
    }
    Ok(())
}
fn root(value: &str) -> String {
    let parts = value
        .trim()
        .split('/')
        .filter(|p| !p.is_empty())
        .collect::<Vec<_>>();
    format!("/{}", parts.join("/"))
}
pub(in crate::ecs) fn bind(db: &Connection, definition: &Value) -> Result<(), Error> {
    let local: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='efs_resources')",
        [],
        |r| r.get(0),
    )?;
    db.execute(
        "UPDATE ecs_task_definitions SET efs_source=?1 WHERE arn=?2",
        params![
            if local { "local" } else { "efs" },
            required(definition, "taskDefinitionArn")?
        ],
    )?;
    Ok(())
}
pub(in crate::ecs) fn source(db: &Connection, definition: &Value) -> Result<String, Error> {
    Ok(db.query_row(
        "SELECT efs_source FROM ecs_task_definitions WHERE arn=?1",
        [required(definition, "taskDefinitionArn")?],
        |r| r.get(0),
    )?)
}
fn failed(message: impl Into<String>) -> Error {
    Error::new("TaskVolumeSetupFailed", message)
}
async fn metadata(tasks: &Tasks, ctx: &Context, id: &str, source: &str) -> Result<Value, Error> {
    if source == "local" {
        let db = tasks.store.lock()?;
        let exists: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='efs_resources')",
            [],
            |r| r.get(0),
        )?;
        if !exists {
            return Err(Error::internal(
                "The task's local EFS catalog is unavailable",
            ));
        }
        let doc: Option<String> = db
            .query_row(
                "SELECT document FROM efs_resources WHERE account=?1 AND region=?2 AND id=?3",
                params![ctx.account, ctx.region, id],
                |r| r.get(0),
            )
            .optional()?;
        return serde_json::from_str(&doc.ok_or_else(|| {
            failed(format!(
                "EFS resource {id} does not exist in the task's account and region"
            ))
        })?)
        .map_err(Error::from);
    }
    #[cfg(feature = "discovery")]
    {
        let discovery = tasks
            .discovered
            .as_ref()
            .ok_or_else(|| Error::internal("Independent EFS volumes require service discovery"))?;
        // This ordinary EFS REST request carries the task's scope and never holds
        // the ECS database lock. Persisted definitions select the owner, not the
        // set of modules present in a later executable.
        let mut endpoint = discovery.endpoint("efs")?;
        let (path, key, array) = if id.starts_with("fsap-") {
            ("access-points", "AccessPointId", "AccessPoints")
        } else {
            ("file-systems", "FileSystemId", "FileSystems")
        };
        endpoint.set_path(&format!("/2015-02-01/{path}"));
        endpoint.query_pairs_mut().append_pair(key, id);
        let response = reqwest::Client::builder().no_proxy().redirect(reqwest::redirect::Policy::none()).timeout(Duration::from_secs(5)).build()
            .map_err(|e| Error::internal(e.to_string()))?
            .get(endpoint).header("authorization", format!("AWS4-HMAC-SHA256 Credential={}/19700101/{}/elasticfilesystem/aws4_request, SignedHeaders=host, Signature=local", ctx.account, ctx.region))
            .send().await.map_err(|e| Error::internal(format!("Reading independent EFS: {e}")))?;
        let status = response.status();
        if status == StatusCode::NOT_FOUND {
            return Err(failed(format!(
                "EFS resource {id} does not exist in the task's account and region"
            )));
        }
        if !status.is_success() {
            return Err(Error::internal(format!(
                "EFS metadata unavailable ({status})"
            )));
        }
        let doc: Value = response
            .json()
            .await
            .map_err(|e| Error::internal(format!("Invalid EFS metadata: {e}")))?;
        doc[array]
            .as_array()
            .filter(|v| v.len() == 1)
            .and_then(|v| v.first())
            .cloned()
            .ok_or_else(|| Error::internal("Invalid EFS resource response"))
    }
    #[cfg(not(feature = "discovery"))]
    {
        Err(Error::internal(
            "Independent EFS volumes require service discovery",
        ))
    }
}
fn posix(v: &Value, key: &str) -> Result<u64, Error> {
    v[key]
        .as_u64()
        .filter(|v| *v <= u32::MAX as u64)
        .ok_or_else(|| failed(format!("Invalid EFS access point {key}")))
}
fn settings(
    owner: &str,
    ctx: &Context,
    source: &str,
    config: &Value,
    fs: &Value,
    ap: Option<&Value>,
) -> Result<Value, Error> {
    let fsid = required(config, "fileSystemId")?;
    if fs["FileSystemId"] != fsid
        || fs["OwnerId"] != ctx.account
        || fs["LifeCycleState"] != "available"
    {
        return Err(failed(
            "EFS filesystem is unavailable or belongs to another owner",
        ));
    }
    let mut creation = Value::Null;
    let mut groups = BTreeSet::new();
    let scope = if let Some(ap) = ap {
        if ap["AccessPointId"] != config["authorizationConfig"]["accessPointId"]
            || ap["FileSystemId"] != fsid
            || ap["OwnerId"] != ctx.account
            || ap["LifeCycleState"] != "available"
        {
            return Err(failed(
                "EFS access point is unavailable or belongs to another filesystem",
            ));
        }
        if let Some(info) = ap["RootDirectory"].get("CreationInfo") {
            let uid = posix(info, "OwnerUid")?;
            let gid = posix(info, "OwnerGid")?;
            let mode = info["Permissions"]
                .as_str()
                .filter(|s| {
                    (3..=4).contains(&s.len()) && s.bytes().all(|b| (b'0'..=b'7').contains(&b))
                })
                .ok_or_else(|| failed("Invalid EFS access point permissions"))?;
            creation = json!({"uid":uid,"gid":gid,"mode":mode});
        }
        if let Some(user) = ap.get("PosixUser") {
            posix(user, "Uid")?;
            groups.insert(posix(user, "Gid")?.to_string());
            if let Some(extra) = user.get("SecondaryGids") {
                for gid in extra
                    .as_array()
                    .ok_or_else(|| failed("Invalid EFS secondary groups"))?
                {
                    groups.insert(
                        gid.as_u64()
                            .filter(|g| *g <= u32::MAX as u64)
                            .ok_or_else(|| failed("Invalid EFS secondary group"))?
                            .to_string(),
                    );
                }
            }
        }
        format!(
            "accessPoint:{}",
            ap["AccessPointId"]
                .as_str()
                .expect("validated access point")
        )
    } else {
        root(config["rootDirectory"].as_str().unwrap_or("/"))
    };
    let identity = json!([owner, ctx.account, ctx.region, source, fsid, scope]);
    Ok(
        json!({"name":format!("aws-emulated-efs-{:x}", Sha256::digest(identity.to_string().as_bytes())),"creation":creation,"groups":groups}),
    )
}
async fn resolve(tasks: &Tasks, task: &Value, internal: &mut Value) -> Result<(), Error> {
    if internal["efsVolumes"].is_object() {
        return Ok(());
    }
    let configs = internal["definition"]["volumes"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|v| v.get("efsVolumeConfiguration").is_some())
        .collect::<Vec<_>>();
    if configs.is_empty() {
        return Ok(());
    }
    let parts = required(task, "taskArn")?.split(':').collect::<Vec<_>>();
    let ctx = Context {
        account: parts[4].into(),
        region: parts[3].into(),
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    let source = internal["efsSource"].as_str().unwrap_or("local");
    let mut volumes = json!({});
    for volume in configs {
        let config = &volume["efsVolumeConfiguration"];
        let fs = metadata(tasks, &ctx, required(config, "fileSystemId")?, source).await?;
        let ap = if let Some(id) = config["authorizationConfig"]["accessPointId"].as_str() {
            Some(metadata(tasks, &ctx, id, source).await?)
        } else {
            None
        };
        volumes[required(volume, "name")?] =
            settings(&tasks.owner, &ctx, source, config, &fs, ap.as_ref())?;
    }
    let mut db = tasks.store.lock()?;
    let tx = db.transaction()?;
    let (saved, document): (String, String) = tx.query_row(
        "SELECT internal,document FROM ecs_tasks WHERE arn=?1",
        [required(task, "taskArn")?],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let saved: Value = serde_json::from_str(&saved)?;
    let document: Value = serde_json::from_str(&document)?;
    if document["desiredStatus"] != "RUNNING" || saved["cleaned"] == true {
        return Err(Error::internal("Task stopped during EFS resolution"));
    }
    if saved["definition"] != internal["definition"] || saved["efsSource"] != internal["efsSource"]
    {
        return Err(Error::internal(
            "Task EFS configuration changed during resolution",
        ));
    }
    if saved["efsVolumes"].is_object() {
        volumes = saved["efsVolumes"].clone();
    }
    tx.execute(
        "UPDATE ecs_tasks SET internal=json_set(internal,'$.efsVolumes',json(?2)) WHERE arn=?1",
        params![required(task, "taskArn")?, volumes.to_string()],
    )?;
    tx.commit()?;
    internal["efsVolumes"] = volumes;
    Ok(())
}
fn owned(tasks: &Tasks, name: &str, volume: &Value) -> bool {
    volume["Labels"]["aws-emulated.ecs.owner"] == tasks.owner
        && volume["Labels"]["aws-emulated.ecs.efs"] == name
        && volume["Labels"]["aws-emulated.ecs.efs-token"]
            .as_str()
            .is_some_and(|s| uuid::Uuid::parse_str(s).is_ok())
}
pub(super) async fn prepare(
    tasks: &Tasks,
    task: &Value,
    internal: &mut Value,
) -> Result<(), Error> {
    resolve(tasks, task, internal).await?;
    let Some(volumes) = internal["efsVolumes"].as_object() else {
        return Ok(());
    };
    // Initialization is serialized through its durable checkpoint. A concurrent
    // task cannot mount a root before ownership and permissions are established.
    let _operation = tasks.efs_operations.lock().await;
    for volume in volumes.values() {
        let name = required(volume, "name")?;
        let (status, mut native) =
            request(tasks, Method::GET, &format!("/volumes/{name}"), Value::Null).await?;
        if status == StatusCode::NOT_FOUND {
            let (status, created) = request(tasks, Method::POST, "/volumes/create", json!({"Name":name,"Driver":"local","Labels":{"aws-emulated.ecs.owner":tasks.owner,"aws-emulated.ecs.efs":name,"aws-emulated.ecs.efs-token":uuid::Uuid::new_v4().to_string()}})).await?;
            if !status.is_success() {
                return Err(Error::internal("Cannot create EFS backing volume"));
            }
            native = created;
        } else if !status.is_success() {
            return Err(Error::internal("Cannot inspect EFS backing volume"));
        }
        if !owned(tasks, name, &native) {
            return Err(failed("EFS backing volume belongs to another owner"));
        }
        let token = required(&native["Labels"], "aws-emulated.ecs.efs-token")?;
        let helper = format!("{name}-init-{token}");
        let initialized: bool = tasks.store.lock()?.query_row(
            "SELECT EXISTS(SELECT 1 FROM ecs_efs_volumes WHERE name=?1 AND token=?2)",
            params![name, token],
            |r| r.get(0),
        )?;
        if !initialized && volume["creation"].is_object() {
            initialize(tasks, name, token, &helper, &volume["creation"]).await?;
        }
        if !initialized {
            tasks.store.lock()?.execute("INSERT INTO ecs_efs_volumes(name,token) VALUES(?1,?2) ON CONFLICT(name) DO UPDATE SET token=excluded.token", params![name,token])?;
        }
        // A successful helper remains recoverable until the checkpoint commits.
        // A failed removal is retried without resetting the root's permissions.
        if volume["creation"].is_object() {
            let (status, state) = request(
                tasks,
                Method::GET,
                &format!("/containers/{helper}/json"),
                Value::Null,
            )
            .await?;
            if status.is_success() {
                check_helper(tasks, name, token, &state)?;
                let (status, _) = request(
                    tasks,
                    Method::DELETE,
                    &format!("/containers/{helper}?force=true"),
                    Value::Null,
                )
                .await?;
                if !status.is_success() && status != StatusCode::NOT_FOUND {
                    return Err(Error::internal("Cannot remove EFS initialization helper"));
                }
            } else if status != StatusCode::NOT_FOUND {
                return Err(Error::internal("Cannot inspect EFS initialization helper"));
            }
        }
    }
    Ok(())
}
fn check_helper(tasks: &Tasks, name: &str, token: &str, state: &Value) -> Result<(), Error> {
    let labels = &state["Config"]["Labels"];
    if labels["aws-emulated.ecs.owner"] != tasks.owner
        || labels["aws-emulated.ecs.efs"] != name
        || labels["aws-emulated.ecs.efs-token"] != token
    {
        return Err(failed("EFS initialization helper belongs to another owner"));
    }
    Ok(())
}
async fn initialize(
    tasks: &Tasks,
    name: &str,
    token: &str,
    helper: &str,
    creation: &Value,
) -> Result<(), Error> {
    let path = format!("/containers/{helper}/json");
    let (status, mut state) = request(tasks, Method::GET, &path, Value::Null).await?;
    if status == StatusCode::NOT_FOUND {
        // Pull only when absent. Registry outages must not prevent reuse of an
        // already installed runtime or an initialized volume.
        if tasks
            .command(&["image".into(), "inspect".into(), INIT_IMAGE.into()])
            .await
            .is_err()
        {
            tasks.command(&["pull".into(), INIT_IMAGE.into()]).await?;
        }
        let script = "chown \"$1:$2\" /efs && test \"$(stat -c %u:%g /efs)\" = \"$1:$2\" && chmod \"$3\" /efs";
        let (created, _) = request(tasks, Method::POST, &format!("/containers/create?name={helper}"), json!({"Image":INIT_IMAGE,"User":"0","Entrypoint":["/bin/sh"],"Cmd":["-c",script,"efs-init",creation["uid"].to_string(),creation["gid"].to_string(),creation["mode"]],"Labels":{"aws-emulated.ecs.owner":tasks.owner,"aws-emulated.ecs.efs":name,"aws-emulated.ecs.efs-token":token},"HostConfig":{"NetworkMode":"none","ReadonlyRootfs":true,"Mounts":[{"Type":"volume","Source":name,"Target":"/efs","VolumeOptions":{"NoCopy":true}}]}})).await?;
        if !created.is_success() && created != StatusCode::CONFLICT {
            return Err(Error::internal("Cannot create EFS initialization helper"));
        }
        let (status, inspected) = request(tasks, Method::GET, &path, Value::Null).await?;
        if !status.is_success() {
            return Err(Error::internal("Cannot inspect EFS initialization helper"));
        }
        state = inspected;
    } else if !status.is_success() {
        return Err(Error::internal("Cannot inspect EFS initialization helper"));
    }
    check_helper(tasks, name, token, &state)?;
    if state["State"]["Status"] == "created" || state["State"]["Status"] == "configured" {
        let (status, _) = request(
            tasks,
            Method::POST,
            &format!("/containers/{helper}/start"),
            Value::Null,
        )
        .await?;
        if !status.is_success() {
            return Err(Error::internal("Cannot start EFS initialization helper"));
        }
    }
    let (status, result) = request(
        tasks,
        Method::POST,
        &format!("/containers/{helper}/wait?condition=not-running"),
        Value::Null,
    )
    .await?;
    if !status.is_success() {
        return Err(Error::internal("Cannot wait for EFS initialization helper"));
    }
    if result["StatusCode"] != 0 {
        // Keep the shared files, but do not leak a terminal helper when task
        // startup fails. Ownership was verified above under the setup lock.
        let (removed, _) = request(
            tasks,
            Method::DELETE,
            &format!("/containers/{helper}?force=true"),
            Value::Null,
        )
        .await?;
        if !removed.is_success() && removed != StatusCode::NOT_FOUND {
            return Err(Error::internal(
                "Cannot remove failed EFS initialization helper",
            ));
        }
        return Err(failed(
            "EFS root ownership/permission initialization failed",
        ));
    }
    Ok(())
}
pub(super) fn groups(container: &Value, internal: &Value, config: &mut Value) {
    let mut groups = BTreeSet::new();
    for mount in container["mountPoints"].as_array().into_iter().flatten() {
        if let Some(name) = mount["sourceVolume"].as_str() {
            for group in internal["efsVolumes"][name]["groups"]
                .as_array()
                .into_iter()
                .flatten()
            {
                if let Some(group) = group.as_str() {
                    groups.insert(group);
                }
            }
        }
    }
    if !groups.is_empty() {
        config["HostConfig"]["GroupAdd"] = json!(groups);
    }
}

#[cfg(test)]
mod tests;
