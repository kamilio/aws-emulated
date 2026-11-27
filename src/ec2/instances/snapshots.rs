use super::*;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;

pub(super) fn handles(action: &str) -> bool {
    matches!(
        action,
        "CreateSnapshot"
            | "CopySnapshot"
            | "DescribeSnapshots"
            | "DeleteSnapshot"
            | "DescribeSnapshotAttribute"
    )
}
pub(super) fn snapshot_attributes(
    db: &Connection,
    ctx: &Context,
    id: &str,
) -> Result<Value, Error> {
    let raw:String=db.query_row("SELECT attributes FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='snapshot' AND id=?3",params![ctx.account,ctx.region,id],|r|r.get(0)).optional()?.ok_or_else(||missing("snapshot",id))?;
    Ok(serde_json::from_str(&raw)?)
}
pub(super) fn save_snapshot_attributes(
    db: &Connection,
    ctx: &Context,
    id: &str,
    attrs: &Value,
) -> Result<(), Error> {
    db.execute("UPDATE ec2_resources SET attributes=?4 WHERE account=?1 AND region=?2 AND kind='snapshot' AND id=?3",params![ctx.account,ctx.region,id,attrs.to_string()])?;
    Ok(())
}
pub(super) fn ready(db: &Connection, ctx: &Context, id: &str) -> Result<Value, Error> {
    let snapshot = load(db, ctx, "snapshot", id)?;
    if snapshot["status"] != "completed"
        || snapshot_attributes(db, ctx, id)?["operation"] == "delete"
    {
        return Err(Error::new(
            "IncorrectState",
            "The snapshot is not completed",
        ));
    }
    Ok(snapshot)
}
pub(super) fn path(app: &App, id: &str) -> PathBuf {
    app.instances.directory(id).join("snapshot.qcow2")
}

pub(super) fn protect_volume(db: &Connection, ctx: &Context, id: &str) -> Result<(), Error> {
    let volume = load(db, ctx, "volume", id)?;
    if let Some(instance) = volume["attachmentSet"]
        .as_array()
        .and_then(|v| v.first())
        .and_then(|v| v["instanceId"].as_str())
    {
        images::protect_instance(db, ctx, instance)?;
    }
    let busy:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='snapshot' AND json_extract(document,'$.status')='pending' AND json_extract(attributes,'$.operation') IS NOT NULL AND json_extract(attributes,'$.sourceVolume')=?3)",params![ctx.account,ctx.region,id],|r|r.get(0))?;
    if busy {
        return Err(Error::new(
            "DependencyViolation",
            "A pending snapshot still needs this volume",
        ));
    }
    Ok(())
}

pub(super) async fn handle(
    app: &Arc<App>,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "DescribeSnapshots" {
        let db = app.store.lock()?;
        return describe(&db, ctx, input);
    }
    if action == "DescribeSnapshotAttribute" {
        let id = required(input, "SnapshotId")?;
        {
            let db = app.store.lock()?;
            load(&db, ctx, "snapshot", id)?;
        }
        return match required(input, "Attribute")? {
            "createVolumePermission" => Ok(json!({"snapshotId":id,"createVolumePermission":[]})),
            "productCodes" => Ok(json!({"snapshotId":id,"productCodes":[]})),
            _ => Err(invalid("Invalid snapshot attribute")),
        };
    }
    let _operation = app.store.ec2_operations.lock().await;
    let id = if action == "DeleteSnapshot" {
        let id = required(input, "SnapshotId")?;
        let mut db = app.store.lock()?;
        let tx = db.transaction()?;
        load(&tx, ctx, "snapshot", id)?;
        let image_busy: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM ec2_resources i, json_each(i.document,'$.blockDeviceMapping') m WHERE i.account=?1 AND i.region=?2 AND i.kind='image' AND (json_extract(i.document,'$.imageState')!='deregistered' OR json_extract(i.attributes,'$.operation') IS NOT NULL) AND json_extract(m.value,'$.ebs.snapshotId')=?3)",params![ctx.account,ctx.region,id],|r|r.get(0))?;
        if image_busy {
            return Err(Error::new(
                "InvalidSnapshot.InUse",
                "A registered AMI uses this snapshot",
            ));
        }
        let busy:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM ec2_resources WHERE account=?1 AND ((kind='snapshot' AND json_extract(attributes,'$.operation')='create' AND json_extract(attributes,'$.sourceSnapshot')=?2 AND json_extract(attributes,'$.sourceRegion')=?3) OR (kind='volume' AND region=?3 AND json_extract(attributes,'$.operation')='create' AND json_extract(document,'$.snapshotId')=?2)))",params![ctx.account,id,ctx.region],|r|r.get(0))?;
        if busy {
            return Err(Error::new(
                "InvalidSnapshot.InUse",
                "A pending copy or volume restore uses this snapshot",
            ));
        }
        let mut attrs = snapshot_attributes(&tx, ctx, id)?;
        attrs["operation"] = json!("delete");
        save_snapshot_attributes(&tx, ctx, id, &attrs)?;
        tx.commit()?;
        id.to_owned()
    } else {
        create(app, ctx, action, input)?
    };
    complete(app, ctx, &id).await?;
    if action == "DeleteSnapshot" {
        Ok(json!({"return":true}))
    } else if action == "CopySnapshot" {
        Ok(json!({"snapshotId":id}))
    } else {
        let db = app.store.lock()?;
        load(&db, ctx, "snapshot", &id)
    }
}
fn create(app: &App, ctx: &Context, action: &str, input: &Value) -> Result<String, Error> {
    for key in [
        "KmsKeyId",
        "OutpostArn",
        "DestinationOutpostArn",
        "DestinationAvailabilityZone",
        "DestinationAvailabilityZoneId",
        "CompletionDurationMinutes",
    ] {
        if input.get(key).is_some() {
            return Err(Error::unsupported(&format!("EBS snapshot {key}")));
        }
    }
    if input["Location"].as_str().is_some_and(|v| v != "regional") {
        return Err(Error::unsupported("Local snapshots"));
    }
    // SDKs generate PresignedUrl for cross-region copies. No remote AWS request is made.
    if input["Encrypted"]
        .as_str()
        .map(boolean)
        .transpose()?
        .unwrap_or(false)
    {
        return Err(Error::unsupported("Encrypted EBS snapshots"));
    }
    if input["DestinationRegion"]
        .as_str()
        .is_some_and(|v| v != ctx.region)
    {
        return Err(invalid("DestinationRegion must match the request region"));
    }
    let description = input["Description"].as_str().unwrap_or("");
    if description.chars().count() > 255 {
        return Err(invalid("Snapshot description exceeds 255 characters"));
    }
    let tags = tags(input, "snapshot")?;
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    let (size, volume, mut attrs) = if action == "CreateSnapshot" {
        let id = required(input, "VolumeId")?;
        let volume = load(&tx, ctx, "volume", id)?;
        if !matches!(text(&volume, "status"), "available" | "in-use")
            || volumes::volume_attributes(&tx, ctx, id)?
                .get("operation")
                .is_some()
        {
            return Err(Error::new(
                "IncorrectState",
                "Wait for the source volume operation to finish",
            ));
        }
        if let Some(attachment) = volume["attachmentSet"].as_array().and_then(|v| v.first()) {
            let instance_id = required(attachment, "instanceId")?;
            images::protect_instance(&tx, ctx, instance_id)?;
            let instance = load(&tx, ctx, "instance", instance_id)?;
            if !matches!(
                text(&instance["instanceState"], "name"),
                "running" | "stopped"
            ) {
                return Err(Error::new(
                    "IncorrectState",
                    "Wait for the source instance transition to finish",
                ));
            }
        }
        (
            volume["size"].clone(),
            id.to_owned(),
            json!({"sourceVolume":id}),
        )
    } else {
        let id = required(input, "SourceSnapshotId")?;
        let region = required(input, "SourceRegion")?;
        let source = Context {
            region: region.into(),
            ..ctx.clone()
        };
        if source.partition() != ctx.partition() {
            return Err(invalid("Snapshot copies cannot cross AWS partitions"));
        }
        let snapshot = ready(&tx, &source, id)?;
        (
            snapshot["volumeSize"].clone(),
            "vol-ffffffff".into(),
            json!({"sourceSnapshot":id,"sourceRegion":region}),
        )
    };
    attrs["operation"] = json!("create");
    let id = insert(
        &tx,
        ctx,
        size.as_u64().expect("snapshot size"),
        &volume,
        description,
        tags,
        attrs,
    )?;
    tx.commit()?;
    Ok(id)
}

pub(super) fn insert(
    db: &Connection,
    ctx: &Context,
    size: u64,
    volume: &str,
    description: &str,
    tags: Value,
    attrs: Value,
) -> Result<String, Error> {
    let id = new_id("snap");
    let snapshot = json!({"snapshotId":id,"volumeId":volume,"volumeSize":size,"status":"pending","progress":"0%","startTime":chrono::Utc::now().to_rfc3339(),"description":description,"ownerId":ctx.account,"encrypted":false,"storageTier":"standard","tagSet":tags});
    save(db, ctx, "snapshot", &id, &snapshot)?;
    save_snapshot_attributes(db, ctx, &id, &attrs)?;
    Ok(id)
}
fn describe(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let mut rows = selected(db, ctx, "snapshot", "SnapshotId", input)?;
    for selector in ["Owner", "RestorableBy"] {
        let owners = values(input, selector);
        if !owners.is_empty() && !owners.iter().any(|v| v == "self" || v == &ctx.account) {
            rows.clear();
        }
    }
    let mut scope = input.clone();
    scope.as_object_mut().unwrap().remove("NextToken");
    scope.as_object_mut().unwrap().remove("MaxResults");
    let scope = format!("{}:{}:{}", ctx.account, ctx.region, scope);
    let after = if let Some(token) = input["NextToken"].as_str() {
        let raw = URL_SAFE_NO_PAD
            .decode(token)
            .map_err(|_| invalid("Invalid NextToken"))?;
        let cursor: Value =
            serde_json::from_slice(&raw).map_err(|_| invalid("Invalid NextToken"))?;
        if cursor["scope"] != scope {
            return Err(invalid("NextToken does not match this request"));
        }
        required(&cursor, "after")?.to_owned()
    } else {
        String::new()
    };
    let limit = input
        .get("MaxResults")
        .map(|v| {
            v.as_str()
                .and_then(|v| v.parse::<usize>().ok())
                .filter(|v| (5..=1000).contains(v))
                .ok_or_else(|| invalid("MaxResults must be between 5 and 1000"))
        })
        .transpose()?
        .unwrap_or(1000);
    rows.retain(|v| text(v, "snapshotId") > after.as_str());
    rows.sort_by(|a, b| text(a, "snapshotId").cmp(text(b, "snapshotId")));
    let more = rows.len() > limit;
    rows.truncate(limit);
    let mut result = json!({"snapshotSet":rows});
    if more {
        result["nextToken"] = json!(URL_SAFE_NO_PAD.encode(
            json!({"scope":scope,"after":result["snapshotSet"][limit-1]["snapshotId"]}).to_string()
        ));
    }
    Ok(result)
}

async fn complete(app: &App, ctx: &Context, id: &str) -> Result<(), Error> {
    let (snapshot, attrs) = {
        let db = app.store.lock()?;
        (
            load(&db, ctx, "snapshot", id)?,
            snapshot_attributes(&db, ctx, id)?,
        )
    };
    let operation = text(&attrs, "operation");
    if operation.is_empty() || operation == "capture" {
        return Ok(());
    }
    let directory = app.instances.directory(id);
    let final_path = path(app, id);
    if operation == "delete" {
        cancel_copy(app, id).await?;
        if snapshot["status"] == "pending"
            && let Some(volume) = attrs["sourceVolume"].as_str()
            && let Some((port, _)) = live_source(app, ctx, volume)?
        {
            cleanup_job(port, id, true).await?;
        }
        if directory.exists() {
            fs::remove_dir_all(&directory).map_err(runtime_error)?;
        }
        {
            let db = app.store.lock()?;
            remove(&db, ctx, "snapshot", id)?;
        }
        return Ok(());
    }
    fs::create_dir_all(&directory).map_err(runtime_error)?;
    if !final_path.exists() {
        let staged = directory.join("creating.qcow2");
        let copied = if let Some(source) = attrs["sourceFile"].as_str() {
            copy_disk(
                app,
                id,
                std::path::Path::new(source),
                &staged,
                snapshot["volumeSize"].as_u64().expect("snapshot size"),
            )
            .await?
        } else if let Some(source) = attrs["sourceSnapshot"].as_str() {
            let source_ctx = Context {
                region: required(&attrs, "sourceRegion")?.into(),
                ..ctx.clone()
            };
            {
                let db = app.store.lock()?;
                ready(&db, &source_ctx, source)?;
            }
            copy_disk(
                app,
                id,
                &path(app, source),
                &staged,
                snapshot["volumeSize"].as_u64().expect("snapshot size"),
            )
            .await?
        } else {
            let volume = required(&attrs, "sourceVolume")?;
            if let Some((port, node)) = live_source(app, ctx, volume)? {
                live_backup(
                    app,
                    port,
                    &node,
                    id,
                    &staged,
                    snapshot["volumeSize"].as_u64().expect("snapshot size"),
                )
                .await?
            } else {
                let source = {
                    let db = app.store.lock()?;
                    load(&db, ctx, "volume", volume)?;
                    volumes::disk(app, volume, &volumes::volume_attributes(&db, ctx, volume)?)
                };
                copy_disk(
                    app,
                    id,
                    &source,
                    &staged,
                    snapshot["volumeSize"].as_u64().expect("snapshot size"),
                )
                .await?
            }
        };
        match copied {
            CopyState::Pending => return Ok(()),
            CopyState::Failed(message) => {
                let mut db = app.store.lock()?;
                let tx = db.transaction()?;
                let mut snapshot = load(&tx, ctx, "snapshot", id)?;
                snapshot["status"] = json!("error");
                snapshot["statusMessage"] = json!(message);
                let mut attrs = snapshot_attributes(&tx, ctx, id)?;
                attrs.as_object_mut().unwrap().remove("operation");
                save(&tx, ctx, "snapshot", id, &snapshot)?;
                save_snapshot_attributes(&tx, ctx, id, &attrs)?;
                tx.commit()?;
                forget_copy(app, id);
                return Ok(());
            }
            CopyState::Complete => {}
        }
        publish(&staged, &final_path)?;
    }
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    let mut snapshot = load(&tx, ctx, "snapshot", id)?;
    snapshot["status"] = json!("completed");
    snapshot["progress"] = json!("100%");
    snapshot["completionTime"] = json!(chrono::Utc::now().to_rfc3339());
    let mut attrs = snapshot_attributes(&tx, ctx, id)?;
    attrs.as_object_mut().unwrap().remove("operation");
    save(&tx, ctx, "snapshot", id, &snapshot)?;
    save_snapshot_attributes(&tx, ctx, id, &attrs)?;
    tx.commit()?;
    forget_copy(app, id);
    Ok(())
}
fn live_source(app: &App, ctx: &Context, volume: &str) -> Result<Option<(u16, String)>, Error> {
    let db = app.store.lock()?;
    let volume = load(&db, ctx, "volume", volume)?;
    let Some(attachment) = volume["attachmentSet"].as_array().and_then(|v| v.first()) else {
        return Ok(None);
    };
    let instance = load(&db, ctx, "instance", required(attachment, "instanceId")?)?;
    if instance["instanceState"]["name"] != "running"
        || !app
            .instances
            .children
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains_key(text(&instance, "instanceId"))
    {
        return Ok(None);
    }
    let port = attributes(&db, ctx, text(&instance, "instanceId"))?["qmpPort"]
        .as_u64()
        .ok_or_else(|| Error::internal("Missing VM control port"))? as u16;
    Ok(Some((
        port,
        if instance["blockDeviceMapping"][0]["ebs"]["volumeId"] == volume["volumeId"] {
            "root".into()
        } else {
            required(&volume, "volumeId")?.into()
        },
    )))
}
pub(super) enum CopyState {
    Pending,
    Complete,
    Failed(String),
}

pub(super) async fn cancel_copy(app: &App, id: &str) -> Result<(), Error> {
    let child = app
        .instances
        .copies
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .remove(id);
    if let Some(mut child) = child
        && let Err(error) = child.kill().await
    {
        app.instances
            .copies
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(id.to_owned(), child);
        return Err(runtime_error(error));
    }
    Ok(())
}
pub(super) fn forget_copy(app: &App, id: &str) {
    app.instances
        .copies
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .remove(id);
}
pub(super) async fn copy_disk(
    app: &App,
    id: &str,
    source: &std::path::Path,
    staged: &std::path::Path,
    size: u64,
) -> Result<CopyState, Error> {
    let log_path = staged.with_extension("log");
    let status = {
        let mut copies = app
            .instances
            .copies
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(child) = copies.get_mut(id) {
            child.try_wait().map_err(runtime_error)?
        } else {
            if staged.exists() {
                fs::remove_file(staged).map_err(runtime_error)?;
            }
            let log = fs::File::create(&log_path).map_err(runtime_error)?;
            let mut command = Command::new(&app.instances.qemu_img);
            command
                .kill_on_drop(true)
                .args(["convert", "-f", "qcow2", "-O", "qcow2"])
                .arg(source)
                .arg(staged)
                .stdin(Stdio::null())
                .stdout(log.try_clone().map_err(runtime_error)?)
                .stderr(log);
            #[cfg(target_os = "linux")]
            terminate_with_parent(&mut command);
            match command.spawn() {
                Ok(child) => {
                    copies.insert(id.to_owned(), child);
                }
                Err(error) => return Ok(CopyState::Failed(error.to_string())),
            }
            return Ok(CopyState::Pending);
        }
    };
    let Some(status) = status else {
        return Ok(CopyState::Pending);
    };
    if !status.success() {
        return Ok(CopyState::Failed(format!(
            "Disk copy exited ({status}): {}",
            fs::read_to_string(&log_path).unwrap_or_default().trim()
        )));
    }
    let output = Command::new(&app.instances.qemu_img)
        .kill_on_drop(true)
        .args(["resize", "-f", "qcow2"])
        .arg(staged)
        .arg(format!("{size}G"))
        .output()
        .await
        .map_err(runtime_error)?;
    if !output.status.success() {
        return Ok(CopyState::Failed(format!(
            "Disk resize exited ({}): {}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        )));
    }
    Ok(CopyState::Complete)
}
pub(super) fn publish(staged: &std::path::Path, target: &std::path::Path) -> Result<(), Error> {
    fs::File::open(staged)
        .and_then(|f| f.sync_all())
        .map_err(runtime_error)?;
    fs::rename(staged, target).map_err(runtime_error)?;
    fs::File::open(target.parent().expect("disk directory"))
        .and_then(|f| f.sync_all())
        .map_err(runtime_error)?;
    Ok(())
}
async fn cleanup_job(port: u16, id: &str, cancel: bool) -> Result<(), Error> {
    let jobs = qmp(port, json!({"execute":"query-jobs"})).await?;
    if let Some(job) = jobs
        .as_array()
        .into_iter()
        .flatten()
        .find(|v| v["id"] == id)
    {
        if job["status"] != "concluded" {
            if !cancel {
                return Err(Error::internal("Snapshot copy is still running"));
            }
            qmp(port, json!({"execute":"job-cancel","arguments":{"id":id}})).await?;
            for _ in 0..100 {
                let jobs = qmp(port, json!({"execute":"query-jobs"})).await?;
                if jobs
                    .as_array()
                    .into_iter()
                    .flatten()
                    .find(|v| v["id"] == id)
                    .is_none_or(|v| v["status"] == "concluded")
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
        qmp(port, json!({"execute":"job-dismiss","arguments":{"id":id}})).await?;
    }
    let nodes = qmp(port, json!({"execute":"query-named-block-nodes"})).await?;
    if nodes
        .as_array()
        .into_iter()
        .flatten()
        .any(|v| v["node-name"] == id)
    {
        qmp(
            port,
            json!({"execute":"blockdev-del","arguments":{"node-name":id}}),
        )
        .await?;
    }
    Ok(())
}
async fn live_backup(
    app: &App,
    port: u16,
    node: &str,
    id: &str,
    staged: &std::path::Path,
    size: u64,
) -> Result<CopyState, Error> {
    let jobs = qmp(port, json!({"execute":"query-jobs"})).await?;
    if !jobs.as_array().into_iter().flatten().any(|v| v["id"] == id) {
        cleanup_job(port, id, false).await?;
        if staged.exists() {
            fs::remove_file(staged).map_err(runtime_error)?;
        }
        let output = Command::new(&app.instances.qemu_img)
            .kill_on_drop(true)
            .args(["create", "-f", "qcow2"])
            .arg(staged)
            .arg(format!("{size}G"))
            .output()
            .await;
        let output = match output {
            Ok(output) => output,
            Err(error) => return Ok(CopyState::Failed(error.to_string())),
        };
        if !output.status.success() {
            return Ok(CopyState::Failed(format!(
                "Snapshot target creation exited ({}): {}",
                output.status,
                String::from_utf8_lossy(&output.stderr)
            )));
        }
        qmp(port,json!({"execute":"blockdev-add","arguments":{"driver":"qcow2","node-name":id,"file":{"driver":"file","filename":staged}}})).await?;
        qmp(port,json!({"execute":"blockdev-backup","arguments":{"job-id":id,"device":node,"target":id,"sync":"full","auto-dismiss":false}})).await?;
    }
    let jobs = qmp(port, json!({"execute":"query-jobs"})).await?;
    let job = jobs
        .as_array()
        .into_iter()
        .flatten()
        .find(|v| v["id"] == id)
        .ok_or_else(|| Error::internal("Snapshot backup job disappeared"))?;
    if job["status"] != "concluded" {
        return Ok(CopyState::Pending);
    }
    let failure = job["error"].as_str().map(str::to_owned);
    cleanup_job(port, id, false).await?;
    Ok(match failure {
        Some(message) => CopyState::Failed(message),
        None => CopyState::Complete,
    })
}
pub(super) async fn reconcile(app: &App) -> Result<(), Error> {
    let rows = {
        let db = app.store.lock()?;
        let mut stmt=db.prepare("SELECT account,region,id FROM ec2_resources WHERE kind='snapshot' AND json_extract(attributes,'$.operation') IS NOT NULL ORDER BY id")?;
        stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for (account, region, id) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: app.endpoint.clone(),
            identity: None,
            access_key: String::new(),
        };
        if let Err(error) = complete(app, &ctx, &id).await {
            tracing::error!(%id,%error,"EBS snapshot operation will retry");
        }
    }
    Ok(())
}
