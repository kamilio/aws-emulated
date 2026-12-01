use super::*;

pub(super) fn handles(action: &str) -> bool {
    matches!(
        action,
        "CreateVolume"
            | "DeleteVolume"
            | "ModifyVolume"
            | "DescribeVolumesModifications"
            | "AttachVolume"
            | "DetachVolume"
    )
}

pub(super) fn volume_attributes(db: &Connection, ctx: &Context, id: &str) -> Result<Value, Error> {
    let value: String=db.query_row("SELECT attributes FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='volume' AND id=?3",params![ctx.account,ctx.region,id],|r|r.get(0)).optional()?.ok_or_else(||missing("volume",id))?;
    Ok(serde_json::from_str(&value)?)
}
fn store_attributes(db: &Connection, ctx: &Context, id: &str, value: &Value) -> Result<(), Error> {
    db.execute("UPDATE ec2_resources SET attributes=?1 WHERE account=?2 AND region=?3 AND kind='volume' AND id=?4",params![value.to_string(),ctx.account,ctx.region,id])?;
    Ok(())
}
fn directory(app: &App, id: &str, attrs: &Value) -> PathBuf {
    app.instances
        .directory(attrs["diskInstanceId"].as_str().unwrap_or(id))
}
pub(super) fn disk(app: &App, id: &str, attrs: &Value) -> PathBuf {
    directory(app, id, attrs).join(if attrs["diskInstanceId"].is_string() {
        "root.qcow2"
    } else {
        "volume.qcow2"
    })
}
fn number(
    input: &Value,
    name: &str,
    default: Option<u64>,
    min: u64,
    max: u64,
) -> Result<u64, Error> {
    let value = match input.get(name) {
        Some(v) => v.as_str().and_then(|v| v.parse::<u64>().ok()),
        None => default,
    }
    .filter(|v| (min..=max).contains(v))
    .ok_or_else(|| invalid(&format!("Invalid {name}: expected {min} through {max}")))?;
    Ok(value)
}
fn settings(input: &Value, previous: Option<&Value>) -> Result<Value, Error> {
    for key in ["KmsKeyId", "OutpostArn", "VolumeInitializationRate"] {
        if input.get(key).is_some() {
            return Err(Error::unsupported(&format!("EBS {key}")));
        }
    }
    for key in ["Encrypted", "MultiAttachEnabled"] {
        if input[key]
            .as_str()
            .map(boolean)
            .transpose()?
            .unwrap_or(false)
        {
            return Err(Error::unsupported(&format!("EBS {key}")));
        }
    }
    let kind = input["VolumeType"]
        .as_str()
        .or_else(|| previous.and_then(|v| v["volumeType"].as_str()))
        .unwrap_or("gp2");
    let size = number(
        input,
        "Size",
        previous.and_then(|v| v["size"].as_u64()),
        1,
        if kind == "gp3" { 65536 } else { 16384 },
    )?;
    if previous.is_some_and(|v| v["size"].as_u64().is_some_and(|old| size < old)) {
        return Err(invalid("EBS volumes cannot shrink"));
    }
    let (iops, throughput) = match kind {
        "gp2" => {
            if input.get("Iops").is_some() || input.get("Throughput").is_some() {
                return Err(invalid(
                    "gp2 does not accept provisioned IOPS or throughput",
                ));
            }
            ((size * 3).clamp(100, 16000), None)
        }
        "gp3" => {
            let old = previous.filter(|v| v["volumeType"] == "gp3");
            (
                number(
                    input,
                    "Iops",
                    Some(old.and_then(|v| v["iops"].as_u64()).unwrap_or(3000)),
                    3000,
                    80000,
                )?,
                Some(number(
                    input,
                    "Throughput",
                    Some(old.and_then(|v| v["throughput"].as_u64()).unwrap_or(125)),
                    125,
                    2000,
                )?),
            )
        }
        _ => return Err(Error::unsupported("EBS volume type; select gp2 or gp3")),
    };
    if let Some(throughput) = throughput {
        validate_gp3(size, iops, throughput)?;
    }
    Ok(
        json!({"size":size,"volumeType":kind,"iops":iops,"throughput":throughput,"multiAttachEnabled":false,"encrypted":false}),
    )
}

pub(super) fn creation_settings(
    db: &Connection,
    ctx: &Context,
    input: &Value,
) -> Result<Value, Error> {
    let source = input["SnapshotId"]
        .as_str()
        .map(|id| snapshots::ready(db, ctx, id))
        .transpose()?;
    let previous = source.map(|snapshot| json!({"size":snapshot["volumeSize"]}));
    settings(input, previous.as_ref())
}

pub(super) fn validate_gp3(size: u64, iops: u64, throughput: u64) -> Result<(), Error> {
    if iops > (size * 500).max(3000) {
        return Err(invalid("gp3 IOPS above 3000 cannot exceed 500 per GiB"));
    }
    if throughput * 4 > iops {
        return Err(invalid("gp3 throughput cannot exceed 0.25 MiB/s per IOPS"));
    }
    Ok(())
}

pub(super) async fn handle(
    app: &Arc<App>,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let _operation = app.store.ec2_operations.lock().await;
    if matches!(action, "AttachVolume" | "DetachVolume") {
        return attachment(app, ctx, action, input).await;
    }
    if action == "DescribeVolumesModifications" {
        let db = app.store.lock()?;
        let mut selectors = input.clone();
        selectors
            .as_object_mut()
            .unwrap()
            .retain(|key, _| !key.starts_with("Filter."));
        let volumes = selected(&db, ctx, "volume", "VolumeId", &selectors)?;
        let mut changes = Vec::new();
        for volume in volumes {
            let attrs = volume_attributes(&db, ctx, text(&volume, "volumeId"))?;
            if let Some(modification) = attrs.get("modification") {
                changes.push(modification.clone());
            }
        }
        for filter in indexed(input, "Filter") {
            let name = required(&filter, "Name")?;
            let key = match name {
                "modification-state" => "modificationState",
                "original-iops" => "originalIops",
                "original-size" => "originalSize",
                "original-volume-type" => "originalVolumeType",
                "originalMultiAttachEnabled" => "originalMultiAttachEnabled",
                "start-time" => "startTime",
                "target-iops" => "targetIops",
                "target-size" => "targetSize",
                "target-volume-type" => "targetVolumeType",
                "targetMultiAttachEnabled" => "targetMultiAttachEnabled",
                "volume-id" => "volumeId",
                _ => return Err(invalid(&format!("Unsupported modification filter {name}"))),
            };
            let patterns = values(&filter, "Value")
                .iter()
                .map(|value| {
                    glob::Pattern::new(value).map_err(|_| invalid("Invalid filter pattern"))
                })
                .collect::<Result<Vec<_>, _>>()?;
            changes.retain(|change| {
                let value = change[key]
                    .as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| change[key].to_string());
                patterns.iter().any(|pattern| pattern.matches(&value))
            });
        }
        return Ok(json!({"volumeModificationSet":changes}));
    }
    let id = if action == "CreateVolume" {
        create(app, ctx, input)?
    } else {
        required(input, "VolumeId")?.to_owned()
    };
    if action != "CreateVolume" {
        let mut db = app.store.lock()?;
        let tx = db.transaction()?;
        let mut volume = load(&tx, ctx, "volume", &id)?;
        snapshots::protect_volume(&tx, ctx, &id)?;
        let mut attrs = volume_attributes(&tx, ctx, &id)?;
        if action == "DeleteVolume" {
            if !matches!(
                text(&volume, "status"),
                "available" | "error" | "deleting" | "creating"
            ) || volume["attachmentSet"]
                .as_array()
                .is_some_and(|v| !v.is_empty())
            {
                return Err(Error::new(
                    "VolumeInUse",
                    "The volume is attached or has a pending operation",
                ));
            }
            if let Some(instance) = attrs["diskInstanceId"].as_str()
                && load(&tx, ctx, "instance", instance)?["instanceState"]["name"] != "terminated"
            {
                return Err(Error::new(
                    "VolumeInUse",
                    "The volume still belongs to an instance",
                ));
            }
            volume["status"] = json!("deleting");
            attrs["operation"] = json!("delete");
        } else {
            if attrs.get("operation").is_some() {
                return Err(Error::new(
                    "IncorrectModificationState",
                    "A volume operation is already pending",
                ));
            }
            if !matches!(text(&volume, "status"), "available" | "in-use") {
                return Err(Error::new(
                    "IncorrectState",
                    "The volume cannot be modified in its current state",
                ));
            }
            let target = settings(input, Some(&volume))?;
            attrs["target"] = target.clone();
            attrs["operation"] = json!("modify");
            attrs["modification"] = json!({"volumeId":id,"modificationState":"modifying","progress":0,"startTime":chrono::Utc::now().to_rfc3339(),"originalSize":volume["size"],"targetSize":target["size"],"originalVolumeType":volume["volumeType"],"targetVolumeType":target["volumeType"],"originalIops":volume["iops"],"targetIops":target["iops"],"originalThroughput":volume["throughput"],"targetThroughput":target["throughput"],"originalMultiAttachEnabled":false,"targetMultiAttachEnabled":false});
        }
        save(&tx, ctx, "volume", &id, &volume)?;
        store_attributes(&tx, ctx, &id, &attrs)?;
        tx.commit()?;
    }
    complete(app, ctx, &id).await?;
    let db = app.store.lock()?;
    match action {
        "CreateVolume" => load(&db, ctx, "volume", &id),
        "DeleteVolume" => Ok(json!({"return":true})),
        _ => Ok(json!({"volumeModification":volume_attributes(&db,ctx,&id)?["modification"]})),
    }
}

fn create(app: &App, ctx: &Context, input: &Value) -> Result<String, Error> {
    let zones = (b'a'..=b'f')
        .map(|letter| format!("{}{}", ctx.region, letter as char))
        .collect::<Vec<_>>();
    let zone = if let Some(id) = input["AvailabilityZoneId"].as_str() {
        zones
            .iter()
            .find(|v| zone_id(v) == id)
            .cloned()
            .ok_or_else(|| invalid("Unknown availability zone ID"))?
    } else {
        required(input, "AvailabilityZone")?.to_owned()
    };
    if !zones.contains(&zone)
        || input["AvailabilityZone"]
            .as_str()
            .is_some_and(|v| v != zone)
    {
        return Err(invalid("Invalid or conflicting availability zone"));
    }
    let tags = tags(input, "volume")?;
    let token = input
        .get("ClientToken")
        .map(|v| {
            v.as_str()
                .filter(|v| !v.is_empty() && v.len() <= 64 && v.is_ascii())
                .ok_or_else(|| invalid("ClientToken must contain one to 64 ASCII characters"))
        })
        .transpose()?;
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    if let Some(token) = token {
        let old: Option<(String,String)>=tx.query_row("SELECT id,attributes FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='volume' AND json_extract(attributes,'$.clientToken')=?3",params![ctx.account,ctx.region,token],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
        if let Some((id, attributes)) = old {
            let attrs: Value = serde_json::from_str(&attributes)?;
            if attrs["request"] != *input {
                return Err(Error::new(
                    "IdempotentParameterMismatch",
                    "ClientToken was used with different volume parameters",
                ));
            }
            return Ok(id);
        }
    }
    let target = creation_settings(&tx, ctx, input)?;
    let id = new_id("vol");
    let mut volume = target;
    volume.as_object_mut().unwrap().extend(json!({"volumeId":id,"availabilityZone":zone,"availabilityZoneId":zone_id(&zone),"status":"creating","createTime":chrono::Utc::now().to_rfc3339(),"snapshotId":input["SnapshotId"].as_str().unwrap_or(""),"attachmentSet":[],"tagSet":tags}).as_object().unwrap().clone());
    save(&tx, ctx, "volume", &id, &volume)?;
    store_attributes(
        &tx,
        ctx,
        &id,
        &json!({"operation":"create","clientToken":token,"request":input}),
    )?;
    tx.commit()?;
    Ok(id)
}

async fn complete(app: &App, ctx: &Context, id: &str) -> Result<(), Error> {
    let (volume, attrs) = {
        let db = app.store.lock()?;
        (
            load(&db, ctx, "volume", id)?,
            volume_attributes(&db, ctx, id)?,
        )
    };
    let Some(operation) = attrs["operation"].as_str() else {
        return Ok(());
    };
    if matches!(operation, "attach" | "detach") {
        return complete_attachment(app, ctx, id, &volume, &attrs).await;
    }
    let path = disk(app, id, &attrs);
    match operation {
        "create" => {
            let directory = directory(app, id, &attrs);
            fs::create_dir_all(&directory).map_err(runtime_error)?;
            if let Some(instance) = attrs["diskInstanceId"].as_str()
                && text(&volume, "snapshotId").is_empty()
            {
                let image = {
                    let db = app.store.lock()?;
                    required(&load(&db, ctx, "instance", instance)?, "imageId")?.to_owned()
                };
                app.instances
                    .prepare_disk(
                        instance,
                        &image,
                        volume["size"].as_u64().expect("root volume size"),
                    )
                    .await?;
            }
            if !path.exists() {
                let staged = directory.join("creating.qcow2");
                let size = volume["size"]
                    .as_u64()
                    .ok_or_else(|| Error::internal("Missing volume size"))?;
                let snapshot = text(&volume, "snapshotId");
                if !snapshot.is_empty() {
                    {
                        let db = app.store.lock()?;
                        snapshots::ready(&db, ctx, snapshot)?;
                    }
                    match snapshots::copy_disk(
                        app,
                        id,
                        &snapshots::path(app, snapshot),
                        &staged,
                        size,
                    )
                    .await?
                    {
                        snapshots::CopyState::Pending => return Ok(()),
                        snapshots::CopyState::Failed(message) => {
                            let mut db = app.store.lock()?;
                            let tx = db.transaction()?;
                            let mut volume = load(&tx, ctx, "volume", id)?;
                            volume["status"] = json!("error");
                            let mut attrs = volume_attributes(&tx, ctx, id)?;
                            attrs["copyError"] = json!(message);
                            attrs.as_object_mut().unwrap().remove("operation");
                            save(&tx, ctx, "volume", id, &volume)?;
                            store_attributes(&tx, ctx, id, &attrs)?;
                            tx.commit()?;
                            snapshots::forget_copy(app, id);
                            tracing::error!(%id,%message,"EBS volume restore failed");
                            return Ok(());
                        }
                        snapshots::CopyState::Complete => {}
                    }
                } else {
                    if staged.exists() {
                        fs::remove_file(&staged).map_err(runtime_error)?;
                    }
                    let output = Command::new(&app.instances.qemu_img)
                        .kill_on_drop(true)
                        .args(["create", "-f", "qcow2"])
                        .arg(&staged)
                        .arg(format!("{size}G"))
                        .output()
                        .await
                        .map_err(runtime_error)?;
                    if !output.status.success() {
                        return Err(runtime_error(String::from_utf8_lossy(&output.stderr)));
                    }
                }
                snapshots::publish(&staged, &path)?;
            }
        }
        "delete" => {
            snapshots::cancel_copy(app, id).await?;
            let directory = directory(app, id, &attrs);
            if let Some(instance) = attrs["diskInstanceId"].as_str() {
                app.instances.archive_console(instance)?;
            }
            if directory.exists() {
                fs::remove_dir_all(directory).map_err(runtime_error)?;
            }
        }
        "modify" => {
            let size = attrs["target"]["size"]
                .as_u64()
                .ok_or_else(|| Error::internal("Missing resize target"))?;
            if volume["size"].as_u64() != Some(size) {
                let attachment = volume["attachmentSet"].as_array().and_then(|v| v.first());
                let live = if let Some(attachment) = attachment {
                    let db = app.store.lock()?;
                    let instance = load(&db, ctx, "instance", required(attachment, "instanceId")?)?;
                    if instance["instanceState"]["name"] == "running" {
                        Some((
                            attributes(&db, ctx, text(&instance, "instanceId"))?,
                            instance["blockDeviceMapping"][0]["ebs"]["volumeId"] == id,
                        ))
                    } else {
                        None
                    }
                } else {
                    None
                };
                if let Some((instance, root)) = live {
                    qmp(instance["qmpPort"].as_u64().ok_or_else(||Error::internal("Missing VM control port"))? as u16,json!({"execute":"block_resize","arguments":{"node-name":if root {"root"}else{id},"size":size*1024*1024*1024}})).await?;
                } else {
                    let output = Command::new(&app.instances.qemu_img)
                        .kill_on_drop(true)
                        .args(["resize", "-f", "qcow2"])
                        .arg(&path)
                        .arg(format!("{size}G"))
                        .output()
                        .await
                        .map_err(runtime_error)?;
                    if !output.status.success() {
                        return Err(runtime_error(String::from_utf8_lossy(&output.stderr)));
                    }
                }
            }
        }
        _ => return Err(Error::internal("Unknown saved EBS operation")),
    }
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    if operation == "delete" {
        remove(&tx, ctx, "volume", id)?;
    } else {
        let mut current = load(&tx, ctx, "volume", id)?;
        let mut attributes = volume_attributes(&tx, ctx, id)?;
        if operation == "create" {
            current["status"] = json!(if current["attachmentSet"]
                .as_array()
                .is_some_and(|v| !v.is_empty())
            {
                "in-use"
            } else {
                "available"
            });
        } else {
            for (key, value) in attrs["target"]
                .as_object()
                .ok_or_else(|| Error::internal("Invalid saved volume target"))?
            {
                current[key] = value.clone();
            }
            attributes["modification"]["modificationState"] = json!("completed");
            attributes["modification"]["progress"] = json!(100);
            attributes["modification"]["endTime"] = json!(chrono::Utc::now().to_rfc3339());
            attributes.as_object_mut().unwrap().remove("target");
        }
        attributes.as_object_mut().unwrap().remove("operation");
        save(&tx, ctx, "volume", id, &current)?;
        store_attributes(&tx, ctx, id, &attributes)?;
    }
    tx.commit()?;
    snapshots::forget_copy(app, id);
    Ok(())
}

pub(super) async fn reconcile(app: &App) -> Result<(), Error> {
    let rows = {
        let db = app.store.lock()?;
        // Snapshot-backed pending launches own their disk preparation and failure cleanup.
        let mut stmt = db.prepare(
            "SELECT v.account,v.region,v.id FROM ec2_resources v
            WHERE v.kind='volume' AND json_extract(v.attributes,'$.operation') IS NOT NULL
            AND NOT EXISTS (SELECT 1 FROM ec2_resources i WHERE i.kind='instance'
                AND i.account=v.account AND i.region=v.region
                AND i.id=json_extract(v.document,'$.attachmentSet[0].instanceId')
                AND json_extract(i.document,'$.instanceState.name')='pending'
                AND json_extract(i.attributes,'$.asyncLaunch')=true)",
        )?;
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
            tracing::error!(%id,%error,"EBS volume operation failed");
        }
    }
    Ok(())
}

pub(super) fn device_slot(device: &str) -> Result<&str, Error> {
    let slot = device.strip_prefix("/dev/sd")
        .or_else(|| device.strip_prefix("/dev/xvd"))
        .or_else(|| device.strip_prefix("/dev/vd"))
        .filter(|slot| slot.len() == 1 && matches!(slot.as_bytes()[0], b'b'..=b'z'))
        .ok_or_else(|| invalid("Use a data device from /dev/sdb through /dev/sdz, /dev/xvdb through /dev/xvdz, or /dev/vdb through /dev/vdz"))?;
    Ok(slot)
}

async fn attachment(app: &App, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let id = required(input, "VolumeId")?;
    let attach = action == "AttachVolume";
    {
        let mut db = app.store.lock()?;
        let tx = db.transaction()?;
        let mut volume = load(&tx, ctx, "volume", id)?;
        snapshots::protect_volume(&tx, ctx, id)?;
        let mut attrs = volume_attributes(&tx, ctx, id)?;
        let old = volume["attachmentSet"]
            .as_array()
            .and_then(|v| v.first())
            .cloned();
        if attach {
            let instance_id = required(input, "InstanceId")?;
            images::protect_instance(&tx, ctx, instance_id)?;
            let device = required(input, "Device")?;
            let slot = device_slot(device)?;
            let mut instance = load(&tx, ctx, "instance", instance_id)?;
            if !matches!(
                text(&instance["instanceState"], "name"),
                "running" | "stopped"
            ) {
                return Err(Error::new(
                    "IncorrectInstanceState",
                    "Attach volumes to a running or stopped instance",
                ));
            }
            if instance["placement"]["availabilityZone"] != volume["availabilityZone"] {
                return Err(invalid(
                    "The volume and instance must be in the same availability zone",
                ));
            }
            if let Some(old) = old {
                if old["instanceId"] != instance_id
                    || old["device"] != device
                    || old["status"] == "detaching"
                {
                    return Err(Error::new(
                        "VolumeInUse",
                        "The volume already has an attachment",
                    ));
                }
                if old["status"] == "attached" {
                    return Ok(old);
                }
            } else {
                if volume["status"] != "available" || attrs.get("operation").is_some() {
                    return Err(Error::new("IncorrectState", "The volume is not available"));
                }
                if let Some(origin) = attrs["diskInstanceId"].as_str()
                    && load(&tx, ctx, "instance", origin)?["instanceState"]["name"] != "terminated"
                {
                    return Err(Error::new(
                        "VolumeInUse",
                        "A retained root disk requires its original instance to be terminated",
                    ));
                }
                if attrs["diskInstanceId"].is_string()
                    && attributes(&tx, ctx, instance_id)?["rootDevicePinned"] != true
                {
                    return Err(Error::new(
                        "IncorrectInstanceState",
                        "Let the supported guest finish its initial boot before attaching a retained root disk; its boot device must be pinned first",
                    ));
                }
                if instance["blockDeviceMapping"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|mapping| device_slot(text(mapping, "deviceName")).ok() == Some(slot))
                {
                    return Err(invalid("The device name is already in use"));
                }
                let now = chrono::Utc::now().to_rfc3339();
                let attachment = json!({"volumeId":id,"instanceId":instance_id,"device":device,"status":"attaching","attachTime":now,"deleteOnTermination":false});
                volume["attachmentSet"] = json!([attachment]);
                volume["status"] = json!("in-use");
                attrs["operation"] = json!("attach");
                instance["blockDeviceMapping"].as_array_mut().ok_or_else(|| Error::internal("Missing instance block devices"))?.push(json!({"deviceName":device,"ebs":{"volumeId":id,"status":"attaching","attachTime":now,"deleteOnTermination":false}}));
                save(&tx, ctx, "instance", instance_id, &instance)?;
                save(&tx, ctx, "volume", id, &volume)?;
                store_attributes(&tx, ctx, id, &attrs)?;
            }
        } else {
            let old =
                old.ok_or_else(|| Error::new("IncorrectState", "The volume is not attached"))?;
            if input["InstanceId"]
                .as_str()
                .is_some_and(|v| old["instanceId"] != v)
                || input["Device"].as_str().is_some_and(|v| old["device"] != v)
            {
                return Err(Error::new(
                    "InvalidAttachment.NotFound",
                    "No matching volume attachment",
                ));
            }
            let instance_id = required(&old, "instanceId")?;
            let mut instance = load(&tx, ctx, "instance", instance_id)?;
            if instance["blockDeviceMapping"][0]["ebs"]["volumeId"] == id {
                return Err(Error::unsupported("Detaching an instance root volume"));
            }
            if !matches!(
                text(&instance["instanceState"], "name"),
                "running" | "stopped"
            ) {
                return Err(Error::new(
                    "IncorrectInstanceState",
                    "Detach volumes from a running or stopped instance",
                ));
            }
            if attrs.get("operation").is_some() && attrs["operation"] != "detach" {
                return Err(Error::new(
                    "IncorrectState",
                    "The volume has a pending operation",
                ));
            }
            if let Some(force) = input["Force"].as_str() {
                boolean(force)?;
            }
            volume["attachmentSet"][0]["status"] = json!("detaching");
            attrs["operation"] = json!("detach");
            for mapping in instance["blockDeviceMapping"]
                .as_array_mut()
                .into_iter()
                .flatten()
            {
                if mapping["ebs"]["volumeId"] == id {
                    mapping["ebs"]["status"] = json!("detaching");
                }
            }
            save(&tx, ctx, "instance", instance_id, &instance)?;
            save(&tx, ctx, "volume", id, &volume)?;
            store_attributes(&tx, ctx, id, &attrs)?;
        }
        tx.commit()?;
    }
    // Keep the detached response even though completion removes the attachment.
    let mut response = {
        let db = app.store.lock()?;
        load(&db, ctx, "volume", id)?["attachmentSet"][0].clone()
    };
    complete(app, ctx, id).await?;
    let db = app.store.lock()?;
    let volume = load(&db, ctx, "volume", id)?;
    if attach {
        Ok(volume["attachmentSet"][0].clone())
    } else {
        response["status"] = json!(if volume["status"] == "available" {
            "detached"
        } else {
            "detaching"
        });
        Ok(response)
    }
}

fn block_device(app: &App, id: &str, attrs: &Value) -> Value {
    json!({"driver":"qcow2","node-name":id,"file":{"driver":"file","filename":disk(app,id,attrs)}})
}
fn guest_device(id: &str) -> Value {
    json!({"driver":"scsi-hd","bus":"ebs.0","drive":id,"id":id,"serial":id})
}

pub(super) fn add_devices(
    app: &App,
    ctx: &Context,
    instance: &Value,
    command: &mut Command,
) -> Result<(), Error> {
    command.args(["-device", "virtio-scsi-pci,id=ebs"]);
    let db = app.store.lock()?;
    for mapping in instance["blockDeviceMapping"]
        .as_array()
        .into_iter()
        .flatten()
        .skip(1)
    {
        let id = required(&mapping["ebs"], "volumeId")?;
        let volume = load(&db, ctx, "volume", id)?;
        if volume["attachmentSet"][0]["status"] == "detaching" {
            continue;
        }
        let attrs = volume_attributes(&db, ctx, id)?;
        command
            .arg("-blockdev")
            .arg(block_device(app, id, &attrs).to_string());
        command.arg("-device").arg(guest_device(id).to_string());
    }
    Ok(())
}

async fn device_present(port: u16, id: &str) -> Result<bool, Error> {
    let devices = qmp(
        port,
        json!({"execute":"qom-list","arguments":{"path":"/machine/peripheral"}}),
    )
    .await?;
    Ok(devices
        .as_array()
        .into_iter()
        .flatten()
        .any(|device| device["name"] == id))
}
async fn block_present(port: u16, id: &str) -> Result<bool, Error> {
    let nodes = qmp(port, json!({"execute":"query-named-block-nodes"})).await?;
    Ok(nodes
        .as_array()
        .into_iter()
        .flatten()
        .any(|node| node["node-name"] == id))
}

async fn complete_attachment(
    app: &App,
    ctx: &Context,
    id: &str,
    volume: &Value,
    attrs: &Value,
) -> Result<(), Error> {
    let attached = volume["attachmentSet"]
        .as_array()
        .and_then(|v| v.first())
        .ok_or_else(|| Error::internal("Missing pending volume attachment"))?;
    let instance_id = required(attached, "instanceId")?;
    let (instance, instance_attrs) = {
        let db = app.store.lock()?;
        (
            load(&db, ctx, "instance", instance_id)?,
            attributes(&db, ctx, instance_id)?,
        )
    };
    let attach = attrs["operation"] == "attach";
    if instance["instanceState"]["name"] == "running" {
        let port = instance_attrs["qmpPort"]
            .as_u64()
            .ok_or_else(|| Error::internal("Missing VM control port"))? as u16;
        if attach {
            if !block_present(port, id).await? {
                qmp(
                    port,
                    json!({"execute":"blockdev-add","arguments":block_device(app,id,attrs)}),
                )
                .await?;
            }
            if !device_present(port, id).await? {
                qmp(
                    port,
                    json!({"execute":"device_add","arguments":guest_device(id)}),
                )
                .await?;
            }
        } else {
            if device_present(port, id).await? {
                qmp(port, json!({"execute":"device_del","arguments":{"id":id}})).await?;
                // SCSI removal normally completes immediately. Keep the saved intent
                // while an outstanding guest request is still releasing the device.
                for _ in 0..20 {
                    if !device_present(port, id).await? {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                if device_present(port, id).await? {
                    return Ok(());
                }
            }
            if block_present(port, id).await? {
                let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
                loop {
                    match qmp(
                        port,
                        json!({"execute":"blockdev-del","arguments":{"node-name":id}}),
                    )
                    .await
                    {
                        Ok(_) => break,
                        Err(error) if error.message.contains("is in use") => {
                            if tokio::time::Instant::now() >= deadline {
                                return Ok(());
                            }
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                        Err(error) => return Err(error),
                    }
                }
            }
        }
    }
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    let mut volume = load(&tx, ctx, "volume", id)?;
    let mut attrs = volume_attributes(&tx, ctx, id)?;
    let mut instance = load(&tx, ctx, "instance", instance_id)?;
    if attach {
        volume["attachmentSet"][0]["status"] = json!("attached");
        for mapping in instance["blockDeviceMapping"]
            .as_array_mut()
            .into_iter()
            .flatten()
        {
            if mapping["ebs"]["volumeId"] == id {
                mapping["ebs"]["status"] = json!("attached");
            }
        }
    } else {
        volume["attachmentSet"] = json!([]);
        volume["status"] = json!("available");
        instance["blockDeviceMapping"]
            .as_array_mut()
            .ok_or_else(|| Error::internal("Missing instance block devices"))?
            .retain(|mapping| mapping["ebs"]["volumeId"] != id);
    }
    attrs.as_object_mut().unwrap().remove("operation");
    save(&tx, ctx, "instance", instance_id, &instance)?;
    save(&tx, ctx, "volume", id, &volume)?;
    store_attributes(&tx, ctx, id, &attrs)?;
    tx.commit()?;
    Ok(())
}

pub(super) fn terminate(
    app: &App,
    db: &Connection,
    ctx: &Context,
    mapping: &Value,
) -> Result<(), Error> {
    let id = required(&mapping["ebs"], "volumeId")?;
    let mut volume = load(db, ctx, "volume", id)?;
    let mut attrs = volume_attributes(db, ctx, id)?;
    if mapping["ebs"]["deleteOnTermination"] == true {
        let path = directory(app, id, &attrs);
        if let Some(instance) = attrs["diskInstanceId"].as_str() {
            app.instances.archive_console(instance)?;
        }
        if path.exists() {
            fs::remove_dir_all(path).map_err(runtime_error)?;
        }
        remove(db, ctx, "volume", id)?;
    } else {
        volume["status"] = json!(if attrs["operation"] == "create" {
            "creating"
        } else {
            "available"
        });
        volume["attachmentSet"] = json!([]);
        if matches!(text(&attrs, "operation"), "attach" | "detach") {
            attrs.as_object_mut().unwrap().remove("operation");
        }
        save(db, ctx, "volume", id, &volume)?;
        store_attributes(db, ctx, id, &attrs)?;
    }
    Ok(())
}

pub(super) fn is_root(device: &str) -> bool {
    matches!(
        device,
        "/dev/vda" | "/dev/vda1" | "/dev/sda" | "/dev/sda1" | "/dev/xvda" | "/dev/xvda1"
    )
}

pub(super) fn launch_mappings(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    instance: &str,
    zone: &str,
) -> Result<Vec<Value>, Error> {
    let mut requested = indexed(input, "BlockDeviceMapping");
    if !requested
        .iter()
        .any(|mapping| is_root(text(mapping, "DeviceName")))
    {
        requested.insert(0, json!({"DeviceName":"/dev/vda"}));
    }
    requested.sort_by_key(|mapping| !is_root(text(mapping, "DeviceName")));
    let mut seen = std::collections::BTreeSet::new();
    let mut mappings = Vec::new();
    for mapping in requested {
        let device = required(&mapping, "DeviceName")?;
        let root = is_root(device);
        let slot = if root { "a" } else { device_slot(device)? };
        if !seen.insert(slot.to_owned()) {
            return Err(invalid("Duplicate block device name or alias"));
        }
        if mapping.get("NoDevice").is_some() || mapping.get("VirtualName").is_some() {
            return Err(Error::unsupported(
                "Suppressed or ephemeral launch block devices",
            ));
        }
        let mut options = json!({});
        for (key, value) in mapping.as_object().into_iter().flatten() {
            if let Some(field) = key.strip_prefix("Ebs.") {
                options[field] = value.clone();
            }
        }
        let delete = options["DeleteOnTermination"]
            .as_str()
            .map(boolean)
            .transpose()?
            .unwrap_or(true);
        if root {
            if options.get("VolumeSize").is_none() && options.get("SnapshotId").is_none() {
                options["VolumeSize"] = json!("8");
            }
            if options.get("VolumeType").is_none() {
                options["VolumeType"] = json!("gp3");
            }
        }
        if let Some(size) = options.as_object_mut().unwrap().remove("VolumeSize") {
            options["Size"] = size;
        }
        let mut volume = creation_settings(db, ctx, &options)?;
        let id = new_id("vol");
        let now = chrono::Utc::now().to_rfc3339();
        volume.as_object_mut().unwrap().extend(json!({"volumeId":id,"availabilityZone":zone,"availabilityZoneId":zone_id(zone),"status":"creating","createTime":now,"snapshotId":options["SnapshotId"].as_str().unwrap_or(""),"attachmentSet":[{"volumeId":id,"instanceId":instance,"device":device,"status":"attached","attachTime":now,"deleteOnTermination":delete}],"tagSet":tags(input,"volume")?}).as_object().unwrap().clone());
        save(db, ctx, "volume", &id, &volume)?;
        store_attributes(
            db,
            ctx,
            &id,
            &if root {
                json!({"diskInstanceId":instance,"operation":"create"})
            } else {
                json!({"operation":"create"})
            },
        )?;
        mappings.push(json!({"deviceName":device,"ebs":{"volumeId":id,"status":"attached","attachTime":now,"deleteOnTermination":delete}}));
    }
    Ok(mappings)
}

pub(super) async fn prepare_launch_disks(
    app: &App,
    ctx: &Context,
    instance: &Value,
) -> Result<bool, Error> {
    let mut ready = true;
    for mapping in instance["blockDeviceMapping"]
        .as_array()
        .into_iter()
        .flatten()
    {
        let id = required(&mapping["ebs"], "volumeId")?;
        let creating = {
            let db = app.store.lock()?;
            volume_attributes(&db, ctx, id)?["operation"] == "create"
        };
        if creating {
            complete(app, ctx, id).await?;
        }
        let db = app.store.lock()?;
        let attrs = volume_attributes(&db, ctx, id)?;
        if let Some(error) = attrs["copyError"].as_str() {
            return Err(runtime_error(error));
        }
        ready &= attrs["operation"] != "create";
    }
    Ok(ready)
}

pub(super) async fn cancel_launch_disks(app: &App, instance: &Value) -> Result<(), Error> {
    for mapping in instance["blockDeviceMapping"]
        .as_array()
        .into_iter()
        .flatten()
    {
        snapshots::cancel_copy(app, required(&mapping["ebs"], "volumeId")?).await?;
    }
    Ok(())
}
