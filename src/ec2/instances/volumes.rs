use super::*;

pub(super) fn handles(action: &str) -> bool {
    matches!(
        action,
        "CreateVolume" | "DeleteVolume" | "ModifyVolume" | "DescribeVolumesModifications"
    )
}

fn volume_attributes(db: &Connection, ctx: &Context, id: &str) -> Result<Value, Error> {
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
fn disk(app: &App, id: &str, attrs: &Value) -> PathBuf {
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
    for key in [
        "SnapshotId",
        "KmsKeyId",
        "OutpostArn",
        "VolumeInitializationRate",
    ] {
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
    let _operation = app.instances.operations.lock().await;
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
        let mut attrs = volume_attributes(&tx, ctx, &id)?;
        if action == "DeleteVolume" {
            if !matches!(text(&volume, "status"), "available" | "error" | "deleting") {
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
    let target = settings(input, None)?;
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
    let id = new_id("vol");
    let mut volume = target;
    volume.as_object_mut().unwrap().extend(json!({"volumeId":id,"availabilityZone":zone,"availabilityZoneId":zone_id(&zone),"status":"creating","createTime":chrono::Utc::now().to_rfc3339(),"snapshotId":"","attachmentSet":[],"tagSet":tags}).as_object().unwrap().clone());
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
    let path = disk(app, id, &attrs);
    match operation {
        "create" => {
            let directory = directory(app, id, &attrs);
            fs::create_dir_all(&directory).map_err(runtime_error)?;
            if !path.exists() {
                let staged = directory.join("creating.qcow2");
                if staged.exists() {
                    fs::remove_file(&staged).map_err(runtime_error)?;
                }
                let output = Command::new(&app.instances.qemu_img)
                    .kill_on_drop(true)
                    .args(["create", "-f", "qcow2"])
                    .arg(&staged)
                    .arg(format!(
                        "{}G",
                        volume["size"]
                            .as_u64()
                            .ok_or_else(|| Error::internal("Missing volume size"))?
                    ))
                    .output()
                    .await
                    .map_err(runtime_error)?;
                if !output.status.success() {
                    return Err(runtime_error(String::from_utf8_lossy(&output.stderr)));
                }
                fs::File::open(&staged)
                    .and_then(|f| f.sync_all())
                    .map_err(runtime_error)?;
                fs::rename(staged, &path).map_err(runtime_error)?;
                fs::File::open(&directory)
                    .and_then(|f| f.sync_all())
                    .map_err(runtime_error)?;
            }
        }
        "delete" => {
            let directory = directory(app, id, &attrs);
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
                        Some(attributes(&db, ctx, text(&instance, "instanceId"))?)
                    } else {
                        None
                    }
                } else {
                    None
                };
                if let Some(instance) = live {
                    qmp(instance["qmpPort"].as_u64().ok_or_else(||Error::internal("Missing VM control port"))? as u16,json!({"execute":"block_resize","arguments":{"node-name":if attrs["diskInstanceId"].is_string(){"root"}else{id},"size":size*1024*1024*1024}})).await?;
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
            current["status"] = json!("available");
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
    Ok(())
}

pub(super) async fn reconcile(app: &App) -> Result<(), Error> {
    let rows = {
        let db = app.store.lock()?;
        let mut stmt=db.prepare("SELECT account,region,id FROM ec2_resources WHERE kind='volume' AND json_extract(attributes,'$.operation') IS NOT NULL")?;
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
