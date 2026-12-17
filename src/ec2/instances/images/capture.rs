use super::*;

pub(super) fn attributes(db: &Connection, ctx: &Context, id: &str) -> Result<Value, Error> {
    let raw: String = db.query_row("SELECT attributes FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='image' AND id=?3", params![ctx.account,ctx.region,id], |r| r.get(0))?;
    Ok(serde_json::from_str(&raw)?)
}
pub(super) fn save_attributes(
    db: &Connection,
    ctx: &Context,
    id: &str,
    attrs: &Value,
) -> Result<(), Error> {
    db.execute("UPDATE ec2_resources SET attributes=?4 WHERE account=?1 AND region=?2 AND kind='image' AND id=?3",params![ctx.account,ctx.region,id,attrs.to_string()])?;
    Ok(())
}
pub(in crate::ec2::instances) fn protect_instance(
    db: &Connection,
    ctx: &Context,
    id: &str,
) -> Result<(), Error> {
    let snapshots_busy: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='snapshot' AND json_extract(attributes,'$.operation')='create' AND json_extract(attributes,'$.sourceInstance')=?3)", params![ctx.account,ctx.region,id], |r| r.get(0))?;
    if snapshots_busy {
        return Err(Error::new(
            "DependencyViolation",
            "A multi-volume snapshot still needs this instance",
        ));
    }
    let busy: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='image' AND json_extract(attributes,'$.operation')='capture' AND json_extract(attributes,'$.instance')=?3)",params![ctx.account,ctx.region,id],|r|r.get(0))?;
    if busy {
        return Err(Error::new(
            "DependencyViolation",
            "An image capture still needs this instance",
        ));
    }
    Ok(())
}
// A capture reboot keeps the public instance state running. Recovery must not
// start that guest while its offline copies are still using the source disks.
pub(in crate::ec2::instances) fn defer_restore(
    db: &Connection,
    ctx: &Context,
    iid: &str,
) -> Result<bool, Error> {
    let row: Option<(String,String)> = db.query_row("SELECT id,attributes FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='image' AND json_extract(attributes,'$.operation')='capture' AND json_extract(attributes,'$.instance')=?3",params![ctx.account,ctx.region,iid],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let Some((id, raw)) = row else {
        return Ok(false);
    };
    let mut attrs: Value = serde_json::from_str(&raw)?;
    if attrs["restart"] != true {
        return Ok(false);
    }
    if matches!(text(&attrs, "stage"), "copy" | "restart") {
        return Ok(true);
    }
    // An interrupted shutdown is not evidence of a clean disk. Boot the guest
    // and request a new clean shutdown before making any snapshots eligible.
    attrs["stage"] = json!("stop");
    attrs.as_object_mut().unwrap().remove("shutdownAt");
    save_attributes(db, ctx, &id, &attrs)?;
    Ok(false)
}
fn slot(device: &str) -> Result<&str, Error> {
    if volumes::is_root(device) {
        Ok("a")
    } else {
        volumes::device_slot(device)
    }
}
pub(super) fn create(
    app: &App,
    db: &Connection,
    ctx: &Context,
    input: &Value,
) -> Result<Value, Error> {
    let name = validate_name(app, db, ctx, input)?;
    let description = input["Description"].as_str().unwrap_or("");
    validate_description(description)?;
    if input["SnapshotLocation"]
        .as_str()
        .is_some_and(|v| v != "regional")
    {
        return Err(Error::unsupported("Local AMI snapshots"));
    }
    for spec in indexed(input, "TagSpecification") {
        if !matches!(text(&spec, "ResourceType"), "image" | "snapshot") {
            return Err(invalid("CreateImage tags must target image or snapshot"));
        }
    }
    let image_tags = tags(input, "image")?;
    let snapshot_tags = tags(input, "snapshot")?;
    let iid = required(input, "InstanceId")?;
    protect_instance(db, ctx, iid)?;
    let instance = load(db, ctx, "instance", iid)?;
    if !matches!(
        text(&instance["instanceState"], "name"),
        "running" | "stopped"
    ) {
        return Err(Error::new(
            "IncorrectInstanceState",
            "The source instance must be running or stopped",
        ));
    }
    let no_reboot = input["NoReboot"]
        .as_str()
        .map(boolean)
        .transpose()?
        .unwrap_or(false);
    let restart = instance["instanceState"]["name"] == "running" && !no_reboot;
    let mut overrides = std::collections::BTreeMap::new();
    for mapping in indexed(input, "BlockDeviceMapping") {
        let key = slot(required(&mapping, "DeviceName")?)?.to_owned();
        if overrides.insert(key, mapping).is_some() {
            return Err(invalid("Duplicate image device or alias"));
        }
    }
    let image_id = new_id("ami");
    let mut devices = Vec::new();
    let mut snapshots = Vec::new();
    for mapping in instance["blockDeviceMapping"]
        .as_array()
        .into_iter()
        .flatten()
    {
        let device = required(mapping, "deviceName")?;
        let key = slot(device)?;
        let requested = overrides.remove(key).unwrap_or_else(|| json!({}));
        if requested.get("NoDevice").is_some() {
            if key == "a"
                || requested["NoDevice"] != ""
                || requested.as_object().unwrap().len() != 2
            {
                return Err(invalid(
                    "Only data devices may be suppressed, with an empty NoDevice value",
                ));
            }
            continue;
        }
        for field in requested.as_object().unwrap().keys() {
            if !matches!(field.as_str(), "DeviceName" | "Ebs.DeleteOnTermination") {
                return Err(invalid(
                    "Only DeleteOnTermination can change on an existing capture device",
                ));
            }
        }
        let vid = required(&mapping["ebs"], "volumeId")?;
        let volume = load(db, ctx, "volume", vid)?;
        snapshots::protect_volume(db, ctx, vid)?;
        if volume["status"] != "in-use"
            || volumes::volume_attributes(db, ctx, vid)?
                .get("operation")
                .is_some()
        {
            return Err(Error::new(
                "IncorrectState",
                "A source volume has a pending operation",
            ));
        }
        let sid = snapshots::insert(
            db,
            ctx,
            volume["size"].as_u64().expect("volume size"),
            vid,
            &format!("Created by CreateImage({iid}) for {image_id}"),
            snapshot_tags.clone(),
            json!({"sourceVolume":vid,"operation":if restart {"capture"} else {"create"}}),
        )?;
        let delete = requested["Ebs.DeleteOnTermination"]
            .as_str()
            .map(boolean)
            .transpose()?
            .unwrap_or(mapping["ebs"]["deleteOnTermination"] == true);
        let mut ebs = json!({"snapshotId":sid,"volumeSize":volume["size"],"volumeType":volume["volumeType"],"encrypted":volume["encrypted"],"deleteOnTermination":delete});
        if volume["volumeType"] == "gp3" {
            ebs["iops"] = volume["iops"].clone();
            ebs["throughput"] = volume["throughput"].clone();
        }
        devices.push(json!({"deviceName":device,"ebs":ebs}));
        snapshots.push(sid);
    }
    for requested in overrides.into_values() {
        if requested.get("NoDevice").is_some() {
            if requested["NoDevice"] != "" || requested.as_object().unwrap().len() != 2 {
                return Err(invalid("Invalid suppressed image device"));
            }
            continue;
        }
        devices.push(block_device(db, ctx, &requested)?);
    }
    let mut image = json!({"imageId":image_id,"name":name,"description":description,"imageState":"pending","imageOwnerId":ctx.account,"isPublic":false,"architecture":instance["architecture"],"virtualizationType":instance["virtualizationType"],"hypervisor":instance["hypervisor"],"rootDeviceType":"ebs","rootDeviceName":instance["rootDeviceName"],"enaSupport":instance["enaSupport"],"imageType":"machine","creationDate":chrono::Utc::now().to_rfc3339(),"sourceInstanceId":iid,"blockDeviceMapping":devices,"tagSet":image_tags});
    for field in ["bootMode", "sriovNetSupport"] {
        if let Some(value) = instance.get(field) {
            image[field] = value.clone();
        }
    }
    save(db, ctx, "image", &image_id, &image)?;
    save_attributes(
        db,
        ctx,
        &image_id,
        &json!({"operation":"capture","instance":iid,"snapshots":snapshots,"restart":restart,"stage":if restart {"stop"} else {"copy"}}),
    )?;
    Ok(json!({"imageId":image_id}))
}

fn finish(db: &Connection, ctx: &Context, id: &str, failure: Option<&str>) -> Result<(), Error> {
    let mut image = load(db, ctx, "image", id)?;
    let mut attrs = attributes(db, ctx, id)?;
    if image["imageState"] == "deregistered" && !attrs["clientToken"].is_string() {
        return remove(db, ctx, "image", id);
    }
    if image["imageState"] != "deregistered" {
        image["imageState"] = json!(if failure.is_some() {
            "failed"
        } else {
            "available"
        });
        if let Some(message) = failure {
            image["stateReason"] = json!({"code":"Client.ImageCreationFailed","message":message});
        }
    }
    save(db, ctx, "image", id, &image)?;
    attrs
        .as_object_mut()
        .unwrap()
        .retain(|key, _| matches!(key.as_str(), "clientToken" | "request"));
    save_attributes(db, ctx, id, &attrs)
}

async fn complete(app: &App, ctx: &Context, id: &str) -> Result<(), Error> {
    let mut attrs = {
        let db = app.store.lock()?;
        attributes(&db, ctx, id)?
    };
    if matches!(text(&attrs, "stage"), "stop" | "stopping") {
        let iid = required(&attrs, "instance")?.to_owned();
        let (alive, failed) = {
            let mut children = app
                .instances
                .children
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match children.get_mut(&iid) {
                Some(vm) => match vm.child.try_wait().map_err(runtime_error)? {
                    None => (true, false),
                    Some(status) => (false, !status.success()),
                },
                None => (false, false),
            }
        };
        let mut source = {
            let db = app.store.lock()?;
            load(&db, ctx, "instance", &iid)?
        };
        if text(&attrs, "stage") == "stop" && alive {
            attrs["stage"] = json!("stopping");
            attrs["shutdownAt"] = json!(chrono::Utc::now().timestamp());
            let db = app.store.lock()?;
            save_attributes(&db, ctx, id, &attrs)?;
        }
        let expired = attrs["shutdownAt"]
            .as_i64()
            .is_some_and(|time| chrono::Utc::now().timestamp() - time >= 120);
        let restore_failed =
            !alive && attrs["stage"] == "stop" && source["instanceState"]["name"] == "stopped";
        if failed || restore_failed || (alive && expired) {
            let message = if restore_failed {
                "Could not restore source instance for a clean image capture"
            } else if failed {
                "Source QEMU exited unsuccessfully during image capture"
            } else {
                "Source instance did not shut down cleanly within 120 seconds"
            };
            let mut db = app.store.lock()?;
            let tx = db.transaction()?;
            for sid in attrs["snapshots"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
            {
                let mut snapshot = load(&tx, ctx, "snapshot", sid)?;
                snapshot["status"] = json!("error");
                snapshot["statusMessage"] = json!(message);
                save(&tx, ctx, "snapshot", sid, &snapshot)?;
                let mut snapshot_attrs = snapshots::snapshot_attributes(&tx, ctx, sid)?;
                snapshot_attrs.as_object_mut().unwrap().remove("operation");
                snapshots::save_snapshot_attributes(&tx, ctx, sid, &snapshot_attrs)?;
            }
            source["instanceState"] = if alive {
                state(16, "running")
            } else {
                state(80, "stopped")
            };
            save(&tx, ctx, "instance", &iid, &source)?;
            finish(&tx, ctx, id, Some(message))?;
            tx.commit()?;
            return Ok(());
        }
        if alive {
            let port = {
                let db = app.store.lock()?;
                super::super::attributes(&db, ctx, &iid)?["qmpPort"]
                    .as_u64()
                    .ok_or_else(|| Error::internal("Missing QMP port"))? as u16
            };
            qmp(port, json!({"execute":"system_powerdown"})).await?;
            return Ok(());
        }
        // Every deferred snapshot becomes eligible together, after the source has exited.
        let mut db = app.store.lock()?;
        let tx = db.transaction()?;
        for sid in attrs["snapshots"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
        {
            let mut snapshot_attrs = snapshots::snapshot_attributes(&tx, ctx, sid)?;
            snapshot_attrs["operation"] = json!("create");
            snapshots::save_snapshot_attributes(&tx, ctx, sid, &snapshot_attrs)?;
        }
        attrs["stage"] = json!("copy");
        save_attributes(&tx, ctx, id, &attrs)?;
        tx.commit()?;
        app.instances
            .children
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&iid);
        return Ok(());
    }
    if attrs["stage"] == "copy" {
        let mut db = app.store.lock()?;
        let tx = db.transaction()?;
        let mut failure = None;
        for sid in attrs["snapshots"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
        {
            let snapshot = load(&tx, ctx, "snapshot", sid)?;
            if snapshot["status"] == "pending" {
                return Ok(());
            }
            if snapshot["status"] != "completed" {
                failure = Some(
                    snapshot["statusMessage"]
                        .as_str()
                        .unwrap_or("A captured snapshot failed")
                        .to_owned(),
                );
            }
        }
        if attrs["restart"] != true {
            finish(&tx, ctx, id, failure.as_deref())?;
        } else {
            attrs["stage"] = json!("restart");
            attrs["failure"] = json!(failure);
            save_attributes(&tx, ctx, id, &attrs)?;
        }
        tx.commit()?;
        return Ok(());
    }
    if attrs["stage"] == "restart" {
        let iid = required(&attrs, "instance")?.to_owned();
        let (source, source_attrs) = {
            let db = app.store.lock()?;
            (
                load(&db, ctx, "instance", &iid)?,
                super::super::attributes(&db, ctx, &iid)?,
            )
        };
        let running = app
            .instances
            .children
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get_mut(&iid)
            .is_some_and(|vm| matches!(vm.child.try_wait(), Ok(None)));
        let started = if running {
            Ok(())
        } else {
            app.instances.start(app, ctx, &source, &source_attrs).await
        };
        let mut failure = attrs["failure"].as_str().map(str::to_owned);
        let mut db = app.store.lock()?;
        let tx = db.transaction()?;
        // Control-plane tags may have changed while the native process started.
        let mut source = load(&tx, ctx, "instance", &iid)?;
        match started {
            Ok(()) => {
                source["instanceState"] = state(16, "running");
                source.as_object_mut().unwrap().remove("stateReason");
            }
            Err(error) => {
                failure = Some(format!(
                    "Could not restart source instance: {}",
                    error.message
                ));
                source["instanceState"] = state(80, "stopped");
                source["stateReason"] =
                    json!({"code":"Client.InternalError","message":error.message});
            }
        }
        save(&tx, ctx, "instance", &iid, &source)?;
        finish(&tx, ctx, id, failure.as_deref())?;
        tx.commit()?;
    }
    Ok(())
}
pub(in crate::ec2::instances) async fn reconcile(app: &App) -> Result<(), Error> {
    let rows = {
        let db = app.store.lock()?;
        let mut stmt=db.prepare("SELECT account,region,id FROM ec2_resources WHERE kind='image' AND json_extract(attributes,'$.operation') IN ('capture','copy')")?;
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
            tracing::error!(%id,%error,"Image creation will retry");
        }
    }
    Ok(())
}
