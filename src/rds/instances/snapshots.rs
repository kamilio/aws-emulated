//! Native PostgreSQL physical backups. Published directories are never rewritten.
use super::*;
use crate::rds::snapshots::identifier as snapshot_identifier;

pub(super) async fn dispatch(
    store: &Store,
    runtime: &Databases,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "CopyDBSnapshot" {
        return copy(store, ctx, input);
    }
    for key in input
        .as_object()
        .ok_or_else(|| invalid("Expected Query fields"))?
        .keys()
    {
        if !matches!(key.as_str(), "Action" | "Version" | "DBSnapshotIdentifier")
            && !(action == "CreateDBSnapshot"
                && (key == "DBInstanceIdentifier" || key.starts_with("Tags.Tag.")))
        {
            return Err(Error::unsupported(&format!("{action} {key}")));
        }
    }
    if action == "DeleteDBSnapshot" {
        let name = snapshot_identifier(ctx, required(input, "DBSnapshotIdentifier")?)?;
        let mut doc = load(&*store.lock()?, ctx, "snapshot", &name)?;
        if !matches!(
            text(&doc, "Status"),
            Some("available" | "failed" | "deleting")
        ) {
            return Err(Error::new(
                "InvalidDBSnapshotState",
                "Snapshot is still being created",
            ));
        }
        if list(&*store.lock()?, ctx, "db")?.iter().any(|db| {
            db["Local"]["RestoreSnapshotId"] == doc["Local"]["Id"]
                || db["Local"]["FinalSnapshot"]["Id"] == doc["Local"]["Id"]
        }) {
            return Err(Error::new(
                "InvalidDBSnapshotState",
                "Snapshot is required by an unfinished restore or final backup",
            ));
        }
        doc["Status"] = json!("deleting");
        {
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            // Deleting a source terminates pending copies, including other regions.
            // The runtime lock serializes deletion with native copy publication.
            tx.execute(
                "UPDATE rds_resources SET document=json_set(document,'$.Status','failed') WHERE account=?1 AND kind='snapshot' AND json_extract(document,'$.Status')='copying' AND json_extract(document,'$.Local.CopySnapshotId')=?2",
                params![ctx.account, required(&doc["Local"], "Id")?],
            )?;
            save(&tx, ctx, "snapshot", &name, &doc)?;
            tx.commit()?;
        }
        remove(store, runtime, ctx, &doc)?;
        return Ok(json!({"DBSnapshot":public(doc)}));
    }
    let name = name(input, "DBSnapshotIdentifier")?;
    let source = instance_name(ctx, required(input, "DBInstanceIdentifier")?)?;
    let mut doc = {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        absent(&tx, ctx, "snapshot", &name)?;
        let source = load(&tx, ctx, "db", &source)?;
        if source.get("DBClusterIdentifier").is_some() {
            return Err(Error::new("InvalidParameterCombination", "Use a cluster snapshot for an Aurora member"));
        }
        if source["DBInstanceStatus"] != "available" {
            return Err(Error::new(
                "InvalidDBInstanceState",
                "Instance must be available",
            ));
        }
        let mut tags = json!(tags(input)?);
        if tags.as_object().is_some_and(|v| v.is_empty()) && source["CopyTagsToSnapshot"] == true {
            tags = source["Tags"].clone();
        }
        let doc = snapshot(ctx, &source, &name, tags);
        save(&tx, ctx, "snapshot", &name, &doc)?;
        tx.commit()?;
        doc
    };
    finish(store, runtime, ctx, &mut doc).await?;
    Ok(json!({"DBSnapshot":public(doc)}))
}

fn snapshot(ctx: &Context, source: &Value, name: &str, tags: Value) -> Value {
    let now = chrono::Utc::now().to_rfc3339();
    let mut doc = json!({
        "DBSnapshotIdentifier":name,"DBSnapshotArn":arn(ctx,"snapshot",&name),
        "Status":"creating","SnapshotType":"manual","PercentProgress":0,
        "Encrypted":false,"SnapshotCreateTime":now,"OriginalSnapshotCreateTime":now,
        "Port":source["Endpoint"]["Port"],"Tags":tags,
        "Local":{"Id":uuid::Uuid::new_v4().to_string(),"SourceId":source["Local"]["Id"],"DBName":source["DBName"],"DBInstanceClass":source["DBInstanceClass"]}
    });
    for key in [
        "DBInstanceIdentifier",
        "DbiResourceId",
        "Engine",
        "EngineVersion",
        "MasterUsername",
        "AllocatedStorage",
        "AvailabilityZone",
        "InstanceCreateTime",
        "LicenseModel",
        "StorageType",
    ] {
        if let Some(value) = source.get(key) {
            doc[key] = value.clone();
        }
    }
    if let Some(vpc) = source["DBSubnetGroup"].get("VpcId") {
        doc["VpcId"] = vpc.clone();
    }
    doc
}

pub(super) fn prepare_final(
    db: &Connection,
    ctx: &Context,
    source: &mut Value,
    name: &str,
) -> Result<(), Error> {
    absent(db, ctx, "snapshot", name)?;
    if !matches!(
        text(source, "DBInstanceStatus"),
        Some("available" | "stopped")
    ) {
        return Err(Error::new(
            "InvalidDBInstanceState",
            "Final snapshots require an available or stopped instance",
        ));
    }
    let tags = if source["CopyTagsToSnapshot"] == true {
        source["Tags"].clone()
    } else {
        json!({})
    };
    let doc = snapshot(ctx, source, name, tags);
    source["Local"]["FinalSnapshot"] =
        json!({"Id":doc["Local"]["Id"], "Name":name, "PreviousStatus":source["DBInstanceStatus"]});
    source["DBInstanceStatus"] = json!("deleting");
    save(db, ctx, "snapshot", name, &doc)?;
    save(
        db,
        ctx,
        "db",
        required(source, "DBInstanceIdentifier")?,
        source,
    )?;
    Ok(())
}

pub(super) async fn finish_final(
    store: &Store,
    runtime: &Databases,
    ctx: &Context,
    live: &mut HashMap<String, Child>,
    source: &mut Value,
) -> Result<(), Error> {
    let Some(pending) = source["Local"].get("FinalSnapshot").cloned() else {
        return Ok(());
    };
    let mut doc = load(
        &*store.lock()?,
        ctx,
        "snapshot",
        required(&pending, "Name")?,
    )?;
    if doc["Local"]["Id"] != pending["Id"] || doc["Local"]["SourceId"] != source["Local"]["Id"] {
        return Err(Error::new(
            "InvalidDBSnapshotState",
            "Original final snapshot is missing or replaced",
        ));
    }
    if pending["Ready"] == true {
        // Deletion may already have removed some source files. Never restart or
        // recapture this database after the verified-backup checkpoint.
        output(
            runtime
                .command("pg_verifybackup")
                .arg(runtime.directory(&doc)?.join("backup")),
        )
        .await?;
        return Ok(());
    }
    let result = async {
        if !runtime.directory(&doc)?.join("backup").exists() {
            runtime.start(live, source).await?;
        }
        capture(store, runtime, ctx, &doc).await
    }
    .await;
    if result.is_err()
        && pending["PreviousStatus"] == "stopped"
        && let Some(mut child) = live.remove(required(&source["Local"], "Id")?)
    {
        stop_child(&mut child).await;
    }
    if result.is_ok() {
        doc["Status"] = json!("available");
        doc["PercentProgress"] = json!(100);
        source["Local"]["FinalSnapshot"]["Ready"] = json!(true);
    } else {
        // A backup failure must not turn an accepted delete into data loss.
        doc["Status"] = json!("failed");
        source["DBInstanceStatus"] = pending["PreviousStatus"].clone();
        source["Local"]
            .as_object_mut()
            .expect("local instance")
            .remove("FinalSnapshot");
    }
    {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        save(
            &tx,
            ctx,
            "snapshot",
            required(&doc, "DBSnapshotIdentifier")?,
            &doc,
        )?;
        save(
            &tx,
            ctx,
            "db",
            required(source, "DBInstanceIdentifier")?,
            source,
        )?;
        tx.commit()?;
    }
    result
}

fn copy(store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
    for key in input
        .as_object()
        .ok_or_else(|| invalid("Expected Query fields"))?
        .keys()
    {
        if !matches!(
            key.as_str(),
            "Action"
                | "Version"
                | "SourceDBSnapshotIdentifier"
                | "TargetDBSnapshotIdentifier"
                | "CopyTags"
                | "PreSignedUrl"
                | "SourceRegion"
        ) && !key.starts_with("Tags.Tag.")
            && !(key == "SnapshotTarget" && input[key] == "region")
            && !(key == "CopyOptionGroup" && input[key] == "false")
        {
            return Err(Error::unsupported(&format!("CopyDBSnapshot {key}")));
        }
    }
    let name = name(input, "TargetDBSnapshotIdentifier")?;
    let requested = required(input, "SourceDBSnapshotIdentifier")?;
    let mut source_ctx = ctx.clone();
    if requested.starts_with("arn:") {
        let parts: Vec<_> = requested.splitn(7, ':').collect();
        if parts.len() != 7
            || parts[1] != ctx.partition()
            || parts[2] != "rds"
            || parts[3].is_empty()
            || parts[4] != ctx.account
            || parts[5] != "snapshot"
        {
            return Err(invalid(
                "Source snapshot ARN must belong to this account and partition",
            ));
        }
        source_ctx.region = parts[3].into();
        if source_ctx.partition() != ctx.partition() {
            return Err(invalid("Source snapshot must belong to this partition"));
        }
    }
    if text(input, "SourceRegion").is_some_and(|v| v != source_ctx.region) {
        return Err(invalid(
            "SourceRegion must match the source snapshot region",
        ));
    }
    // AWS ignores this signing helper outside GovCloud. Never dereference it.
    if input.get("PreSignedUrl").is_some() && ctx.partition() == "aws-us-gov" {
        return Err(Error::unsupported("GovCloud presigned snapshot copies"));
    }
    let source_name = snapshot_identifier(&source_ctx, requested)?;
    let inherit = match text(input, "CopyTags") {
        None | Some("false") => false,
        Some("true") => true,
        _ => return Err(invalid("Invalid CopyTags")),
    };
    let explicit = tags(input)?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    absent(&tx, ctx, "snapshot", &name)?;
    let mut doc = load(&tx, &source_ctx, "snapshot", &source_name)?;
    if doc["Status"] != "available" {
        return Err(Error::new(
            "InvalidDBSnapshotState",
            "Source snapshot must be available",
        ));
    }
    if doc["Encrypted"] == true {
        return Err(Error::unsupported("Encrypted snapshot copies"));
    }
    let mut tags = if inherit {
        doc["Tags"].as_object().cloned().unwrap_or_default()
    } else {
        serde_json::Map::new()
    };
    tags.extend(explicit.into_iter().map(|(k, v)| (k, json!(v))));
    if tags.len() > 50 {
        return Err(invalid("A resource can have at most 50 tags"));
    }
    doc["Local"]["CopySnapshotId"] = doc["Local"]["Id"].clone();
    doc["Local"]["CopySourceName"] = json!(source_name);
    doc["Local"]["Id"] = json!(uuid::Uuid::new_v4().to_string());
    doc["DBSnapshotIdentifier"] = json!(name);
    doc["DBSnapshotArn"] = json!(arn(ctx, "snapshot", &name));
    doc["SourceDBSnapshotIdentifier"] = json!(if requested.starts_with("arn:") {
        requested.to_owned()
    } else {
        source_name
    });
    doc["SourceRegion"] = json!(source_ctx.region);
    doc["SnapshotCreateTime"] = json!(chrono::Utc::now().to_rfc3339());
    doc["SnapshotType"] = json!("manual");
    doc["Status"] = json!("copying");
    doc["PercentProgress"] = json!(0);
    doc["Tags"] = json!(tags);
    save(&tx, ctx, "snapshot", &name, &doc)?;
    tx.commit()?;
    Ok(json!({"DBSnapshot":public(doc)}))
}

pub(super) async fn copy_pending(store: &Store, runtime: &Databases) -> Result<(), Error> {
    let rows = {
        let db = store.lock()?;
        let mut statement = db.prepare("SELECT account,region,name FROM rds_resources WHERE kind='snapshot' AND json_extract(document,'$.Status')='copying'")?;
        statement
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    if rows.is_empty() {
        return Ok(());
    }
    let _live = runtime.children.lock().await;
    for (account, region, name) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let mut doc = match load(&*store.lock()?, &ctx, "snapshot", &name) {
            Ok(doc) => doc,
            Err(error) if error.status == StatusCode::NOT_FOUND => continue,
            Err(error) => return Err(error),
        };
        if doc["Status"] == "copying"
            && let Err(error) = finish(store, runtime, &ctx, &mut doc).await
        {
            tracing::warn!(%error, "PostgreSQL snapshot copy failed");
        }
    }
    Ok(())
}

async fn capture_copy(
    store: &Store,
    runtime: &Databases,
    ctx: &Context,
    doc: &Value,
) -> Result<(), Error> {
    let directory = runtime.directory(doc)?;
    let archive = directory.join("backup");
    if archive.exists() {
        output(runtime.command("pg_verifybackup").arg(&archive)).await?;
        return Ok(());
    }
    let mut source_ctx = ctx.clone();
    source_ctx.region = required(doc, "SourceRegion")?.into();
    let source = load(
        &*store.lock()?,
        &source_ctx,
        "snapshot",
        required(&doc["Local"], "CopySourceName")?,
    )?;
    if source["Status"] != "available" || source["Local"]["Id"] != doc["Local"]["CopySnapshotId"] {
        return Err(Error::new(
            "InvalidDBSnapshotState",
            "Original copy source is not available",
        ));
    }
    let source = runtime.directory(&source)?.join("backup");
    output(runtime.command("pg_verifybackup").arg(&source)).await?;
    private_directory(&directory).map_err(runtime_error)?;
    let staging = directory.join("backup.partial");
    let copy = staging.clone();
    tokio::task::spawn_blocking(move || {
        if copy.exists() {
            fs::remove_dir_all(&copy).map_err(runtime_error)?;
        }
        copy_backup(&source, &copy)
    })
    .await
    .map_err(runtime_error)??;
    output(runtime.command("pg_verifybackup").arg(&staging)).await?;
    fs::rename(&staging, &archive).map_err(runtime_error)?;
    fs::File::open(&directory)
        .and_then(|f| f.sync_all())
        .map_err(runtime_error)?;
    Ok(())
}

async fn finish(
    store: &Store,
    runtime: &Databases,
    ctx: &Context,
    doc: &mut Value,
) -> Result<(), Error> {
    let result = if doc["Local"].get("CopySnapshotId").is_some() {
        capture_copy(store, runtime, ctx, doc).await
    } else {
        capture(store, runtime, ctx, doc).await
    };
    doc["Status"] = json!(if result.is_ok() {
        "available"
    } else {
        "failed"
    });
    if result.is_ok() {
        doc["PercentProgress"] = json!(100);
    }
    save(
        &*store.lock()?,
        ctx,
        "snapshot",
        required(doc, "DBSnapshotIdentifier")?,
        doc,
    )?;
    result
}

async fn capture(
    store: &Store,
    runtime: &Databases,
    ctx: &Context,
    doc: &Value,
) -> Result<(), Error> {
    let directory = runtime.directory(doc)?;
    let archive = directory.join("backup");
    if archive.exists() {
        // A crash may have happened between publication and the available checkpoint.
        // Never recapture newer data into a previously published snapshot.
        output(runtime.command("pg_verifybackup").arg(&archive)).await?;
        return Ok(());
    }
    let source = load(
        &*store.lock()?,
        ctx,
        "db",
        required(doc, "DBInstanceIdentifier")?,
    )?;
    if source["Local"]["Id"] != doc["Local"]["SourceId"]
        || (source["DBInstanceStatus"] != "available"
            && !(source["DBInstanceStatus"] == "deleting"
                && source["Local"]["FinalSnapshot"]["Id"] == doc["Local"]["Id"]))
    {
        return Err(Error::new(
            "InvalidDBInstanceState",
            "Original snapshot source is not available",
        ));
    }
    private_directory(&directory).map_err(runtime_error)?;
    let staging = directory.join("backup.partial");
    if staging.exists() {
        fs::remove_dir_all(&staging).map_err(runtime_error)?;
    }
    output(
        runtime
            .command("pg_basebackup")
            .args([
                "--host=/proc/self/cwd",
                "--username=rdsadmin",
                "--no-password",
                "--format=plain",
                "--wal-method=stream",
                "--checkpoint=fast",
                "--manifest-checksums=SHA256",
            ])
            .arg("--port")
            .arg(source["Endpoint"]["Port"].to_string())
            .arg("--pgdata")
            .arg(&staging)
            .env("PGCONNECT_TIMEOUT", "2")
            .current_dir(runtime.directory(&source)?.join("pgdata")),
    )
    .await?;
    output(runtime.command("pg_verifybackup").arg(&staging)).await?;
    fs::rename(&staging, &archive).map_err(runtime_error)?;
    fs::File::open(&directory)
        .and_then(|f| f.sync_all())
        .map_err(runtime_error)?;
    Ok(())
}

fn remove(store: &Store, runtime: &Databases, ctx: &Context, doc: &Value) -> Result<(), Error> {
    let directory = runtime.directory(doc)?;
    if directory.exists() {
        fs::remove_dir_all(directory).map_err(runtime_error)?;
    }
    store.lock()?.execute(
        "DELETE FROM rds_resources WHERE account=?1 AND region=?2 AND kind='snapshot' AND name=?3",
        params![
            ctx.account,
            ctx.region,
            required(doc, "DBSnapshotIdentifier")?
        ],
    )?;
    Ok(())
}

pub(super) fn guard_source(db: &Connection, ctx: &Context, source: &Value) -> Result<(), Error> {
    if list(db, ctx, "snapshot")?
        .iter()
        .any(|v| v["Status"] == "creating" && v["Local"]["SourceId"] == source["Local"]["Id"])
    {
        return Err(Error::new(
            "InvalidDBInstanceState",
            "A snapshot is still capturing this instance",
        ));
    }
    Ok(())
}

pub(super) async fn recover(store: &Store, runtime: &Databases) -> Result<(), Error> {
    let rows = {
        let db = store.lock()?;
        let mut statement =
            db.prepare("SELECT account,region,document FROM rds_resources WHERE kind='snapshot'")?;
        statement
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    for (account, region, doc) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let mut doc: Value = serde_json::from_str(&doc)?;
        if doc["Status"] == "deleting" {
            remove(store, runtime, &ctx, &doc)?;
        } else if matches!(text(&doc, "Status"), Some("creating" | "copying"))
            && !list(&*store.lock()?, &ctx, "db")?
                .iter()
                .any(|db| db["Local"]["FinalSnapshot"]["Id"] == doc["Local"]["Id"])
            && let Err(error) = finish(store, runtime, &ctx, &mut doc).await
        {
            tracing::warn!(%error, "Interrupted PostgreSQL snapshot could not be recovered");
        }
    }
    Ok(())
}

pub(super) fn restore_source(
    db: &Connection,
    ctx: &Context,
    input: &Value,
) -> Result<Value, Error> {
    if input.get("DBClusterSnapshotIdentifier").is_some() {
        if input.get("DBSnapshotIdentifier").is_some() {
            return Err(Error::new(
                "InvalidParameterCombination",
                "Choose a DB snapshot or a cluster snapshot",
            ));
        }
        return Err(Error::unsupported("RDS cluster snapshot restore"));
    }
    let name = text(input, "DBSnapshotIdentifier")
        .filter(|v| !v.is_empty())
        .ok_or_else(|| {
            Error::new(
                "InvalidParameterCombination",
                "DBSnapshotIdentifier is required",
            )
        })?;
    let snapshot = load(db, ctx, "snapshot", &snapshot_identifier(ctx, name)?)?;
    if snapshot["Status"] != "available" {
        return Err(Error::new(
            "InvalidDBSnapshotState",
            "Snapshot must be available",
        ));
    }
    if snapshot["Engine"] != "postgres"
        || !text(&snapshot, "EngineVersion").is_some_and(|v| v.starts_with("16."))
    {
        return Err(Error::unsupported(
            "Only native PostgreSQL 16 snapshots can be restored",
        ));
    }
    Ok(snapshot)
}

pub(super) async fn seed(runtime: &Databases, document: &Value) -> Result<(), Error> {
    let Some(id) = document["Local"]["RestoreSnapshotId"].as_str() else {
        return Ok(());
    };
    let directory = runtime.directory(document)?;
    let data = directory.join("pgdata");
    if data.exists() {
        // Publication is the durable boundary, even if startup's SQLite checkpoint
        // was interrupted. Replaying the seed could destroy later SQL writes.
        if !data.join("PG_VERSION").is_file() {
            return Err(runtime_error(
                "Published restored PostgreSQL data is incomplete",
            ));
        }
        return Ok(());
    }
    if document["Local"]["Initialized"] == true {
        return Err(runtime_error(
            "Initialized PostgreSQL data is missing; refusing to replay the snapshot",
        ));
    }
    let archive = runtime
        .directory(&json!({"Local":{"Id":id}}))?
        .join("backup");
    output(runtime.command("pg_verifybackup").arg(&archive)).await?;
    private_directory(&directory).map_err(runtime_error)?;
    let staging = directory.join("restore.partial");
    let copy = staging.clone();
    tokio::task::spawn_blocking(move || {
        if copy.exists() {
            fs::remove_dir_all(&copy).map_err(runtime_error)?;
        }
        copy_backup(&archive, &copy)
    })
    .await
    .map_err(runtime_error)??;
    output(runtime.command("pg_verifybackup").arg(&staging)).await?;
    fs::remove_file(staging.join("backup_manifest")).map_err(runtime_error)?;
    fs::File::open(&staging)
        .and_then(|f| f.sync_all())
        .map_err(runtime_error)?;
    fs::rename(&staging, &data).map_err(runtime_error)?;
    fs::File::open(&directory)
        .and_then(|f| f.sync_all())
        .map_err(runtime_error)?;
    Ok(())
}

fn copy_backup(source: &Path, target: &Path) -> Result<(), Error> {
    private_directory(target).map_err(runtime_error)?;
    for entry in fs::read_dir(source).map_err(runtime_error)? {
        let entry = entry.map_err(runtime_error)?;
        let kind = entry.file_type().map_err(runtime_error)?;
        let destination = target.join(entry.file_name());
        if kind.is_dir() {
            copy_backup(&entry.path(), &destination)?;
        } else if kind.is_file() {
            fs::copy(entry.path(), &destination).map_err(runtime_error)?;
            fs::File::open(destination)
                .and_then(|f| f.sync_all())
                .map_err(runtime_error)?;
        } else {
            return Err(runtime_error(
                "Snapshot contains an unsupported non-regular file",
            ));
        }
    }
    fs::File::open(target)
        .and_then(|f| f.sync_all())
        .map_err(runtime_error)?;
    Ok(())
}
