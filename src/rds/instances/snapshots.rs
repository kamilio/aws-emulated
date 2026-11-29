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
        if list(&*store.lock()?, ctx, "db")?
            .iter()
            .any(|db| db["Local"]["RestoreSnapshotId"] == doc["Local"]["Id"])
        {
            return Err(Error::new(
                "InvalidDBSnapshotState",
                "Snapshot is required by an unfinished restore",
            ));
        }
        doc["Status"] = json!("deleting");
        save(&*store.lock()?, ctx, "snapshot", &name, &doc)?;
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
        save(&tx, ctx, "snapshot", &name, &doc)?;
        tx.commit()?;
        doc
    };
    finish(store, runtime, ctx, &mut doc).await?;
    Ok(json!({"DBSnapshot":public(doc)}))
}

async fn finish(
    store: &Store,
    runtime: &Databases,
    ctx: &Context,
    doc: &mut Value,
) -> Result<(), Error> {
    let result = capture(store, runtime, ctx, doc).await;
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
        || source["DBInstanceStatus"] != "available"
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
        } else if doc["Status"] == "creating"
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
