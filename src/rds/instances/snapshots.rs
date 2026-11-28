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
            "Local":{"Id":uuid::Uuid::new_v4().to_string(),"SourceId":source["Local"]["Id"]}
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
