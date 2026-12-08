//! Physical copies backing Aurora retained backups and Floci-style point-in-time restores.
use super::*;
use crate::rds::backups as catalog;

fn state_error(message: &str) -> Error {
    Error::new("InvalidDBClusterAutomatedBackupStateFault", message)
}

fn document(ctx: &Context, source: &Value) -> Result<Value, Error> {
    let resource = required(source, "DbClusterResourceId")?;
    let mut doc = json!({"DbClusterResourceId":resource,"Region":ctx.region,"Status":"creating",
        "DBClusterAutomatedBackupsArn":arn(ctx,"cluster-auto-backup",resource),
        "RestoreWindow":catalog::window(source)?,"Tags":source["Tags"],
        "VpcId":source["Local"]["SubnetGroup"]["VpcId"],
        "Local":{"Id":uuid::Uuid::new_v4().to_string(),"SourceId":source["Local"]["Id"],"DatabaseName":source["DatabaseName"]}});
    for key in [
        "DBClusterIdentifier",
        "DBClusterArn",
        "ClusterCreateTime",
        "MasterUsername",
        "Engine",
        "EngineVersion",
        "EngineMode",
        "StorageEncrypted",
        "AllocatedStorage",
        "Port",
        "AvailabilityZones",
        "BackupRetentionPeriod",
        "PreferredBackupWindow",
        "IAMDatabaseAuthenticationEnabled",
    ] {
        if let Some(value) = source.get(key) {
            doc[key] = value.clone();
        }
    }
    Ok(doc)
}

// The caller commits this with the source's accepted deletion intent.
pub(super) fn prepare(
    db: &Connection,
    ctx: &Context,
    source: &mut Value,
    input: &Value,
) -> Result<bool, Error> {
    source["Local"]
        .as_object_mut()
        .expect("local database")
        .remove("AutomatedBackup");
    if clusters::boolean(input, "DeleteAutomatedBackups", true)?
        || source["BackupRetentionPeriod"].as_u64().unwrap_or(0) == 0
    {
        return Ok(false);
    }
    if !matches!(text(source, "Status"), Some("available" | "stopped")) {
        return Err(Error::new(
            "InvalidDBClusterStateFault",
            "Retaining a backup requires an available or stopped cluster",
        ));
    }
    let mut backup = document(ctx, source)?;
    let name = required(source, "DbClusterResourceId")?.to_lowercase();
    match load(db, ctx, "cluster-auto-backup", &name) {
        Ok(previous) => {
            if previous["Status"] != "creating"
                || previous["Local"]["SourceId"] != source["Local"]["Id"]
            {
                return Err(state_error(
                    "A retained backup already owns this resource ID",
                ));
            }
            backup["Local"]["Id"] = previous["Local"]["Id"].clone();
        }
        Err(error) if error.status == StatusCode::NOT_FOUND => {}
        Err(error) => return Err(error),
    }
    source["Local"]["AutomatedBackup"] = json!({"Id":backup["Local"]["Id"],"Name":name});
    save(db, ctx, "cluster-auto-backup", &name, &backup)?;
    Ok(true)
}

pub(super) async fn finish(
    store: &Store,
    runtime: &Databases,
    ctx: &Context,
    live: &mut HashMap<String, Child>,
    source: &mut Value,
) -> Result<(), Error> {
    let Some(pending) = source["Local"].get("AutomatedBackup").cloned() else {
        return Ok(());
    };
    let name = required(&pending, "Name")?;
    let mut backup = load(&*store.lock()?, ctx, "cluster-auto-backup", name)?;
    if backup["Local"]["Id"] != pending["Id"]
        || backup["Local"]["SourceId"] != source["Local"]["Id"]
    {
        return Err(state_error("Original retained backup was replaced"));
    }
    if backup["Status"] == "retained" {
        output(
            runtime
                .command("pg_verifybackup")
                .arg(runtime.directory(&backup)?.join("backup")),
        )
        .await?;
        return Ok(());
    }
    if source["Local"]["FinalSnapshot"]["Ready"] == true {
        let id = &source["Local"]["FinalSnapshot"]["Id"];
        snapshots::copy_archive(
            runtime,
            &runtime
                .directory(&json!({"Local":{"Id":id},"StorageEncrypted":source["StorageEncrypted"]}))?
                .join("backup"),
            &backup,
        )
        .await?;
    } else {
        if !runtime.directory(&backup)?.join("backup").exists() {
            runtime.start(live, source).await?;
        }
        snapshots::capture_native(runtime, source, &backup).await?;
    }
    backup["Status"] = json!("retained");
    save(&*store.lock()?, ctx, "cluster-auto-backup", name, &backup)
}

fn referenced(db: &Connection, ctx: &Context, id: &Value) -> Result<bool, Error> {
    Ok(list(db, ctx, "cluster")?
        .iter()
        .any(|s| s["Local"]["RestoreSnapshotId"] == *id))
}

pub(super) fn delete(
    store: &Store,
    runtime: &Databases,
    ctx: &Context,
    input: &Value,
) -> Result<Value, Error> {
    let resource = required(input, "DbClusterResourceId")?;
    let name = resource.to_lowercase();
    let mut backup = {
        let db = store.lock()?;
        if list(&db, ctx, "cluster")?.iter().any(|s| {
            text(s, "DbClusterResourceId").is_some_and(|id| id.eq_ignore_ascii_case(resource))
        }) {
            return Err(state_error("The backup belongs to a live cluster"));
        }
        let doc = load(&db, ctx, "cluster-auto-backup", &name)?;
        if referenced(&db, ctx, &doc["Local"]["Id"])? {
            return Err(state_error("An unfinished restore requires this backup"));
        }
        if doc["Status"] != "retained" && doc["Status"] != "deleting" {
            return Err(state_error("Backup is not retained"));
        }
        doc
    };
    backup["Status"] = json!("deleting");
    save(&*store.lock()?, ctx, "cluster-auto-backup", &name, &backup)?;
    remove(store, runtime, ctx, "cluster-auto-backup", &name, &backup)?;
    Ok(json!({"DBClusterAutomatedBackup":public(backup)}))
}

fn remove(
    store: &Store,
    runtime: &Databases,
    ctx: &Context,
    kind: &str,
    name: &str,
    backup: &Value,
) -> Result<(), Error> {
    let directory = runtime.directory(backup)?;
    if directory.exists() {
        fs::remove_dir_all(directory).map_err(runtime_error)?;
    }
    store.lock()?.execute(
        "DELETE FROM rds_resources WHERE account=?1 AND region=?2 AND kind=?3 AND name=?4",
        params![ctx.account, ctx.region, kind, name],
    )?;
    Ok(())
}

// Called with the runtime operation lock, including during startup recovery.
pub(super) fn cleanup(store: &Store, runtime: &Databases) -> Result<(), Error> {
    let rows = {
        let db = store.lock()?;
        let mut query = db.prepare("SELECT account,region,kind,name,document FROM rds_resources WHERE kind IN ('cluster-auto-backup','cluster-restore')")?;
        query
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    for (account, region, kind, name, raw) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let mut backup: Value = serde_json::from_str(&raw)?;
        let discard = {
            let db = store.lock()?;
            let clusters = list(&db, &ctx, "cluster")?;
            let source = clusters
                .iter()
                .find(|s| s["Local"]["Id"] == backup["Local"]["SourceId"]);
            !referenced(&db, &ctx, &backup["Local"]["Id"])?
                && (kind == "cluster-restore"
                    || backup["Status"] == "deleting"
                    || backup["Status"] == "creating"
                        && source.is_none_or(|s| {
                            s["Status"] != "deleting"
                                || s["Local"]["AutomatedBackup"]["Id"] != backup["Local"]["Id"]
                        })
                    || source.is_none() && catalog::expired(&backup))
        };
        if discard {
            backup["Status"] = json!("deleting");
            save(&*store.lock()?, &ctx, &kind, &name, &backup)?;
            remove(store, runtime, &ctx, &kind, &name, &backup)?;
        }
    }
    Ok(())
}

pub(super) async fn restore_source(
    store: &Store,
    runtime: &Databases,
    ctx: &Context,
    input: &Value,
) -> Result<(Value, Value), Error> {
    let target = clusters::cluster_name(ctx, required(input, "DBClusterIdentifier")?)?;
    absent(&*store.lock()?, ctx, "cluster", &target)?;
    let id = text(input, "SourceDBClusterIdentifier");
    let resource = text(input, "SourceDbClusterResourceId");
    if id.is_some() == resource.is_some() {
        return Err(Error::new(
            "InvalidParameterCombination",
            "Specify one source cluster identifier or resource ID",
        ));
    }
    if text(input, "RestoreType").is_some_and(|v| !matches!(v, "full-copy" | "copy-on-write")) {
        return Err(invalid("RestoreType must be full-copy or copy-on-write"));
    }
    let (source, retained) = {
        let db = store.lock()?;
        if let Some(id) = id {
            (
                load(&db, ctx, "cluster", &clusters::cluster_name(ctx, id)?)?,
                false,
            )
        } else {
            let resource = resource.unwrap();
            if let Some(source) = list(&db, ctx, "cluster")?
                .into_iter()
                .find(|s| s["DbClusterResourceId"] == resource)
            {
                (source, false)
            } else {
                (
                    load(&db, ctx, "cluster-auto-backup", &resource.to_lowercase())?,
                    true,
                )
            }
        }
    };
    if retained && (source["Status"] != "retained" || catalog::expired(&source)) {
        return Err(catalog::missing());
    }
    if !retained
        && (source["Status"] != "available"
            || source["BackupRetentionPeriod"].as_u64().unwrap_or(0) == 0)
    {
        return Err(Error::new(
            "InvalidDBClusterStateFault",
            "Source must be available with backups enabled",
        ));
    }
    let window = if retained {
        source["RestoreWindow"].clone()
    } else {
        catalog::window(&source)?
    };
    let latest = clusters::boolean(input, "UseLatestRestorableTime", false)?;
    if latest == input.get("RestoreToTime").is_some() {
        return Err(Error::new(
            "InvalidParameterCombination",
            "Specify RestoreToTime or UseLatestRestorableTime=true",
        ));
    }
    if let Some(time) = input.get("RestoreToTime") {
        let time = catalog::time(time)?;
        if time < catalog::time(&window["EarliestTime"])?
            || time > catalog::time(&window["LatestTime"])?
        {
            return Err(invalid("RestoreToTime is outside the restorable window"));
        }
    }
    let backup = if retained {
        source
    } else {
        let mut backup = document(ctx, &source)?;
        backup["Local"]["RestoreCopy"] = json!(true);
        let name = required(&backup["Local"], "Id")?.to_owned();
        save(&*store.lock()?, ctx, "cluster-restore", &name, &backup)?;
        snapshots::capture_native(runtime, &source, &backup).await?;
        backup["Status"] = json!("retained");
        save(&*store.lock()?, ctx, "cluster-restore", &name, &backup)?;
        backup
    };
    let mut fields = input.clone();
    for key in [
        "SourceDBClusterIdentifier",
        "SourceDbClusterResourceId",
        "RestoreToTime",
        "UseLatestRestorableTime",
        "RestoreType",
    ] {
        fields.as_object_mut().expect("Query fields").remove(key);
    }
    fields["Engine"] = backup["Engine"].clone();
    fields["EngineVersion"] = backup["EngineVersion"].clone();
    Ok((backup, fields))
}
