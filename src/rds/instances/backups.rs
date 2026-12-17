//! Verified physical backups shared by native instances and Aurora clusters.
use super::*;
use crate::rds::backups as catalog;

fn state_error(cluster: bool, message: &str) -> Error {
    Error::new(
        if cluster {
            "InvalidDBClusterAutomatedBackupStateFault"
        } else {
            "InvalidDBInstanceAutomatedBackupState"
        },
        message,
    )
}

// The caller commits this with the source's accepted deletion intent.
pub(super) fn prepare(
    db: &Connection,
    ctx: &Context,
    source: &mut Value,
    input: &Value,
) -> Result<bool, Error> {
    let cluster = source.get("DBClusterArn").is_some();
    let kind = if cluster {
        "cluster-auto-backup"
    } else {
        "auto-backup"
    };
    let status = if cluster {
        "Status"
    } else {
        "DBInstanceStatus"
    };
    source["Local"]
        .as_object_mut()
        .expect("local database")
        .remove("AutomatedBackup");
    if clusters::boolean(input, "DeleteAutomatedBackups", true)?
        || source["BackupRetentionPeriod"].as_u64().unwrap_or(0) == 0
    {
        return Ok(false);
    }
    if !matches!(text(source, status), Some("available" | "stopped" | "failed"))
        || source[status] == "failed" && catalog::window(source)?.get("LatestTime").is_none() {
        return Err(Error::new(
            if cluster {
                "InvalidDBClusterStateFault"
            } else {
                "InvalidDBInstanceState"
            },
            "Retaining a backup requires an available or stopped database, or durable history for a failed database",
        ));
    }
    let mut backup = catalog::document(ctx, source)?;
    let name = required(
        source,
        if cluster {
            "DbClusterResourceId"
        } else {
            "DbiResourceId"
        },
    )?
    .to_lowercase();
    match load(db, ctx, kind, &name) {
        Ok(previous) => {
            if previous["Status"] != "creating"
                || previous["Local"]["SourceId"] != source["Local"]["Id"]
            {
                return Err(state_error(
                    cluster,
                    "A retained backup already owns this resource ID",
                ));
            }
            backup["Local"]["Id"] = previous["Local"]["Id"].clone();
        }
        Err(error) if error.status == StatusCode::NOT_FOUND => {}
        Err(error) => return Err(error),
    }
    source["Local"]["AutomatedBackup"] = json!({"Id":backup["Local"]["Id"],"Name":name,"SourceStatus":source[status]});
    save(db, ctx, kind, &name, &backup)?;
    Ok(true)
}

pub(super) async fn finish(
    store: &Store,
    runtime: &Databases,
    ctx: &Context,
    live: &mut HashMap<String, Child>,
    source: &mut Value,
) -> Result<(), Error> {
    let cluster = source.get("DBClusterArn").is_some();
    let kind = if cluster {
        "cluster-auto-backup"
    } else {
        "auto-backup"
    };
    let Some(pending) = source["Local"].get("AutomatedBackup").cloned() else {
        return Ok(());
    };
    let name = required(&pending, "Name")?;
    let mut backup = load(&*store.lock()?, ctx, kind, name)?;
    if backup["Local"]["Id"] != pending["Id"]
        || backup["Local"]["SourceId"] != source["Local"]["Id"]
    {
        return Err(state_error(
            cluster,
            "Original retained backup was replaced",
        ));
    }
    if backup["Status"] == "retained" {
        snapshots::verify(runtime,&runtime.directory(&backup)?.join("backup")).await?;
        return Ok(());
    }
    if pending["SourceStatus"] == "failed" {
        let window = catalog::window(source)?;
        let latest = catalog::time(&window["LatestTime"])?;
        history::materialize(runtime, source, &mut backup, latest).await?;
        history::retain(runtime, source, &mut backup).await?;
        backup["RestoreWindow"] = window;
        backup["Status"] = json!("retained");
        return save(&*store.lock()?, ctx, kind, name, &backup);
    }
    if source["Local"]["FinalSnapshot"]["Ready"] == true {
        let id = &source["Local"]["FinalSnapshot"]["Id"];
        snapshots::copy_archive(
            runtime,
            &runtime
                .directory(
                    &json!({"Local":{"Id":id},"StorageEncrypted":source["StorageEncrypted"]}),
                )?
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
    runtime.start(live, source).await?;
    history::resume(source);
    history::maintain(runtime, store, ctx, source).await?;
    history::checkpoint(runtime, store, ctx, source).await?;
    let window = catalog::window(source)?;
    history::retain(runtime, source, &mut backup).await?;
    backup["RestoreWindow"] = window;
    backup["Status"] = json!("retained");
    save(&*store.lock()?, ctx, kind, name, &backup)
}

fn referenced(db: &Connection, ctx: &Context, id: &Value) -> Result<bool, Error> {
    Ok(list(db, ctx, "cluster")?
        .iter()
        .chain(list(db, ctx, "db")?.iter())
        .any(|s| s["Local"]["RestoreSnapshotId"] == *id))
}

pub(super) fn delete(
    store: &Store,
    runtime: &Databases,
    ctx: &Context,
    input: &Value,
    cluster: bool,
) -> Result<Value, Error> {
    let kind = if cluster {
        "cluster-auto-backup"
    } else {
        "auto-backup"
    };
    let resource_key = if cluster {
        "DbClusterResourceId"
    } else {
        "DbiResourceId"
    };
    let resource = if !cluster && input.get("DBInstanceAutomatedBackupsArn").is_some() {
        if input.get(resource_key).is_some() {
            return Err(invalid("Specify one backup identifier"));
        }
        let (kind, id) = resource(ctx, required(input, "DBInstanceAutomatedBackupsArn")?)?;
        if kind != "auto-backup" {
            return Err(invalid("Expected an automated backup ARN"));
        }
        id
    } else {
        required(input, resource_key)?
    };
    let name = resource.to_lowercase();
    let mut backup = {
        let db = store.lock()?;
        if list(&db, ctx, if cluster { "cluster" } else { "db" })?
            .iter()
            .any(|s| text(s, resource_key).is_some_and(|id| id.eq_ignore_ascii_case(resource)))
        {
            return Err(state_error(
                cluster,
                "The backup belongs to a live database",
            ));
        }
        let doc = load(&db, ctx, kind, &name)?;
        if referenced(&db, ctx, &doc["Local"]["Id"])? {
            return Err(state_error(
                cluster,
                "An unfinished restore requires this backup",
            ));
        }
        if doc["Status"] != "retained" && doc["Status"] != "deleting" {
            return Err(state_error(cluster, "Backup is not retained"));
        }
        doc
    };
    backup["Status"] = json!("deleting");
    save(&*store.lock()?, ctx, kind, &name, &backup)?;
    remove(store, runtime, ctx, kind, &name, &backup)?;
    Ok(
        json!({if cluster {"DBClusterAutomatedBackup"} else {"DBInstanceAutomatedBackup"}:public(backup)}),
    )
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
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    tx.execute(
        "DELETE FROM rds_resources WHERE account=?1 AND region=?2 AND kind=?3 AND name=?4",
        params![ctx.account, ctx.region, kind, name],
    )?;
    if kind == "auto-backup" && backup["Local"]["Replicated"] == true {
        tx.execute("DELETE FROM rds_resources WHERE account=?1 AND region=?2 AND kind='backup-replication' AND name=?3", params![ctx.account,ctx.region,name])?;
        backup_replication::source_links(&tx, ctx, &json!({"SourceDBInstanceArn":backup["DBInstanceArn"]}))?;
    }
    tx.commit()?;
    Ok(())
}

// Called with the runtime operation lock, including during startup recovery.
pub(super) fn cleanup(store: &Store, runtime: &Databases) -> Result<(), Error> {
    let rows = {
        let db = store.lock()?;
        let mut query = db.prepare("SELECT account,region,kind,name,document FROM rds_resources WHERE kind IN ('cluster-auto-backup','cluster-restore','auto-backup','db-restore')")?;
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
            let cluster = backup.get("DBClusterArn").is_some();
            let sources = list(&db, &ctx, if cluster { "cluster" } else { "db" })?;
            let source = sources
                .iter()
                .find(|s| s["Local"]["Id"] == backup["Local"]["SourceId"]);
            !referenced(&db, &ctx, &backup["Local"]["Id"])?
                && (matches!(kind.as_str(), "cluster-restore" | "db-restore")
                    || backup["Status"] == "deleting"
                    || backup["Status"] == "creating"
                        && source.is_none_or(|s| {
                            s[if cluster {
                                "Status"
                            } else {
                                "DBInstanceStatus"
                            }] != "deleting"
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
    cluster: bool,
) -> Result<(Value, Value), Error> {
    let source_kind = if cluster { "cluster" } else { "db" };
    let backup_kind = if cluster {
        "cluster-auto-backup"
    } else {
        "auto-backup"
    };
    let resource_key = if cluster {
        "DbClusterResourceId"
    } else {
        "DbiResourceId"
    };
    let target = if cluster {
        clusters::cluster_name(ctx, required(input, "DBClusterIdentifier")?)?
    } else {
        instance_name(ctx, required(input, "TargetDBInstanceIdentifier")?)?
    };
    absent(&*store.lock()?, ctx, source_kind, &target)?;
    let id = text(
        input,
        if cluster {
            "SourceDBClusterIdentifier"
        } else {
            "SourceDBInstanceIdentifier"
        },
    );
    let mut resource_id = text(
        input,
        if cluster {
            "SourceDbClusterResourceId"
        } else {
            "SourceDbiResourceId"
        },
    );
    if !cluster && let Some(backup_arn) = text(input, "SourceDBInstanceAutomatedBackupsArn") {
        if id.is_some() || resource_id.is_some() {
            return Err(invalid("Specify one source database identifier"));
        }
        let (kind, id) = resource(ctx, backup_arn)?;
        if kind != "auto-backup" {
            return Err(invalid("Expected an automated backup ARN"));
        }
        resource_id = Some(id);
    }
    if id.is_some() == resource_id.is_some() {
        return Err(Error::new(
            "InvalidParameterCombination",
            "Specify one source database identifier or resource ID",
        ));
    }
    if cluster
        && text(input, "RestoreType").is_some_and(|v| !matches!(v, "full-copy" | "copy-on-write"))
    {
        return Err(invalid("RestoreType must be full-copy or copy-on-write"));
    }
    let (mut source, retained) = {
        let db = store.lock()?;
        if let Some(id) = id {
            let name = if cluster {
                clusters::cluster_name(ctx, id)?
            } else {
                instance_name(ctx, id)?
            };
            (load(&db, ctx, source_kind, &name)?, false)
        } else {
            let resource = resource_id.unwrap();
            if let Some(source) = list(&db, ctx, source_kind)?
                .into_iter()
                .find(|s| text(s, resource_key).is_some_and(|v| v.eq_ignore_ascii_case(resource)))
            {
                (source, false)
            } else {
                (load(&db, ctx, backup_kind, &resource.to_lowercase())?, true)
            }
        }
    };
    if retained && ((source["Status"] != "retained" && !(source["Status"] == "active" && source["Local"]["Replicated"] == true)) || catalog::expired(&source)) {
        return Err(catalog::missing(cluster));
    }
    if text(input, "Engine").is_some_and(|engine| source["Engine"] != engine) {
        return Err(invalid("Engine must match the source database"));
    }
    let available = source[if cluster { "Status" } else { "DBInstanceStatus" }] == "available";
    if !retained
        && (!matches!(text(&source, if cluster { "Status" } else { "DBInstanceStatus" }), Some("available" | "stopped" | "failed"))
            || source["BackupRetentionPeriod"].as_u64().unwrap_or(0) == 0
            || !cluster && source.get("DBClusterIdentifier").is_some())
    {
        return Err(Error::new(
            if cluster {
                "InvalidDBClusterStateFault"
            } else {
                "InvalidDBInstanceState"
            },
            "Source must have automated backups and be available, stopped, or failed",
        ));
    }
    if !retained && available {
        history::maintain(runtime, store, ctx, &mut source).await?;
        history::checkpoint(runtime, store, ctx, &mut source).await?;
    }
    let window = if retained {
        source["RestoreWindow"].clone()
    } else {
        catalog::window(&source)?
    };
    if window.get("LatestTime").is_none() {
        return Err(Error::new(if cluster { "InvalidDBClusterStateFault" } else { "InvalidDBInstanceState" }, "No durable automated backup is currently available"));
    }
    let latest = clusters::boolean(input, "UseLatestRestorableTime", false)?;
    let time_key = if cluster {
        "RestoreToTime"
    } else {
        "RestoreTime"
    };
    if latest == input.get(time_key).is_some() {
        return Err(Error::new(
            "InvalidParameterCombination",
            "Specify a restore time or UseLatestRestorableTime=true",
        ));
    }
    let restore_time = if latest && source["Local"]["History"].as_array().is_some_and(|v| !v.is_empty()) {
        Some(catalog::time(&window["LatestTime"])?)
    } else { input.get(time_key).map(catalog::time).transpose()? };
    if let Some(time) = restore_time {
        if time < catalog::time(&window["EarliestTime"])? || time > catalog::time(&window["LatestTime"])? {
            return Err(invalid("Restore time is outside the restorable window"));
        }
    }
    let backup = if retained && restore_time.is_none() {
        source
    } else {
        let mut backup = if retained { source.clone() } else { catalog::document(ctx, &source)? };
        backup["Local"]["Id"] = json!(uuid::Uuid::new_v4().to_string());
        backup["Local"].as_object_mut().unwrap().remove("History");
        backup["Local"]["RestoreCopy"] = json!(true);
        backup["Status"] = json!("creating");
        let name = required(&backup["Local"], "Id")?.to_owned();
        let kind = if cluster { "cluster-restore" } else { "db-restore" };
        save(&*store.lock()?, ctx, kind, &name, &backup)?;
        if let Some(time) = restore_time {
            history::materialize(runtime, &source, &mut backup, time).await?;
        } else {
            snapshots::capture_native(runtime, &source, &backup).await?;
        }
        backup["Status"] = json!("retained");
        save(&*store.lock()?, ctx, kind, &name, &backup)?;
        backup
    };
    let mut fields = input.clone();
    for key in [
        "SourceDBClusterIdentifier",
        "SourceDbClusterResourceId",
        "RestoreToTime",
        "UseLatestRestorableTime",
        "RestoreType",
        "SourceDBInstanceIdentifier",
        "SourceDbiResourceId",
        "SourceDBInstanceAutomatedBackupsArn",
        "TargetDBInstanceIdentifier",
        "RestoreTime",
    ] {
        fields.as_object_mut().expect("Query fields").remove(key);
    }
    fields["Engine"] = backup["Engine"].clone();
    if cluster {
        fields["EngineVersion"] = backup["EngineVersion"].clone();
    } else {
        fields["DBInstanceIdentifier"] = json!(target);
    }
    Ok((backup, fields))
}

pub(super) fn recheck(db: &Connection, ctx: &Context, backup: &Value) -> Result<(), Error> {
    let cluster = backup.get("DBClusterArn").is_some();
    let (kind, name) = if backup["Local"]["RestoreCopy"] == true {
        (
            if cluster {
                "cluster-restore"
            } else {
                "db-restore"
            },
            required(&backup["Local"], "Id")?.to_owned(),
        )
    } else {
        (
            if cluster {
                "cluster-auto-backup"
            } else {
                "auto-backup"
            },
            required(
                backup,
                if cluster {
                    "DbClusterResourceId"
                } else {
                    "DbiResourceId"
                },
            )?
            .to_lowercase(),
        )
    };
    let current = load(db, ctx, kind, &name)?;
    if (current["Status"] != "retained" && !(current["Status"] == "active" && current["Local"]["Replicated"] == true)) || current["Local"]["Id"] != backup["Local"]["Id"] {
        return Err(state_error(
            cluster,
            "Original backup is no longer available",
        ));
    }
    Ok(())
}
