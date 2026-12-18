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
    let cluster = action.contains("DBClusterSnapshot");
    let kind = if cluster {
        "cluster-snapshot"
    } else {
        "snapshot"
    };
    let id_key = if cluster {
        "DBClusterSnapshotIdentifier"
    } else {
        "DBSnapshotIdentifier"
    };
    let source_key = if cluster {
        "DBClusterIdentifier"
    } else {
        "DBInstanceIdentifier"
    };
    let response = if cluster {
        "DBClusterSnapshot"
    } else {
        "DBSnapshot"
    };
    let state_error = if cluster {
        "InvalidDBClusterSnapshotStateFault"
    } else {
        "InvalidDBSnapshotState"
    };
    if matches!(action, "CopyDBSnapshot" | "CopyDBClusterSnapshot") {
        return copy(store, ctx, input, cluster);
    }
    for key in input
        .as_object()
        .ok_or_else(|| invalid("Expected Query fields"))?
        .keys()
    {
        if !matches!(key.as_str(), "Action" | "Version")
            && key != id_key
            && !(action.starts_with("Create")
                && (key == source_key || key.starts_with("Tags.Tag.")))
        {
            return Err(Error::unsupported(&format!("{action} {key}")));
        }
    }
    if action.starts_with("Delete") {
        let name = snapshot_identifier(ctx, required(input, id_key)?, kind)?;
        let mut doc = load(&*store.lock()?, ctx, kind, &name)?;
        if doc["SnapshotType"] == "automated" {
            return Err(Error::new(state_error, "Automated snapshots expire with their backup retention period"));
        }
        if !matches!(
            text(&doc, "Status"),
            Some("available" | "failed" | "deleting")
        ) {
            return Err(Error::new(state_error, "Snapshot is still being created"));
        }
        if store.lock()?.query_row("SELECT EXISTS(SELECT 1 FROM rds_resources WHERE kind IN ('db','cluster') AND (json_extract(document,'$.Local.RestoreSnapshotId')=?1 OR json_extract(document,'$.Local.FinalSnapshot.Id')=?1))", [required(&doc["Local"], "Id")?], |row|row.get::<_,bool>(0))?
        {
            return Err(Error::new(
                state_error,
                "Snapshot is required by an unfinished restore or final backup",
            ));
        }
        doc["Status"] = json!("deleting");
        {
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            tx.execute(
                "UPDATE rds_resources SET document=json_set(document,'$.Status','failed','$.Local.CopyCanceled',1) WHERE kind=?1 AND json_extract(document,'$.Status')='copying' AND json_extract(document,'$.Local.CopySnapshotId')=?2",
                params![kind, required(&doc["Local"], "Id")?],
            )?;
            save(&tx, ctx, kind, &name, &doc)?;
            tx.commit()?;
        }
        remove(store, runtime, ctx, &doc)?;
        if cluster {
            doc["Status"] = json!("deleted");
        }
        return Ok(json!({(response):public(doc)}));
    }
    let name = name(input, id_key)?;
    let source = if cluster {
        clusters::cluster_name(ctx, required(input, source_key)?)?
    } else {
        instance_name(ctx, required(input, source_key)?)?
    };
    let mut doc = {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        absent(&tx, ctx, kind, &name)?;
        let source = load(&tx, ctx, if cluster { "cluster" } else { "db" }, &source)?;
        if !cluster && source.get("DBClusterIdentifier").is_some() {
            return Err(Error::new(
                "InvalidParameterCombination",
                "Use a cluster snapshot for an Aurora member",
            ));
        }
        if source[if cluster {
            "Status"
        } else {
            "DBInstanceStatus"
        }] != "available"
        {
            return Err(Error::new(
                if cluster {
                    "InvalidDBClusterStateFault"
                } else {
                    "InvalidDBInstanceState"
                },
                "Database must be available",
            ));
        }
        let mut tags = json!(tags(input)?);
        if tags.as_object().is_some_and(|v| v.is_empty()) && source["CopyTagsToSnapshot"] == true {
            tags = source["Tags"].clone();
        }
        let doc = snapshot(ctx, &source, &name, tags);
        save(&tx, ctx, kind, &name, &doc)?;
        tx.commit()?;
        doc
    };
    if !cluster {
        finish(store, runtime, ctx, &mut doc).await?;
    }
    Ok(json!({(response):public(doc)}))
}

pub(super) fn snapshot(ctx: &Context, source: &Value, name: &str, tags: Value) -> Value {
    let now = chrono::Utc::now().to_rfc3339();
    if source.get("DBClusterArn").is_some() {
        let mut doc = json!({"DBClusterSnapshotIdentifier":name,"DBClusterSnapshotArn":arn(ctx,"cluster-snapshot",name),
            "DBClusterIdentifier":source["DBClusterIdentifier"],"DbClusterResourceId":source["DbClusterResourceId"],
            "Status":"creating","SnapshotType":"manual","PercentProgress":0,"StorageEncrypted":source["StorageEncrypted"],
            "SnapshotCreateTime":now,"ClusterCreateTime":source["ClusterCreateTime"],"Engine":source["Engine"],
            "EngineVersion":source["EngineVersion"],"EngineMode":source["EngineMode"],"MasterUsername":source["MasterUsername"],
            "Port":source["Port"],"AllocatedStorage":source["AllocatedStorage"],"AvailabilityZones":source["AvailabilityZones"],
            "VpcId":source["Local"]["SubnetGroup"]["VpcId"],"Tags":tags,
            "Local":{"Id":uuid::Uuid::new_v4().to_string(),"SourceId":source["Local"]["Id"],"DatabaseName":source["DatabaseName"]}});
        if let Some(storage)=source.get("StorageType") {doc["StorageType"]=storage.clone();}
        if let Some(groups)=source["Local"].get("DataGroups") {doc["Local"]["DataGroups"]=groups.clone();}
        return doc;
    }
    let mut doc = json!({
        "DBSnapshotIdentifier":name,"DBSnapshotArn":arn(ctx,"snapshot",&name),
        "Status":"creating","SnapshotType":"manual","PercentProgress":0,
        "Encrypted":source["StorageEncrypted"],"SnapshotCreateTime":now,"OriginalSnapshotCreateTime":now,
        "Port":source["Endpoint"]["Port"],"Tags":tags,
        "Local":{"Id":uuid::Uuid::new_v4().to_string(),"SourceId":source["Local"]["Id"],"DBName":source["DBName"],"DBInstanceClass":source["DBInstanceClass"],"BackupRetentionPeriod":source["BackupRetentionPeriod"]}
    });
    if source["Engine"]=="mysql" {
        if let Some(group)=source["OptionGroupMemberships"][0]["OptionGroupName"].as_str() { doc["OptionGroupName"]=json!(group); }
    }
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
    let cluster = source.get("DBClusterArn").is_some();
    let kind = if cluster {
        "cluster-snapshot"
    } else {
        "snapshot"
    };
    let status = if cluster {
        "Status"
    } else {
        "DBInstanceStatus"
    };
    absent(db, ctx, kind, name)?;
    if !matches!(text(source, status), Some("available" | "stopped")) {
        return Err(Error::new(
            if cluster {
                "InvalidDBClusterStateFault"
            } else {
                "InvalidDBInstanceState"
            },
            "Final snapshots require an available or stopped database",
        ));
    }
    let tags = if source["CopyTagsToSnapshot"] == true {
        source["Tags"].clone()
    } else {
        json!({})
    };
    let doc = snapshot(ctx, source, name, tags);
    source["Local"]["FinalSnapshot"] =
        json!({"Id":doc["Local"]["Id"], "Name":name, "PreviousStatus":source[status]});
    source[status] = json!("deleting");
    save(db, ctx, kind, name, &doc)?;
    save(
        db,
        ctx,
        if cluster { "cluster" } else { "db" },
        required(
            source,
            if cluster {
                "DBClusterIdentifier"
            } else {
                "DBInstanceIdentifier"
            },
        )?,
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
    let cluster = source.get("DBClusterArn").is_some();
    let kind = if cluster {
        "cluster-snapshot"
    } else {
        "snapshot"
    };
    let status = if cluster {
        "Status"
    } else {
        "DBInstanceStatus"
    };
    let Some(pending) = source["Local"].get("FinalSnapshot").cloned() else {
        return Ok(());
    };
    let mut doc = load(&*store.lock()?, ctx, kind, required(&pending, "Name")?)?;
    if doc["Local"]["Id"] != pending["Id"] || doc["Local"]["SourceId"] != source["Local"]["Id"] {
        return Err(Error::new(
            if cluster {
                "InvalidDBClusterSnapshotStateFault"
            } else {
                "InvalidDBSnapshotState"
            },
            "Original final snapshot is missing or replaced",
        ));
    }
    if pending["Ready"] == true {
        // Deletion may already have removed some source files. Never restart or
        // recapture this database after the verified-backup checkpoint.
        verify(runtime,&runtime.directory(&doc)?.join("backup")).await?;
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
        source[status] = pending["PreviousStatus"].clone();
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
            kind,
            required(
                &doc,
                if cluster {
                    "DBClusterSnapshotIdentifier"
                } else {
                    "DBSnapshotIdentifier"
                },
            )?,
            &doc,
        )?;
        save(
            &tx,
            ctx,
            if cluster { "cluster" } else { "db" },
            required(
                source,
                if cluster {
                    "DBClusterIdentifier"
                } else {
                    "DBInstanceIdentifier"
                },
            )?,
            source,
        )?;
        tx.commit()?;
    }
    result
}

fn copy(store: &Store, ctx: &Context, input: &Value, cluster: bool) -> Result<Value, Error> {
    let kind = if cluster {
        "cluster-snapshot"
    } else {
        "snapshot"
    };
    let source_key = if cluster {
        "SourceDBClusterSnapshotIdentifier"
    } else {
        "SourceDBSnapshotIdentifier"
    };
    let target_key = if cluster {
        "TargetDBClusterSnapshotIdentifier"
    } else {
        "TargetDBSnapshotIdentifier"
    };
    let id_key = if cluster {
        "DBClusterSnapshotIdentifier"
    } else {
        "DBSnapshotIdentifier"
    };
    for key in input
        .as_object()
        .ok_or_else(|| invalid("Expected Query fields"))?
        .keys()
    {
        if !matches!(
            key.as_str(),
            "Action" | "Version" | "CopyTags" | "PreSignedUrl" | "SourceRegion"
        ) && key != source_key
            && key != target_key
            && !key.starts_with("Tags.Tag.")
            && !(key == "SnapshotTarget" && input[key] == "region")
            && !(key == "CopyOptionGroup" && input[key] == "false")
        {
            return Err(Error::unsupported(&format!("CopyDBSnapshot {key}")));
        }
    }
    let name = name(input, target_key)?;
    let requested = required(input, source_key)?;
    let mut source_ctx = ctx.clone();
    if requested.starts_with("arn:") {
        let parts: Vec<_> = requested.splitn(7, ':').collect();
        if parts.len() != 7
            || parts[1] != ctx.partition()
            || parts[2] != "rds"
            || parts[3].is_empty()
            || parts[5] != kind
        {
            return Err(invalid(
                "Source snapshot ARN must belong to this partition",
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
    let inherit = match text(input, "CopyTags") {
        None | Some("false") => false,
        Some("true") => true,
        _ => return Err(invalid("Invalid CopyTags")),
    };
    let explicit = tags(input)?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    absent(&tx, ctx, kind, &name)?;
    let (source_ctx,mut doc) = crate::rds::snapshots::readable(&tx,&source_ctx,requested,kind)?;
    reject_encrypted_shared(ctx,&source_ctx,&doc)?;
    if doc["Local"]["DataGroups"].as_array().is_some_and(|rows|rows.iter().any(|row|row.get("End").is_none())){
        return Err(Error::new("InvalidDBClusterSnapshotStateFault","Cannot copy a snapshot containing data groups"));
    }
    let source_name = required(&doc,id_key)?.to_owned();
    if doc["Status"] != "available" {
        return Err(Error::new(
            if cluster {
                "InvalidDBClusterSnapshotStateFault"
            } else {
                "InvalidDBSnapshotState"
            },
            "Source snapshot must be available",
        ));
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
    doc["Local"].as_object_mut().unwrap().remove("RestoreAttributes");
    doc["Local"]["CopySourceAccount"] = json!(source_ctx.account);
    doc["Local"]["CopySnapshotId"] = doc["Local"]["Id"].clone();
    doc["Local"]["CopySourceName"] = json!(source_name);
    doc["Local"]["Id"] = json!(uuid::Uuid::new_v4().to_string());
    doc[id_key] = json!(name);
    doc[if cluster {
        "DBClusterSnapshotArn"
    } else {
        "DBSnapshotArn"
    }] = json!(arn(ctx, kind, &name));
    doc[if cluster {
        "SourceDBClusterSnapshotArn"
    } else {
        "SourceDBSnapshotIdentifier"
    }] = json!(if cluster {
        arn(&source_ctx, kind, &source_name)
    } else if requested.starts_with("arn:") {
        requested.to_owned()
    } else {
        source_name
    });
    if cluster {
        doc["Local"]["CopySourceRegion"] = json!(source_ctx.region);
    } else {
        doc["SourceRegion"] = json!(source_ctx.region);
    }
    doc["SnapshotCreateTime"] = json!(chrono::Utc::now().to_rfc3339());
    doc["SnapshotType"] = json!("manual");
    doc["Status"] = json!("copying");
    doc["PercentProgress"] = json!(0);
    doc["Tags"] = json!(tags);
    save(&tx, ctx, kind, &name, &doc)?;
    tx.commit()?;
    Ok(json!({(if cluster {"DBClusterSnapshot"} else {"DBSnapshot"}):public(doc)}))
}

pub(super) async fn copy_pending(store: &Store, runtime: &Databases) -> Result<(), Error> {
    let rows = {
        let db = store.lock()?;
        let mut statement = db.prepare("SELECT account,region,name,kind FROM rds_resources WHERE kind IN ('snapshot','cluster-snapshot') AND (json_extract(document,'$.Status') IN ('copying','modifying') OR (kind='cluster-snapshot' AND json_extract(document,'$.Status')='creating'))")?;
        statement
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    if rows.is_empty() {
        return Ok(());
    }
    let _live = runtime.children.lock().await;
    for (account, region, name, kind) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let mut doc = match load(&*store.lock()?, &ctx, &kind, &name) {
            Ok(doc) => doc,
            Err(error) if error.status == StatusCode::NOT_FOUND => continue,
            Err(error) => return Err(error),
        };
        // The deletion worker owns final captures and their source checkpoint.
        if kind == "cluster-snapshot"
            && list(&*store.lock()?, &ctx, "cluster")?
                .iter()
                .any(|source| source["Local"]["FinalSnapshot"]["Id"] == doc["Local"]["Id"])
        {
            continue;
        }
        if doc["Status"]=="modifying" {
            if let Err(error)=finish_modification(store,runtime,&ctx,&mut doc).await {
                tracing::warn!(%error,"Snapshot version modification failed");
            }
            continue;
        }
        if matches!(text(&doc, "Status"), Some("copying" | "creating"))
            && let Err(error) = finish(store, runtime, &ctx, &mut doc).await
        {
            tracing::warn!(%error, "PostgreSQL snapshot capture or copy failed");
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
    let cluster = doc.get("DBClusterSnapshotIdentifier").is_some();
    let directory = runtime.directory(doc)?;
    let archive = directory.join("backup");
    if archive.exists() {
        verify(runtime,&archive).await?;
        return Ok(());
    }
    let mut source_ctx = ctx.clone();
    source_ctx.region = required(
        if cluster { &doc["Local"] } else { doc },
        if cluster {
            "CopySourceRegion"
        } else {
            "SourceRegion"
        },
    )?
    .into();
    if let Some(account)=text(&doc["Local"],"CopySourceAccount") {source_ctx.account=account.to_owned();}
    let source = load(
        &*store.lock()?,
        &source_ctx,
        if cluster {
            "cluster-snapshot"
        } else {
            "snapshot"
        },
        required(&doc["Local"], "CopySourceName")?,
    )?;
    if source["Status"] != "available" || source["Local"]["Id"] != doc["Local"]["CopySnapshotId"] {
        return Err(Error::new(
            if cluster {
                "InvalidDBClusterSnapshotStateFault"
            } else {
                "InvalidDBSnapshotState"
            },
            "Original copy source is not available",
        ));
    }
    copy_archive(runtime, &runtime.directory(&source)?.join("backup"), doc).await
}

pub(super) async fn copy_archive(runtime: &Databases, source: &Path, doc: &Value) -> Result<(), Error> {
    let directory = runtime.directory(doc)?;
    let archive = directory.join("backup");
    if archive.exists() {
        verify(runtime,&archive).await?;
        return Ok(());
    }
    let source = source.to_path_buf();
    verify(runtime,&source).await?;
    private_directory(&directory).map_err(runtime_error)?;
    let staging = directory.join("backup.partial");
    let copy = staging.clone();
    let immutable = doc["SnapshotType"] == "automated";
    tokio::task::spawn_blocking(move || {
        if copy.exists() {
            fs::remove_dir_all(&copy).map_err(runtime_error)?;
        }
        copy_tree(&source, &copy, immutable)
    })
    .await
    .map_err(runtime_error)??;
    verify(runtime,&staging).await?;
    fs::rename(&staging, &archive).map_err(runtime_error)?;
    fs::File::open(&directory)
        .and_then(|f| f.sync_all())
        .map_err(runtime_error)?;
    Ok(())
}

pub(super) async fn finish(
    store: &Store,
    runtime: &Databases,
    ctx: &Context,
    doc: &mut Value,
) -> Result<(), Error> {
    let cluster = doc.get("DBClusterSnapshotIdentifier").is_some();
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
        if cluster {
            "cluster-snapshot"
        } else {
            "snapshot"
        },
        required(
            doc,
            if cluster {
                "DBClusterSnapshotIdentifier"
            } else {
                "DBSnapshotIdentifier"
            },
        )?,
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
    let cluster = doc.get("DBClusterSnapshotIdentifier").is_some();
    let directory = runtime.directory(doc)?;
    let archive = directory.join("backup");
    if archive.exists() {
        // A crash may have happened between publication and the available checkpoint.
        // Never recapture newer data into a previously published snapshot.
        verify(runtime,&archive).await?;
        return Ok(());
    }
    let mut source = load(
        &*store.lock()?,
        ctx,
        if cluster { "cluster" } else { "db" },
        required(
            doc,
            if cluster {
                "DBClusterIdentifier"
            } else {
                "DBInstanceIdentifier"
            },
        )?,
    )?;
    if source["Local"]["Id"] != doc["Local"]["SourceId"]
        || (source[if cluster {
            "Status"
        } else {
            "DBInstanceStatus"
        }] != "available"
            && !(source[if cluster {
                "Status"
            } else {
                "DBInstanceStatus"
            }] == "deleting"
                && source["Local"]["FinalSnapshot"]["Id"] == doc["Local"]["Id"]))
    {
        return Err(Error::new(
            if cluster {
                "InvalidDBClusterStateFault"
            } else {
                "InvalidDBInstanceState"
            },
            "Original snapshot source is not available",
        ));
    }
    if doc["SnapshotType"] == "automated" {
        let id = required(&doc["Local"], "Baseline")?;
        uuid::Uuid::parse_str(id).map_err(runtime_error)?;
        let archive = runtime.directory(&source)?.join("history").join(id).join("backup");
        return copy_archive(runtime, &archive, doc).await;
    }
    if source["CustomDataGroupPresent"] == true && source["BackupRetentionPeriod"] != 0 && source["Status"]=="available" {
        // Give recovery a commit boundary after the snapshot timestamp. Otherwise
        // a subsequent DROP DATABASE can mark the database invalid before its commit.
        history::checkpoint(runtime,store,ctx,&mut source).await?;
    }
    capture_native(runtime, &source, doc).await?;
    let previous: Option<String> = store.lock()?.query_row(
        "SELECT document FROM rds_resources WHERE account=?1 AND region=?2 AND kind=?3
         AND document->>'$.Local.SourceId'=?4 AND document->>'Status'='available'
         ORDER BY document->>'SnapshotCreateTime' DESC LIMIT 1",
        params![ctx.account, ctx.region, if cluster {"cluster-snapshot"} else {"snapshot"},
            required(&source["Local"], "Id")?], |row| row.get(0)).optional()?;
    if let Some(raw) = previous
        && let Ok(prior) = serde_json::from_str(&raw)
        && let Ok(path) = runtime.directory(&prior)
    {
        incremental::compact(path, directory).await;
    }
    Ok(())
}

pub(super) async fn capture_native(runtime: &Databases, source: &Value, doc: &Value) -> Result<(), Error> {
    capture_to(runtime, source, &runtime.directory(doc)?).await
}

pub(super) async fn capture_to(runtime: &Databases, source: &Value, directory: &Path) -> Result<(), Error> {
    if mysql::engine(source) { return mysql::backups::capture(runtime,source,directory).await; }
    let archive = directory.join("backup");
    if archive.exists() {
        verify(runtime,&archive).await?;
        return Ok(());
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
            .arg(native_port(&source)?.to_string())
            .arg("--pgdata")
            .arg(&staging)
            .env("PGCONNECT_TIMEOUT", "2")
            .current_dir(runtime.directory(&source)?.join("pgdata")),
    )
    .await?;
    verify(runtime,&staging).await?;
    fs::rename(&staging, &archive).map_err(runtime_error)?;
    fs::File::open(&directory)
        .and_then(|f| f.sync_all())
        .map_err(runtime_error)?;
    Ok(())
}

pub(super) fn remove(store: &Store, runtime: &Databases, ctx: &Context, doc: &Value) -> Result<(), Error> {
    let cluster = doc.get("DBClusterSnapshotIdentifier").is_some();
    let directory = runtime.directory(doc)?;
    if directory.exists() {
        fs::remove_dir_all(directory).map_err(runtime_error)?;
    }
    store.lock()?.execute(
        "DELETE FROM rds_resources WHERE account=?1 AND region=?2 AND kind=?3 AND name=?4",
        params![
            ctx.account,
            ctx.region,
            if cluster {
                "cluster-snapshot"
            } else {
                "snapshot"
            },
            required(
                doc,
                if cluster {
                    "DBClusterSnapshotIdentifier"
                } else {
                    "DBSnapshotIdentifier"
                }
            )?
        ],
    )?;
    Ok(())
}

pub(super) fn guard_source(db: &Connection, ctx: &Context, source: &Value) -> Result<(), Error> {
    let cluster = source.get("DBClusterArn").is_some();
    if cluster && list(db, ctx, "cluster-group-snapshot")?.iter().any(|group| {
        group["Status"] == "creating" && group["Local"]["Members"].as_array().is_some_and(|members|
            members.iter().any(|member| member["Local"]["SourceId"] == source["Local"]["Id"]))
    }) {
        return Err(Error::new("InvalidDBClusterStateFault", "A group snapshot is still capturing this cluster"));
    }
    if list(
        db,
        ctx,
        if cluster {
            "cluster-snapshot"
        } else {
            "snapshot"
        },
    )?
    .iter()
    .any(|v| v["Status"] == "creating" && v["Local"]["SourceId"] == source["Local"]["Id"])
    {
        return Err(Error::new(
            if cluster {
                "InvalidDBClusterStateFault"
            } else {
                "InvalidDBInstanceState"
            },
            "A snapshot is still capturing this instance",
        ));
    }
    Ok(())
}

pub(super) async fn recover(store: &Store, runtime: &Databases) -> Result<(), Error> {
    let rows = {
        let db = store.lock()?;
        let mut statement =
            db.prepare("SELECT account,region,document FROM rds_resources WHERE kind IN ('snapshot','cluster-snapshot')")?;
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
            && !list(
                &*store.lock()?,
                &ctx,
                if doc.get("DBClusterSnapshotIdentifier").is_some() {
                    "cluster"
                } else {
                    "db"
                },
            )?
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
    let (owner,snapshot) = crate::rds::snapshots::readable(db,ctx,name,"snapshot")?;
    reject_encrypted_shared(ctx,&owner,&snapshot)?;
    if snapshot["Status"] != "available" {
        return Err(Error::new(
            "InvalidDBSnapshotState",
            "Snapshot must be available",
        ));
    }
    if !mysql::engine(&snapshot) && (snapshot["Engine"] != "postgres"
        || !text(&snapshot, "EngineVersion").is_some_and(|v| v.starts_with("16.") || v.starts_with("17.") || v.starts_with("18.")))
    {
        return Err(Error::unsupported(
            "Only native PostgreSQL 16, 17 or 18 snapshots can be restored",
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
        .directory(&json!({"Local":{"Id":id},"StorageEncrypted":document["Local"]["RestoreSnapshotEncrypted"]}))?
        .join("backup");
    verify(runtime,&archive).await?;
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
    verify(runtime,&staging).await?;
    fs::remove_file(staging.join("backup_manifest")).map_err(runtime_error)?;
    history::prepare_restore(runtime, document, &staging)?;
    fs::File::open(&staging)
        .and_then(|f| f.sync_all())
        .map_err(runtime_error)?;
    fs::rename(&staging, &data).map_err(runtime_error)?;
    fs::File::open(&directory)
        .and_then(|f| f.sync_all())
        .map_err(runtime_error)?;
    Ok(())
}

pub(super) fn copy_backup(source: &Path, target: &Path) -> Result<(), Error> {
    copy_tree(source, target, false)
}

fn copy_tree(source: &Path, target: &Path, immutable: bool) -> Result<(), Error> {
    private_directory(target).map_err(runtime_error)?;
    for entry in fs::read_dir(source).map_err(runtime_error)? {
        let entry = entry.map_err(runtime_error)?;
        let kind = entry.file_type().map_err(runtime_error)?;
        let destination = target.join(entry.file_name());
        if kind.is_dir() {
            copy_tree(&entry.path(), &destination, immutable)?;
        } else if kind.is_file() {
            // History and automated snapshots are immutable. Restores and user
            // copies must always own their bytes.
            if immutable && fs::hard_link(entry.path(), &destination).is_ok() {
                continue;
            }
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

pub(super) async fn verify(runtime: &Databases, archive: &Path) -> Result<(), Error> {
    if archive.join(".aws-emulated-client.cnf").exists() {
        let archive = archive.to_owned();
        tokio::task::spawn_blocking(move ||mysql::backups::verify(&archive)).await.map_err(runtime_error)?
    }
    else { output(runtime.command("pg_verifybackup").arg(archive)).await.map(|_| ()) }
}

/// Encrypted cross-account copies require KMS grants and re-encryption not provided by the native backup runtime.
pub(super) fn reject_encrypted_shared(
    ctx: &Context,
    owner: &Context,
    doc: &Value,
) -> Result<(), Error> {
    if ctx.account != owner.account && (doc["Encrypted"] == true || doc["StorageEncrypted"] == true)
    {
        return Err(Error::unsupported(
            "Cross-account encrypted snapshot restore and copy",
        ));
    }
    Ok(())
}

/// Physical backups are compatible across patch releases, but native major migrations require a real upgrader.
pub(super) async fn modify(
    store: &Store,
    runtime: &Databases,
    ctx: &Context,
    input: &Value,
) -> Result<Value, Error> {
    for key in input
        .as_object()
        .ok_or_else(|| invalid("Expected Query fields"))?
        .keys()
    {
        if !matches!(
            key.as_str(),
            "Action" | "Version" | "DBSnapshotIdentifier" | "EngineVersion"
        ) {
            return Err(Error::unsupported(&format!("ModifyDBSnapshot {key}")));
        }
    }
    let name = snapshot_identifier(ctx, required(input, "DBSnapshotIdentifier")?, "snapshot")?;
    let previous = load(&*store.lock()?, ctx, "snapshot", &name)?;
    let engine = required(&previous, "Engine")?;
    if !matches!(engine, "postgres" | "mysql") {
        return Err(Error::unsupported("Snapshot engine modification"));
    }
    let installed = runtime.version_for(engine).await?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let mut doc = load(&tx, ctx, "snapshot", &name)?;
    if doc["Local"]["Id"] != previous["Local"]["Id"] {
        return Err(Error::new("InvalidDBSnapshotState", "Snapshot changed during version validation"));
    }
    if doc["Status"] != "available" || doc["SnapshotType"] != "manual" {
        return Err(Error::new(
            "InvalidDBSnapshotState",
            "Only available manual snapshots can be modified",
        ));
    }
    if doc["Local"]["RestoreAttributes"]
        .as_array()
        .is_some_and(|v| !v.is_empty())
    {
        return Err(Error::new(
            "InvalidDBSnapshotState",
            "Shared snapshots cannot be modified",
        ));
    }
    let target = text(input, "EngineVersion").unwrap_or(&installed);
    if target != installed {
        return Err(Error::unsupported(
            "Snapshot upgrades require the requested native engine version to be installed",
        ));
    }
    let current = required(&doc, "EngineVersion")?;
    let parse = |value: &str| {
        value
            .split('.')
            .map(str::parse::<u32>)
            .collect::<Result<Vec<_>, _>>()
    };
    let old = parse(current).map_err(|_| invalid("Invalid snapshot engine version"))?;
    let new = parse(target).map_err(|_| invalid("Invalid target engine version"))?;
    let branch = if engine == "mysql" { 2 } else { 1 };
    if old.len() < branch || new.len() < branch || old[..branch] != new[..branch] {
        return Err(Error::unsupported(
            "Native snapshot major or MySQL release-branch upgrades",
        ));
    }
    if new < old {
        return Err(invalid("Snapshot engine version cannot be downgraded"));
    }
    if current == target {
        return Ok(json!({"DBSnapshot":public(doc)}));
    }
    doc["Status"] = json!("modifying");
    doc["Local"]["TargetEngineVersion"] = json!(target);
    save(&tx, ctx, "snapshot", &name, &doc)?;
    tx.commit()?;
    Ok(json!({"DBSnapshot":public(doc)}))
}

async fn finish_modification(
    store: &Store,
    runtime: &Databases,
    ctx: &Context,
    doc: &mut Value,
) -> Result<(), Error> {
    let result = async {
        let target = required(&doc["Local"], "TargetEngineVersion")?;
        if runtime.version_for(required(doc, "Engine")?).await? != target {
            return Err(Error::unsupported(
                "Snapshot upgrade runtime version changed",
            ));
        }
        verify(runtime, &runtime.directory(doc)?.join("backup")).await
    }
    .await;
    let db = store.lock()?;
    let name = required(doc,"DBSnapshotIdentifier")?.to_owned();
    let mut latest = load(&db,ctx,"snapshot",&name)?;
    if result.is_ok() {
        latest["EngineVersion"] = doc["Local"]["TargetEngineVersion"].clone();
    }
    latest["Status"] = json!(if result.is_ok() { "available" } else { "failed" });
    latest["Local"].as_object_mut().unwrap().remove("TargetEngineVersion");
    save(&db,ctx,"snapshot",&name,&latest)?;
    *doc=latest;
    result
}
