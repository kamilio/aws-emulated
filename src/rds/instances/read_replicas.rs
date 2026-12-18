//! Independent native database replicas and recoverable promotion.
use super::*;

// RDS returns plain identifiers locally and full ARNs across regions.
pub(super) fn link(ctx: &Context, value: &str) -> Result<(Context, String), Error> {
    if value.starts_with("arn:") && value.split(':').nth(3) != Some(ctx.region.as_str()) {
        return backup_replication::source_context(ctx, value);
    }
    Ok((ctx.clone(), instance_name(ctx, value)?))
}

pub(super) fn terminated(doc: &Value) -> bool {
    doc["StatusInfos"][0]["Status"] == "terminated"
}

pub(super) fn is_replica(doc: &Value) -> bool {
    doc.get("ReadReplicaSourceDBInstanceIdentifier").is_some()
}
pub(super) fn has_replicas(doc: &Value) -> bool {
    doc["ReadReplicaDBInstanceIdentifiers"]
        .as_array()
        .is_some_and(|ids| !ids.is_empty())
}
// A PostgreSQL standby cannot replay WAL from a source with a higher limit.
// Validate before stopping either server so the user can reboot readers first.
pub(super) fn validate_connections(db: &Connection, ctx: &Context, doc: &Value) -> Result<(), Error> {
    if mysql::engine(doc) {
        return Ok(());
    }
    let limit = |instance: &Value| {
        required(&instance["Local"]["Parameters"]["max_connections"], "ParameterValue")?
            .parse::<u32>().map_err(runtime_error)
    };
    let check = |source: &Value, reader: &Value| {
        if limit(reader)? < limit(source)? {
            return Err(Error::new("InvalidDBInstanceState", "Read replica max_connections must be at least the source value"));
        }
        Ok(())
    };
    if is_replica(doc) && !terminated(doc) {
        let (region, name) = link(ctx, required(doc, "ReadReplicaSourceDBInstanceIdentifier")?)?;
        check(&load(db, &region, "db", &name)?, doc)?;
    }
    if let Some(readers) = doc["ReadReplicaDBInstanceIdentifiers"].as_array() {
        for reader in readers.iter().filter_map(Value::as_str) {
            let (region, name) = link(ctx, reader)?;
            check(doc, &load(db, &region, "db", &name)?)?;
        }
    }
    Ok(())
}

fn slot(doc: &Value) -> Result<String, Error> {
    Ok(format!(
        "reader_{}",
        uuid::Uuid::parse_str(required(&doc["Local"], "Id")?)
            .map_err(runtime_error)?
            .simple()
    ))
}

// Follow current links, since promoting an intermediate reader shortens the chain.
pub(super) fn ancestry(
    db: &Connection,
    ctx: &Context,
    doc: &Value,
) -> Result<(usize, Option<Value>), Error> {
    let mut region = ctx.clone();
    let mut root = None;
    let mut depth = 0;
    loop {
        let current = root.as_ref().unwrap_or(doc);
        let Some(name) = text(current, "ReadReplicaSourceDBInstanceIdentifier") else {
            return Ok((depth, root));
        };
        if terminated(current) {
            return Ok((depth, root));
        }
        let (owner, id) = link(&region, name)?;
        let source = load(db, &owner, "db", &id)?;
        region = owner;
        if depth == 3 || source["Local"]["Id"] != current["Local"]["StandbySource"] {
            return Err(Error::new("InvalidDBInstanceState", "Invalid read replica chain"));
        }
        root = Some(source);
        depth += 1;
    }
}

pub(super) async fn create_replica(
    store: &Store,
    runtime: &Databases,
    ctx: &Context,
    input: &Value,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    let mut live = runtime.children.lock().await;
    blue_green::guarded(store,ctx,"CreateDBInstanceReadReplica",input)?;
    let (source_ctx, source_name) = link(ctx, required(input, "SourceDBInstanceIdentifier")?)?;
    let remote = source_ctx.region != ctx.region;
    let mut source = load(&*store.lock()?, &source_ctx, "db", &source_name)?;
    if !matches!(text(&source, "Engine"), Some("postgres" | "mysql"))
        || source["Engine"] == "postgres" && runtime.pglite.is_some()
    {
        return Err(Error::unsupported(
            "Instance read replicas require native PostgreSQL or MySQL; Aurora instance sources are not supported",
        ));
    }
    if source["Local"]["Options"].as_array().is_some_and(|v|!v.is_empty()) { return Err(Error::unsupported("Read replicas of an instance with native engine options")); }
    if source["StorageEncrypted"] == true {
        return Err(Error::unsupported("Encrypted instance read replicas"));
    }
    if terminated(&source)
        || source["DBInstanceStatus"] != "available"
        || source["BackupRetentionPeriod"].as_u64().unwrap_or(0) == 0
    {
        return Err(Error::new(
            "InvalidDBInstanceState",
            "Read replica source must be available with automated backups enabled",
        ));
    }
    for key in input
        .as_object()
        .ok_or_else(|| invalid("Expected Query fields"))?
        .keys()
    {
        if !matches!(
            key.split('.').next().unwrap(),
            "Action"
                | "Version"
                | "DBInstanceIdentifier"
                | "SourceDBInstanceIdentifier"
                | "DBInstanceClass"
                | "AvailabilityZone"
                | "Port"
                | "MultiAZ"
                | "AutoMinorVersionUpgrade"
                | "DBParameterGroupName"
                | "PubliclyAccessible"
                | "Tags"
                | "DBSubnetGroupName"
                | "VpcSecurityGroupIds"
                | "StorageType"
                | "CopyTagsToSnapshot"
                | "DeletionProtection"
                | "NetworkType"
                | "MaxAllocatedStorage"
                | "AllocatedStorage"
        ) {
            return Err(Error::unsupported(&format!(
                "CreateDBInstanceReadReplica {key}"
            )));
        }
    }
    if clusters::boolean(input, "MultiAZ", false)? {
        return Err(Error::unsupported("Multi-AZ read replicas"));
    }
    if source["ReadReplicaDBInstanceIdentifiers"]
        .as_array()
        .map_or(0, Vec::len)
        >= 15
    {
        return Err(Error::new(
            "InstanceQuotaExceeded",
            "At most fifteen native read replicas per source are supported",
        ));
    }
    let group = required(&source["DBParameterGroups"][0], "DBParameterGroupName")?;
    if !remote && text(input, "DBParameterGroupName").is_some_and(|name| !name.eq_ignore_ascii_case(group)) {
        return Err(Error::unsupported(
            "Read replica parameter groups differing from the source",
        ));
    }
    let mut fields = input.clone();
    fields
        .as_object_mut()
        .unwrap()
        .remove("SourceDBInstanceIdentifier");
    fields["Engine"] = source["Engine"].clone();
    fields["DBInstanceClass"] =
        json!(text(input, "DBInstanceClass").unwrap_or(required(&source, "DBInstanceClass")?));
    // Parameter groups and network resources belong to the destination region.
    if !remote {
        fields["DBParameterGroupName"] = json!(group);
    }
    fields["BackupRetentionPeriod"] = json!("0");
    fields["StorageType"] =
        json!(text(input, "StorageType").unwrap_or(required(&source, "StorageType")?));
    fields["AllocatedStorage"] = json!(
        text(input, "AllocatedStorage")
            .map(str::to_owned)
            .unwrap_or_else(|| source["AllocatedStorage"].to_string())
    );
    if !remote
        && !fields["DBSubnetGroupName"].is_string()
        && let Some(name) = source["DBSubnetGroup"]["DBSubnetGroupName"].as_str()
    {
        fields["DBSubnetGroupName"] = json!(name);
    }
    if !remote
        && !input
            .as_object()
            .unwrap()
            .keys()
            .any(|k| k.starts_with("VpcSecurityGroupIds."))
    {
        for (i, group) in source["VpcSecurityGroups"]
            .as_array()
            .into_iter()
            .flatten()
            .enumerate()
        {
            fields[format!("VpcSecurityGroupIds.VpcSecurityGroupId.{}", i + 1)] =
                group["VpcSecurityGroupId"].clone();
        }
    }
    #[cfg(feature = "discovery")]
    let prepared = network::prepare(store, ctx, "CreateDBInstance", &fields, services).await?;
    #[cfg(not(feature = "discovery"))]
    let prepared: Option<network::Prepared> = None;
    let mut doc = {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let current = load(&tx, &source_ctx, "db", &source_name)?;
        if current["Local"]["Id"] != source["Local"]["Id"] {
            return Err(Error::new(
                "InvalidDBInstanceState",
                "Source changed while validating the replica",
            ));
        }
        if ancestry(&tx, &source_ctx, &current)?.0 >= 3 {
            return Err(Error::new(
                "InvalidDBInstanceState",
                "RDS supports up to three cascading read replicas",
            ));
        }
        source = current;
        let mut doc = super::create(
            &tx,
            runtime,
            ctx,
            &fields,
            required(&source, "EngineVersion")?,
            None,
            prepared.as_ref(),
            false,
            Some(&source),
        )?;
        if doc["AllocatedStorage"].as_u64() < source["AllocatedStorage"].as_u64() {
            return Err(invalid(
                "Read replica storage cannot be smaller than its source",
            ));
        }
        doc["ReadReplicaSourceDBInstanceIdentifier"] = if remote {
            source["DBInstanceArn"].clone()
        } else {
            json!(source_name)
        };
        doc["StatusInfos"] = json!([{"StatusType":"read replication","Status":"replicating","Normal":true}]);
        doc["Local"]["StandbySource"] = source["Local"]["Id"].clone();
        if !remote {
            doc["Local"]["Parameters"] = source["Local"]["Parameters"].clone();
        }
        source["ReadReplicaDBInstanceIdentifiers"]
            .as_array_mut()
            .unwrap()
            .push(doc[if remote { "DBInstanceArn" } else { "DBInstanceIdentifier" }].clone());
        save(&tx, &source_ctx, "db", &source_name, &source)?;
        save(
            &tx,
            ctx,
            "db",
            required(&doc, "DBInstanceIdentifier")?,
            &doc,
        )?;
        tx.commit()?;
        doc
    };
    if let Err(error) = start(runtime, store, ctx, &mut live, &mut doc).await {
        let _ = multi_az::fence(runtime, &mut live, &doc).await;
        let _ = members::stop(
            runtime,
            &format!("{}:endpoint", required(&doc["Local"], "Id")?),
        )
        .await;
        runtime.remove(&doc).await?;
        delete_instance(store, ctx, &doc)?;
        cleanup_source(runtime, store, &source_ctx, &source_name).await?;
        return Err(error);
    }
    Ok(json!({"DBInstance":public(doc)}))
}

async fn start(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    live: &mut HashMap<String, Child>,
    doc: &mut Value,
) -> Result<(), Error> {
    if terminated(doc) {
        return runtime.start(live, doc).await;
    }
    let (owner, name) = link(ctx, required(doc, "ReadReplicaSourceDBInstanceIdentifier")?)?;
    let source = load(&*store.lock()?, &owner, "db", &name)?;
    if source["Local"]["Id"] != doc["Local"]["StandbySource"] {
        return Err(Error::new(
            "InvalidDBInstanceState",
            "Replica source has been replaced",
        ));
    }
    if mysql::engine(doc) {
        mysql::replicas::start(runtime, live, &source, doc).await?;
    } else {
        readers::start_reader(runtime, live, &source, doc).await?;
    }
    runtime.start(live, doc).await?;
    doc["DBInstanceStatus"] = json!("available");
    doc["Local"]["Initialized"] = json!(true);
    save_database(store, ctx, doc)
}

// Record cleanup with the catalog change so a stopped source cannot leak WAL slots.
pub(super) fn detach(db: &Connection, ctx: &Context, doc: &Value) -> Result<(), Error> {
    let Some(name) = text(doc, "ReadReplicaSourceDBInstanceIdentifier") else {
        return Ok(());
    };
    let (owner, id) = link(ctx, name)?;
    let key = if owner.region == ctx.region { "DBInstanceIdentifier" } else { "DBInstanceArn" };
    let (ctx, name) = (&owner, id.as_str());
    let mut source = match load(db, ctx, "db", name) {
        Ok(source) => source,
        Err(error) if error.status == StatusCode::NOT_FOUND => return Ok(()),
        Err(error) => return Err(error),
    };
    if source["Local"]["Id"] != doc["Local"]["StandbySource"] {
        return Ok(());
    }
    source["ReadReplicaDBInstanceIdentifiers"]
        .as_array_mut()
        .unwrap()
        .retain(|name| *name != doc[key]);
    if mysql::engine(doc) {
        return save(db, ctx, "db", name, &source);
    }
    if !source["Local"]["ReplicaSlotsToDrop"].is_array() {
        source["Local"]["ReplicaSlotsToDrop"] = json!([]);
    }
    let slots = source["Local"]["ReplicaSlotsToDrop"]
        .as_array_mut()
        .unwrap();
    let slot = json!(slot(doc)?);
    if !slots.contains(&slot) {
        slots.push(slot);
    }
    save(db, ctx, "db", name, &source)
}
pub(super) async fn cleanup_source(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    name: &str,
) -> Result<(), Error> {
    let (owner, id) = link(ctx, name)?;
    let (ctx, name) = (&owner, id.as_str());
    let mut source = match load(&*store.lock()?, ctx, "db", name) {
        Ok(source) => source,
        Err(error) if error.status == StatusCode::NOT_FOUND => return Ok(()),
        Err(error) => return Err(error),
    };
    let slots = source["Local"]["ReplicaSlotsToDrop"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    if slots.is_empty() {
        return Ok(());
    }
    let mut removed = Vec::new();
    for slot in slots {
        let sql = format!(
            "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name={} AND NOT active; SELECT count(*) FROM pg_replication_slots WHERE slot_name={};",
            quote(slot.as_str().unwrap()),
            quote(slot.as_str().unwrap())
        );
        match tokio::time::timeout(Duration::from_millis(500), runtime.admin_sql(&source, &sql))
            .await
        {
            Err(_) => return Ok(()),
            Ok(result) => match result {
                Ok(result) if result.trim() == "0" => removed.push(slot),
                Ok(_) => {}
                Err(_) => return Ok(()), // Persisted cleanup retries when the native source is available.
            },
        }
    }
    if !removed.is_empty() {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let current = load(&tx, ctx, "db", name)?;
        if current["Local"]["Id"] != source["Local"]["Id"] {
            return Ok(());
        }
        source = current;
        source["Local"]["ReplicaSlotsToDrop"]
            .as_array_mut()
            .unwrap()
            .retain(|slot| !removed.contains(slot));
        if source["Local"]["ReplicaSlotsToDrop"]
            .as_array()
            .unwrap()
            .is_empty()
        {
            source["Local"]
                .as_object_mut()
                .unwrap()
                .remove("ReplicaSlotsToDrop");
        }
        save(&tx, ctx, "db", name, &source)?;
        tx.commit()?;
    }
    Ok(())
}

pub(super) async fn promote(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    live: &mut HashMap<String, Child>,
    doc: &mut Value,
    input: &Value,
) -> Result<(), Error> {
    if !is_replica(doc) {
        return Err(Error::new(
            "InvalidDBInstanceState",
            "DB instance is not a read replica",
        ));
    }
    if doc["DBInstanceStatus"] != "available" && doc["DBInstanceStatus"] != "failed" {
        return Err(Error::new(
            "InvalidDBInstanceState",
            "Read replica must be available before promotion",
        ));
    }
    for key in input.as_object().unwrap().keys() {
        if !matches!(
            key.as_str(),
            "Action"
                | "Version"
                | "DBInstanceIdentifier"
                | "BackupRetentionPeriod"
                | "PreferredBackupWindow"
        ) {
            return Err(Error::unsupported(&format!("PromoteReadReplica {key}")));
        }
    }
    if let Some(window) = text(input, "PreferredBackupWindow") {
        maintenance::windows::validate(window, required(doc, "PreferredMaintenanceWindow")?)?;
    }
    let retention = crate::rds::backups::retention(
        input,
        doc["BackupRetentionPeriod"].as_u64().unwrap_or(0).max(1),
    )?;
    if retention == 0 && has_replicas(doc) {
        return Err(Error::new("InvalidDBInstanceState", "A source with read replicas requires automated backups"));
    }
    doc["Local"]["Promotion"] = json!({"BackupRetentionPeriod":retention,"PreferredBackupWindow":text(input,"PreferredBackupWindow").map(Value::from).unwrap_or_else(||doc["PreferredBackupWindow"].clone())});
    doc["DBInstanceStatus"] = json!("modifying");
    save_database(store, ctx, doc)?;
    finish_promotion(runtime, store, ctx, live, doc, true).await
}
async fn finish_promotion(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    live: &mut HashMap<String, Child>,
    doc: &mut Value,
    wait: bool,
) -> Result<(), Error> {
    runtime.start(live, doc).await?;
    let source_name = required(doc, "ReadReplicaSourceDBInstanceIdentifier")?.to_owned();
    if mysql::engine(doc) {
        mysql::replicas::promote(runtime, store, ctx, live, doc, wait).await?;
    } else {
        if runtime
            .admin_sql(doc, "SELECT pg_is_in_recovery()")
            .await?
            .trim()
            == "t"
        {
            let source = {
                let db = store.lock()?;
                let (owner, name) = link(ctx, &source_name)?;
                load(&db, &owner, "db", &name)
            };
            if let Ok(source) = source {
                if matches!(
                    text(&source, "DBInstanceStatus"),
                    Some("available" | "deleting")
                ) && source["Local"]["Id"] == doc["Local"]["StandbySource"]
                {
                    let running = live
                        .get_mut(required(&source["Local"], "Id")?)
                        .is_some_and(|child| child.try_wait().is_ok_and(|exit| exit.is_none()));
                    if running {
                        if wait {
                            readers::catch_up_reader(runtime, &source, doc).await?;
                        } else {
                            let lsn = runtime
                                .admin_sql(&source, readers::REPLAY_TARGET)
                                .await?;
                            if runtime
                                .admin_sql(
                                    doc,
                                    &format!(
                                        "SELECT pg_last_wal_replay_lsn()>={}::pg_lsn",
                                        quote(lsn.trim())
                                    ),
                                )
                                .await?
                                .trim()
                                != "t"
                            {
                                return Err(Error::new(
                                    "InvalidDBInstanceState",
                                    "Read replica promotion is waiting for WAL replay",
                                ));
                            }
                        }
                    }
                }
            }
            if runtime
                .admin_sql(
                    doc,
                    if wait {
                        "SELECT pg_promote(true,10)"
                    } else {
                        "SELECT pg_promote(false,10)"
                    },
                )
                .await?
                .trim()
                != "t"
            {
                return Err(runtime_error("PostgreSQL read replica promotion timed out"));
            }
            if !wait
                && runtime
                    .admin_sql(doc, "SELECT pg_is_in_recovery()")
                    .await?
                    .trim()
                    == "t"
            {
                return Err(Error::new(
                    "InvalidDBInstanceState",
                    "Read replica promotion is still in progress",
                ));
            }
        }
        readers::clear_recovery_configuration(&runtime.directory(doc)?.join("pgdata"))?;
    }
    let original = doc.clone();
    doc["BackupRetentionPeriod"] = doc["Local"]["Promotion"]["BackupRetentionPeriod"].clone();
    doc["PreferredBackupWindow"] = doc["Local"]["Promotion"]["PreferredBackupWindow"].clone();
    doc.as_object_mut()
        .unwrap()
        .remove("ReadReplicaSourceDBInstanceIdentifier");
    doc["Local"]
        .as_object_mut()
        .unwrap()
        .remove("StandbySource");
    if terminated(doc) {
        history::resume(doc);
    }
    doc.as_object_mut().unwrap().remove("StatusInfos");
    doc["Local"].as_object_mut().unwrap().remove("Promotion");
    runtime.reload(doc).await?;
    doc["DBInstanceStatus"] = json!("available");
    doc["Local"]["Initialized"] = json!(true);
    {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        detach(&tx, ctx, &original)?;
        save(&tx, ctx, "db", required(doc, "DBInstanceIdentifier")?, doc)?;
        tx.commit()?;
    }
    cleanup_source(runtime, store, ctx, &source_name).await?;
    history::maintain(runtime, store, ctx, doc).await
}

// Physical slots are local to the old primary. Reserve WAL on the standby
// before promotion and the base backup that rebuilds the Multi-AZ pair.
pub(super) async fn restore_slots(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    source: &Value,
    standby: &Value,
) -> Result<(), Error> {
    let mut slots = Vec::new();
    for reference in source["ReadReplicaDBInstanceIdentifiers"].as_array().unwrap() {
        let (owner, name) = link(ctx, reference.as_str().unwrap())?;
        let reader = load(&*store.lock()?, &owner, "db", &name)?;
        if reader["Local"]["StandbySource"] != source["Local"]["Id"] {
            return Err(Error::new("InvalidDBInstanceState", "Replica source changed"));
        }
        slots.push(quote(&slot(&reader)?));
    }
    // A retry after an interrupted promotion can find slots already reserved.
    runtime.admin_sql(standby, &format!(
        "SELECT pg_create_physical_replication_slot(id, true)
         FROM unnest(ARRAY[{}]::name[]) AS replicas(id)
         WHERE NOT EXISTS (SELECT FROM pg_replication_slots WHERE slot_name = id)",
        slots.join(",")
    )).await?;
    Ok(())
}

pub(super) async fn promote_all(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    live: &mut HashMap<String, Child>,
    source: &mut Value,
) -> Result<(), Error> {
    for name in source["ReadReplicaDBInstanceIdentifiers"]
        .as_array()
        .cloned()
        .unwrap_or_default()
    {
        let (owner, id) = link(ctx, name.as_str().unwrap())?;
        let mut replica = load(&*store.lock()?, &owner, "db", &id)?;
        if replica["Local"]["StandbySource"] != source["Local"]["Id"] {
            return Err(Error::new("InvalidDBInstanceState", "Replica source changed"));
        }
        if replica["Local"].get("Promotion").is_some() {
            finish_promotion(runtime, store, &owner, live, &mut replica, true).await?;
        } else if owner.region != ctx.region && !mysql::engine(&replica) {
            // PostgreSQL keeps remote readers in recovery until explicit promotion.
            if terminated(&replica) {
                continue;
            }
            runtime.start(live, &replica).await?;
            history::checkpoint(runtime, store, &owner, &mut replica).await?;
            history::pause(&mut replica);
            readers::catch_up_reader(runtime, source, &replica).await?;
            readers::clear_recovery_configuration(&runtime.directory(&replica)?.join("pgdata"))?;
            runtime.reload(&replica).await?;
            replica["StatusInfos"] = json!([{"StatusType":"read replication","Status":"terminated","Normal":false}]);
            save_database(store, &owner, &replica)?;
        } else {
            promote(runtime, store, &owner, live, &mut replica, &json!({})).await?;
        }
    }
    *source = load(
        &*store.lock()?,
        ctx,
        "db",
        required(source, "DBInstanceIdentifier")?,
    )?;
    Ok(())
}

pub(super) async fn recover(
    runtime: &Databases,
    store: &Store,
    live: &mut HashMap<String, Child>,
    startup: bool,
) -> Result<(), Error> {
    let rows = {
        let db = store.lock()?;
        let mut statement=db.prepare("SELECT account,region,document FROM rds_resources WHERE kind='db' AND (json_extract(document,'$.ReadReplicaSourceDBInstanceIdentifier') IS NOT NULL OR json_extract(document,'$.Local.ReplicaSlotsToDrop') IS NOT NULL)")?;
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
    let mut ordered = Vec::with_capacity(rows.len());
    for (account, region, raw) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let doc: Value = serde_json::from_str(&raw)?;
        let level = if startup {
            // Missing parents are handled per instance by start(), not a boot failure.
            match ancestry(&*store.lock()?, &ctx, &doc) {
                Err(error) if error.status == StatusCode::NOT_FOUND => 3,
                result => result?.0,
            }
        } else {
            0
        };
        ordered.push((level, ctx, doc));
    }
    // A child needs a running source before it can wait for replay.
    ordered.sort_by_key(|row| row.0);
    for (_, ctx, mut doc) in ordered {
        if doc["Local"].get("Promotion").is_some() {
            if let Err(error) = finish_promotion(runtime, store, &ctx, live, &mut doc, false).await
            {
                tracing::warn!(%error,"Read replica promotion will retry");
            }
        } else if is_replica(&doc)
            && (startup || doc["DBInstanceStatus"] == "creating")
            && doc["DBInstanceStatus"] != "deleting"
        {
            if let Err(error) = start(runtime, store, &ctx, live, &mut doc).await {
                doc["DBInstanceStatus"] = json!("failed");
                save_database(store, &ctx, &doc)?;
                tracing::warn!(%error,"Native read replica recovery failed");
            }
        }
        if doc["Local"].get("ReplicaSlotsToDrop").is_some() {
            cleanup_source(
                runtime,
                store,
                &ctx,
                required(&doc, "DBInstanceIdentifier")?,
            )
            .await?;
        }
    }
    Ok(())
}
