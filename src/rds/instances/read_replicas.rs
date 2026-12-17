//! Independent native database replicas and recoverable promotion.
use super::*;

pub(super) fn is_replica(doc: &Value) -> bool {
    doc.get("ReadReplicaSourceDBInstanceIdentifier").is_some()
}
pub(super) fn has_replicas(doc: &Value) -> bool {
    doc["ReadReplicaDBInstanceIdentifiers"]
        .as_array()
        .is_some_and(|ids| !ids.is_empty())
}
fn slot(doc: &Value) -> Result<String, Error> {
    Ok(format!(
        "reader_{}",
        uuid::Uuid::parse_str(required(&doc["Local"], "Id")?)
            .map_err(runtime_error)?
            .simple()
    ))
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
    let source_name = instance_name(ctx, required(input, "SourceDBInstanceIdentifier")?)?;
    let mut source = load(&*store.lock()?, ctx, "db", &source_name)?;
    if !matches!(text(&source, "Engine"), Some("postgres" | "mysql"))
        || source["Engine"] == "postgres" && runtime.pglite.is_some()
    {
        return Err(Error::unsupported(
            "Instance read replicas require native PostgreSQL or MySQL; Aurora instance sources are not supported",
        ));
    }
    if source["Local"]["Options"].as_array().is_some_and(|v|!v.is_empty()) { return Err(Error::unsupported("Read replicas of an instance with native engine options")); }
    if is_replica(&source) || source["MultiAZ"] == true || source["StorageEncrypted"] == true {
        return Err(Error::unsupported(
            "Cascading replicas, Multi-AZ sources and encrypted instance read replicas",
        ));
    }
    if source["DBInstanceStatus"] != "available"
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
    if text(input, "DBParameterGroupName").is_some_and(|name| !name.eq_ignore_ascii_case(group)) {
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
    fields["DBParameterGroupName"] = json!(group);
    fields["BackupRetentionPeriod"] = json!("0");
    fields["StorageType"] =
        json!(text(input, "StorageType").unwrap_or(required(&source, "StorageType")?));
    fields["AllocatedStorage"] = json!(
        text(input, "AllocatedStorage")
            .map(str::to_owned)
            .unwrap_or_else(|| source["AllocatedStorage"].to_string())
    );
    if !fields["DBSubnetGroupName"].is_string()
        && let Some(name) = source["DBSubnetGroup"]["DBSubnetGroupName"].as_str()
    {
        fields["DBSubnetGroupName"] = json!(name);
    }
    if !input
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
        let current = load(&tx, ctx, "db", &source_name)?;
        if current["Local"]["Id"] != source["Local"]["Id"] {
            return Err(Error::new(
                "InvalidDBInstanceState",
                "Source changed while validating the replica",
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
        doc["ReadReplicaSourceDBInstanceIdentifier"] = json!(source_name);
        doc["Local"]["StandbySource"] = source["Local"]["Id"].clone();
        doc["Local"]["Parameters"] = source["Local"]["Parameters"].clone();
        source["ReadReplicaDBInstanceIdentifiers"]
            .as_array_mut()
            .unwrap()
            .push(doc["DBInstanceIdentifier"].clone());
        save(&tx, ctx, "db", &source_name, &source)?;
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
        cleanup_source(runtime, store, ctx, &source_name).await?;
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
    let source = load(
        &*store.lock()?,
        ctx,
        "db",
        required(doc, "ReadReplicaSourceDBInstanceIdentifier")?,
    )?;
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
        .retain(|name| *name != doc["DBInstanceIdentifier"]);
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

fn validate_promotion_backup_window(window: &str, maintenance: &str) -> Result<(), Error> {
    fn minute(value: &str) -> Option<u32> {
        let bytes = value.as_bytes();
        if bytes.len() != 5 || bytes[2] != b':'
            || ![bytes[0], bytes[1], bytes[3], bytes[4]].iter().all(u8::is_ascii_digit)
        {
            return None;
        }
        let hour = value[..2].parse::<u32>().ok()?;
        let minute = value[3..].parse::<u32>().ok()?;
        (hour < 24 && minute < 60).then_some(hour * 60 + minute)
    }
    fn weekly_minute(value: &str) -> Option<u32> {
        let (day, time) = value.split_once(':')?;
        let day = ["mon", "tue", "wed", "thu", "fri", "sat", "sun"]
            .iter().position(|candidate| *candidate == day)?;
        Some(day as u32 * 1440 + minute(time)?)
    }
    let (start, end) = window.split_once('-')
        .and_then(|(start, end)| Some((minute(start)?, minute(end)?)))
        .ok_or_else(|| invalid("PreferredBackupWindow must use hh24:mi-hh24:mi"))?;
    let duration = (end + 1440 - start) % 1440;
    if duration < 30 {
        return Err(invalid("PreferredBackupWindow must be at least 30 minutes"));
    }
    let (maintenance_start, maintenance_end) = maintenance.split_once('-')
        .and_then(|(start, end)| Some((weekly_minute(start)?, weekly_minute(end)?)))
        .ok_or_else(|| invalid("Invalid PreferredMaintenanceWindow"))?;
    let maintenance_duration = (maintenance_end + 10080 - maintenance_start) % 10080;
    if (0..maintenance_duration).any(|offset| {
        (maintenance_start + offset + 1440 - start) % 1440 < duration
    }) {
        return Err(invalid("PreferredBackupWindow must not overlap PreferredMaintenanceWindow"));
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
        validate_promotion_backup_window(window, required(doc, "PreferredMaintenanceWindow")?)?;
    }
    doc["Local"]["Promotion"] = json!({"BackupRetentionPeriod":crate::rds::backups::retention(input,1)?,"PreferredBackupWindow":text(input,"PreferredBackupWindow").map(Value::from).unwrap_or_else(||doc["PreferredBackupWindow"].clone())});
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
                load(&db, ctx, "db", &source_name)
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
                                .admin_sql(&source, "SELECT pg_current_wal_lsn()")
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
        let mut replica = load(&*store.lock()?, ctx, "db", name.as_str().unwrap())?;
        if replica["Local"].get("Promotion").is_some() {
            finish_promotion(runtime, store, ctx, live, &mut replica, true).await?;
        } else {
            promote(runtime, store, ctx, live, &mut replica, &json!({})).await?;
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
    for (account, region, raw) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let mut doc: Value = serde_json::from_str(&raw)?;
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

#[cfg(test)]
mod tests {
    use super::validate_promotion_backup_window;

    #[test]
    fn promotion_backup_windows_handle_midnight_and_week_boundaries() {
        for (backup, maintenance, valid) in [
            ("00:30-01:00", "sun:01:00-sun:01:30", true),
            ("01:30-02:00", "sun:01:00-sun:01:30", true),
            ("23:45-00:15", "sun:23:30-mon:00:00", false),
            ("00:00-00:30", "sun:23:45-mon:00:15", false),
            ("00:15-00:45", "sun:23:45-mon:00:15", true),
            ("23:15-23:45", "sun:23:45-mon:00:15", true),
            ("00:00-00:30", "mon:12:00-wed:12:00", false),
        ] {
            assert_eq!(validate_promotion_backup_window(backup, maintenance).is_ok(), valid,
                "{backup} versus {maintenance}");
        }
    }
}
