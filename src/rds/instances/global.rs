//! Native regional replication and recoverable Aurora global role changes.
use super::*;
use crate::rds::global as catalog;

pub(super) fn is_action(action: &str) -> bool {
    matches!(
        action,
        "CreateGlobalCluster"
            | "ModifyGlobalCluster"
            | "DeleteGlobalCluster"
            | "RemoveFromGlobalCluster"
            | "FailoverGlobalCluster"
            | "SwitchoverGlobalCluster"
    )
}
pub(super) fn secondary(doc: &Value) -> bool {
    doc["Local"].get("GlobalSource").is_some()
}
fn cluster(db: &Connection, ctx: &Context, arn: &str) -> Result<(Context, Value), Error> {
    let (ctx, name) = catalog::regional(ctx, arn)?;
    let doc = load(db, &ctx, "cluster", &name)?;
    Ok((ctx, doc))
}
fn save_cluster(db: &Connection, ctx: &Context, doc: &Value) -> Result<(), Error> {
    save(
        db,
        ctx,
        "cluster",
        required(doc, "DBClusterIdentifier")?,
        doc,
    )
}
fn validate_fields(input: &Value, allowed: &[&str]) -> Result<(), Error> {
    for key in input
        .as_object()
        .ok_or_else(|| invalid("Expected Query fields"))?
        .keys()
    {
        let root = key.split('.').next().unwrap();
        if !matches!(root, "Action" | "Version") && !allowed.contains(&root) {
            return Err(Error::unsupported(&format!("Global cluster {root}")));
        }
    }
    Ok(())
}

pub(super) async fn dispatch(
    store: &Store,
    runtime: &Databases,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let mut live = runtime.children.lock().await;
    blue_green::guarded(store,ctx,action,input)?;
    if action == "CreateGlobalCluster" {
        validate_fields(
            input,
            &[
                "GlobalClusterIdentifier",
                "SourceDBClusterIdentifier",
                "Engine",
                "EngineVersion",
                "EngineLifecycleSupport",
                "DeletionProtection",
                "DatabaseName",
                "StorageEncrypted",
                "Tags",
            ],
        )?;
        let name = catalog::identifier(ctx, required(input, "GlobalClusterIdentifier")?)?;
        let source = if let Some(arn) = text(input, "SourceDBClusterIdentifier") {
            Some(cluster(&*store.lock()?, ctx, arn)?)
        } else {
            None
        };
        if source.as_ref().is_some_and(|(_, doc)| doc.get("DBClusterGroupIdentifier").is_some()) {
            return Err(clusters::state_error("Remove the cluster from its group first"));
        }
        if source.is_some()
            && [
                "Engine",
                "EngineVersion",
                "DatabaseName",
                "StorageEncrypted",
            ]
            .iter()
            .any(|field| input.get(*field).is_some())
        {
            return Err(Error::new(
                "InvalidParameterCombination",
                "SourceDBClusterIdentifier cannot be combined with engine, database or encryption settings",
            ));
        }
        let engine = source
            .as_ref()
            .and_then(|(_, doc)| text(doc, "Engine"))
            .or_else(|| text(input, "Engine"))
            .ok_or_else(|| invalid("Engine or SourceDBClusterIdentifier is required"))?;
        if !matches!(engine, "aurora-postgresql" | "aurora-mysql") {
            return Err(invalid("Global clusters require an Aurora engine"));
        }
        if runtime.pglite.is_some() {
            return Err(Error::unsupported(
                "Global clusters require native PostgreSQL or MySQL",
            ));
        }
        let installed = runtime.version_for(engine).await?;
        let version = source
            .as_ref()
            .and_then(|(_, doc)| text(doc, "EngineVersion"))
            .or_else(|| text(input, "EngineVersion"))
            .unwrap_or(&installed)
            .to_owned();
        if engine == "aurora-postgresql"
            && version != installed
            && Some(version.as_str()) != installed.split('.').next()
        {
            return Err(invalid(
                "Global engine version must match the installed native engine",
            ));
        }
        if engine == "aurora-mysql" && !mysql::compatible_version(&version, &installed, true) {
            return Err(invalid(
                "Global engine version must match the installed native engine",
            ));
        }
        let version = if engine == "aurora-postgresql" {
            installed
        } else {
            version
        };
        let lifecycle = text(input, "EngineLifecycleSupport")
            .unwrap_or("open-source-rds-extended-support-disabled");
        if !matches!(
            lifecycle,
            "open-source-rds-extended-support" | "open-source-rds-extended-support-disabled"
        ) {
            return Err(invalid("Invalid EngineLifecycleSupport"));
        }
        let encrypted = if let Some((_, source)) = &source {
            source["StorageEncrypted"] == true
        } else {
            clusters::boolean(input, "StorageEncrypted", false)?
        };
        if encrypted {
            return Err(Error::unsupported("Encrypted global cluster replication"));
        }
        let mut doc = json!({"GlobalClusterIdentifier":name,"GlobalClusterResourceId":format!("global-cluster-{}",uuid::Uuid::new_v4().simple()),"GlobalClusterArn":catalog::arn(ctx,&name),"Status":"available","Engine":engine,"EngineVersion":version,"EngineLifecycleSupport":lifecycle,"StorageEncrypted":encrypted,"DeletionProtection":clusters::boolean(input,"DeletionProtection",false)?,"GlobalClusterMembers":[],"Tags":tags(input)?,"Local":{}});
        if let Some(database) = text(input, "DatabaseName").or_else(|| {
            source
                .as_ref()
                .and_then(|(_, doc)| text(doc, "DatabaseName"))
        }) {
            doc["DatabaseName"] = json!(database);
        }
        {
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            absent(&tx, &catalog::context(ctx), "global-cluster", &name)?;
            if let Some((source_ctx, old)) = source {
                let mut source = load(
                    &tx,
                    &source_ctx,
                    "cluster",
                    required(&old, "DBClusterIdentifier")?,
                )?;
                if source["Local"]["Id"] != old["Local"]["Id"]
                    || source["Status"] != "available"
                    || source.get("GlobalClusterIdentifier").is_some()
                    || secondary(&source) || source["ReadReplicaIdentifiers"].as_array().is_some_and(|v| !v.is_empty())
                {
                    return Err(catalog::state(
                        "Source must be an available standalone cluster",
                    ));
                }
                if source.get("MasterUserSecret").is_some() {
                    return Err(Error::unsupported(
                        "Global clusters with managed master credentials",
                    ));
                }
                source["GlobalClusterIdentifier"] = json!(name);
                save_cluster(&tx, &source_ctx, &source)?;
                doc["GlobalClusterMembers"] =
                    json!([{"DBClusterArn":source["DBClusterArn"],"IsWriter":true}]);
                catalog::refresh(&mut doc);
            }
            catalog::save(&tx, ctx, &doc)?;
            tx.commit()?;
        }
        if let Some(writer) = catalog::writer(&doc) {
            let (region, writer) = cluster(&*store.lock()?, ctx, writer)?;
            endpoint(runtime, store, &region, &writer).await?;
            doc = catalog::load(&*store.lock()?, ctx, &name)?;
        }
        return Ok(json!({"GlobalCluster":public(doc)}));
    }
    let mut doc = catalog::load(
        &*store.lock()?,
        ctx,
        required(input, "GlobalClusterIdentifier")?,
    )?;
    if doc["Status"] != "available" {
        return Err(catalog::state(
            "Global cluster operation is still in progress",
        ));
    }
    match action {
        "ModifyGlobalCluster" => {
            validate_fields(
                input,
                &[
                    "GlobalClusterIdentifier",
                    "NewGlobalClusterIdentifier",
                    "DeletionProtection",
                    "EngineVersion",
                    "AllowMajorVersionUpgrade",
                ],
            )?;
            clusters::boolean(input, "AllowMajorVersionUpgrade", false)?;
            if text(input, "EngineVersion").is_some_and(|v| doc["EngineVersion"] != v) {
                return Err(Error::unsupported(
                    "Global engine upgrades require a coordinated native migration",
                ));
            }
            let old = required(&doc, "GlobalClusterIdentifier")?.to_owned();
            let new = text(input, "NewGlobalClusterIdentifier")
                .map(|v| catalog::identifier(ctx, v))
                .transpose()?
                .unwrap_or_else(|| old.clone());
            if input.get("DeletionProtection").is_some() {
                doc["DeletionProtection"] =
                    json!(clusters::boolean(input, "DeletionProtection", false)?);
            }
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            if old != new {
                absent(&tx, &catalog::context(ctx), "global-cluster", &new)?;
                doc["GlobalClusterIdentifier"] = json!(new);
                doc["GlobalClusterArn"] = json!(catalog::arn(ctx, &new));
                for member in doc["GlobalClusterMembers"].as_array().unwrap() {
                    let (region, mut regional) =
                        cluster(&tx, ctx, required(member, "DBClusterArn")?)?;
                    regional["GlobalClusterIdentifier"] = json!(new);
                    save_cluster(&tx, &region, &regional)?;
                }
                tx.execute("DELETE FROM rds_resources WHERE account=?1 AND region=?2 AND kind='global-cluster' AND name=?3",params![ctx.account,catalog::context(ctx).region,old])?;
            }
            catalog::save(&tx, ctx, &doc)?;
            tx.commit()?;
        }
        "DeleteGlobalCluster" => {
            validate_fields(input, &["GlobalClusterIdentifier"])?;
            if doc["DeletionProtection"] == true {
                return Err(catalog::state("Deletion protection is enabled"));
            }
            if !doc["GlobalClusterMembers"].as_array().unwrap().is_empty() {
                return Err(catalog::state(
                    "Remove regional clusters before deleting the global cluster",
                ));
            }
            members::stop(
                runtime,
                &format!("global:{}", required(&doc, "GlobalClusterResourceId")?),
            )
            .await?;
            store.lock()?.execute("DELETE FROM rds_resources WHERE account=?1 AND region=?2 AND kind='global-cluster' AND name=?3",params![ctx.account,catalog::context(ctx).region,required(&doc,"GlobalClusterIdentifier")?])?;
            doc["Status"] = json!("deleting");
        }
        "RemoveFromGlobalCluster" | "FailoverGlobalCluster" | "SwitchoverGlobalCluster" => {
            validate_fields(
                input,
                if action == "RemoveFromGlobalCluster" {
                    &["GlobalClusterIdentifier", "DbClusterIdentifier"]
                } else if action == "FailoverGlobalCluster" {
                    &[
                        "GlobalClusterIdentifier",
                        "TargetDbClusterIdentifier",
                        "AllowDataLoss",
                        "Switchover",
                    ]
                } else {
                    &["GlobalClusterIdentifier", "TargetDbClusterIdentifier"]
                },
            )?;
            let detach = action == "RemoveFromGlobalCluster";
            let target = required(
                input,
                if detach {
                    "DbClusterIdentifier"
                } else {
                    "TargetDbClusterIdentifier"
                },
            )?;
            let entry = doc["GlobalClusterMembers"]
                .as_array()
                .unwrap()
                .iter()
                .find(|member| member["DBClusterArn"] == target)
                .ok_or_else(|| catalog::state("Target is not a member of this global cluster"))?;
            let writer = catalog::writer(&doc)
                .ok_or_else(|| catalog::state("Global cluster has no primary"))?
                .to_owned();
            if entry["IsWriter"] == true {
                if !detach || doc["GlobalClusterMembers"].as_array().unwrap().len() > 1 {
                    return Err(catalog::state(
                        "Target must be a secondary; remove all secondaries before detaching a primary",
                    ));
                }
                members::stop(
                    runtime,
                    &format!("global:{}", required(&doc, "GlobalClusterResourceId")?),
                )
                .await?;
                let mut db = store.lock()?;
                let tx = db.transaction()?;
                let (region, mut cluster) = cluster(&tx, ctx, target)?;
                cluster
                    .as_object_mut()
                    .unwrap()
                    .remove("GlobalClusterIdentifier");
                save_cluster(&tx, &region, &cluster)?;
                doc["GlobalClusterMembers"] = json!([]);
                catalog::save(&tx, ctx, &doc)?;
                tx.commit()?;
            } else {
                let allow_loss = clusters::boolean(input, "AllowDataLoss", false)?;
                let switchover = clusters::boolean(input, "Switchover", false)?;
                if input.get("AllowDataLoss").is_some() && input.get("Switchover").is_some() {
                    return Err(invalid("AllowDataLoss cannot be combined with Switchover"));
                }
                let _ = switchover;
                let (_, target_doc) = cluster(&*store.lock()?, ctx, target)?;
                if !matches!(text(&target_doc, "Status"), Some("available" | "failed")) {
                    return Err(catalog::state("Target secondary is not ready"));
                }
                doc["Status"] = json!(if detach { "modifying" } else { "failing-over" });
                doc["FailoverState"] = json!({"Status":"pending","FromDbClusterArn":writer,"ToDbClusterArn":target,"IsDataLossAllowed":allow_loss});
                doc["Local"]["Transition"] = json!({"Stage":"synchronize","Source":writer,"Target":target,"Detach":detach,"AllowDataLoss":allow_loss});
                {
                    let mut db = store.lock()?;
                    let tx = db.transaction()?;
                    for member in doc["GlobalClusterMembers"].as_array().unwrap() {
                        if detach && member["DBClusterArn"] != target {
                            continue;
                        }
                        let (region, mut regional) =
                            cluster(&tx, ctx, required(member, "DBClusterArn")?)?;
                        regional["Local"]["GlobalTransition"] =
                            doc["GlobalClusterIdentifier"].clone();
                        regional["Status"] = json!("modifying");
                        save_cluster(&tx, &region, &regional)?;
                    }
                    catalog::save(&tx, ctx, &doc)?;
                    tx.commit()?;
                }
                finish_transition(runtime, store, ctx, &mut live, &mut doc).await?;
            }
        }
        _ => return Err(Error::unsupported(action)),
    }
    Ok(json!({"GlobalCluster":public(doc)}))
}

pub(super) async fn routes_down(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    doc: &Value,
) -> Result<(), Error> {
    members::stop(
        runtime,
        &format!("{}:endpoint", required(&doc["Local"], "Id")?),
    )
    .await?;
    readers::stop_endpoint(runtime, doc).await?;
    custom_endpoints::stop(runtime, doc).await?;
    proxies::stop_target(runtime, doc).await?;
    for member in doc["DBClusterMembers"].as_array().unwrap() {
        let member = load(
            &*store.lock()?,
            ctx,
            "db",
            required(member, "DBInstanceIdentifier")?,
        )?;
        members::stop(runtime, required(&member["Local"], "Id")?).await?;
    }
    Ok(())
}
pub(super) async fn promote(
    runtime: &Databases,
    live: &mut HashMap<String, Child>,
    doc: &Value,
) -> Result<(), Error> {
    runtime.start_native(live, doc).await?;
    if mysql::engine(doc) {
        // RESET REPLICA survives a failed catalog commit. Recovery must not
        // stop a channel that was already removed, or reconnect the old source.
        if runtime.admin_sql(doc,"SELECT count(*) FROM performance_schema.replication_connection_configuration").await?.trim() != "0" {
            runtime.admin_sql(doc,"STOP REPLICA; RESET REPLICA ALL").await?;
        }
        runtime.admin_sql(doc,"SET GLOBAL super_read_only=OFF; SET GLOBAL read_only=OFF").await?;
    } else {
        if runtime
            .admin_sql(doc, "SELECT pg_is_in_recovery()")
            .await?
            .trim()
            == "t"
            && runtime
                .admin_sql(doc, "SELECT pg_promote(true,10)")
                .await?
                .trim()
                != "t"
        {
            return Err(runtime_error("Global secondary promotion timed out"));
        }
        readers::clear_recovery_configuration(&runtime.directory(doc)?.join("pgdata"))?;
    }
    Ok(())
}
pub(super) async fn finish_secondary(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    live: &mut HashMap<String, Child>,
    doc: &mut Value,
) -> Result<(), Error> {
    let (_, source) = cluster(
        &*store.lock()?,
        ctx,
        required(&doc["Local"], "GlobalSource")?,
    )?;
    if source["Local"]["Id"] != doc["Local"]["StandbySource"] {
        return Err(catalog::state("Original global primary no longer exists"));
    }
    let root = runtime.directory(doc)?;
    let data = root.join(if mysql::engine(doc) {
        "mysql-data"
    } else {
        "pgdata"
    });
    let old = root.join("global-reseed-old");
    if doc["Local"]["GlobalReseed"] == true {
        multi_az::fence(runtime, live, doc).await?;
        if !old.exists() && data.exists() {
            fs::rename(&data, &old).map_err(runtime_error)?;
            fs::File::open(&root)
                .and_then(|f| f.sync_all())
                .map_err(runtime_error)?;
        }
    }
    readers::start_reader(runtime, live, &source, doc).await?;
    // start_reader owns native replication; start attaches the stable cluster relay.
    runtime.start(live, doc).await?;
    doc["Local"]["Initialized"] = json!(true);
    doc["Status"] = json!("available");
    doc["Local"].as_object_mut().unwrap().remove("GlobalReseed");
    save_cluster(&*store.lock()?, ctx, doc)?;
    if old.exists() {
        fs::remove_dir_all(old).map_err(runtime_error)?;
    }
    members::start_cluster(runtime, store, ctx, live, doc).await?;
    readers::endpoint(runtime, doc).await?;
    custom_endpoints::reconcile_cluster(store, runtime, ctx, doc).await?;
    Ok(())
}
async fn finish_transition(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    live: &mut HashMap<String, Child>,
    doc: &mut Value,
) -> Result<(), Error> {
    let transition = doc["Local"]["Transition"].clone();
    let target_arn = required(&transition, "Target")?;
    let source_arn = required(&transition, "Source")?;
    let (source_ctx, source) = cluster(&*store.lock()?, ctx, source_arn)?;
    let (target_ctx, mut target) = cluster(&*store.lock()?, ctx, target_arn)?;
    let detach = transition["Detach"] == true;
    let loss = transition["AllowDataLoss"] == true;
    if transition["Stage"] == "synchronize" {
        routes_down(runtime, store, &target_ctx, &target).await?;
        if !detach {
            members::stop(
                runtime,
                &format!("global:{}", required(doc, "GlobalClusterResourceId")?),
            )
            .await?;
            routes_down(runtime, store, &source_ctx, &source).await?;
        }
        if !loss {
            // Recover the source's last durable transactions before accepting a
            // planned transition. Public routes stay down until the new topology is committed.
            runtime.start_native(live, &source).await?;
            if !detach {
                if mysql::engine(&source) {
                    runtime
                        .admin_sql(&source, "SET GLOBAL super_read_only=ON")
                        .await?;
                } else {
                    runtime.admin_sql(&source,"SELECT pg_terminate_backend(pid,10000) FROM pg_stat_activity WHERE backend_type='client backend' AND usename<>'rdsadmin'").await?;
                }
            }
            readers::start_reader(runtime, live, &source, &target).await?;
            readers::catch_up_reader(runtime, &source, &target).await?;
        }
        if !detach {
            multi_az::fence(runtime, live, &source).await?;
        }
        doc["Local"]["Transition"]["Stage"] = json!("promote");
        catalog::save(&*store.lock()?, ctx, doc)?;
    }
    if doc["Local"]["Transition"]["Stage"] == "promote" {
        if !detach {
            multi_az::fence(runtime, live, &source).await?;
        }
        routes_down(runtime, store, &target_ctx, &target).await?;
        promote(runtime, live, &target).await?;
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        target["Local"]
            .as_object_mut()
            .unwrap()
            .remove("GlobalSource");
        target["Local"]
            .as_object_mut()
            .unwrap()
            .remove("StandbySource");
        target["Local"]
            .as_object_mut()
            .unwrap()
            .remove("GlobalTransition");
        target["Status"] = json!("available");
        if detach {
            target
                .as_object_mut()
                .unwrap()
                .remove("GlobalClusterIdentifier");
        }
        if let Some(first) = target["DBClusterMembers"]
            .as_array_mut()
            .unwrap()
            .first_mut()
        {
            first["IsClusterWriter"] = json!(true);
        }
        save_cluster(&tx, &target_ctx, &target)?;
        if detach {
            doc["GlobalClusterMembers"]
                .as_array_mut()
                .unwrap()
                .retain(|member| member["DBClusterArn"] != target_arn);
        } else {
            for member in doc["GlobalClusterMembers"].as_array_mut().unwrap() {
                member["IsWriter"] = json!(member["DBClusterArn"] == target_arn);
                if member["DBClusterArn"] == target_arn {
                    continue;
                }
                let (region, mut secondary) = cluster(&tx, ctx, required(member, "DBClusterArn")?)?;
                secondary["Local"]["GlobalSource"] = json!(target_arn);
                secondary["Local"]["StandbySource"] = target["Local"]["Id"].clone();
                secondary["Local"]["GlobalReseed"] = json!(true);
                for instance in secondary["DBClusterMembers"].as_array_mut().unwrap() {
                    instance["IsClusterWriter"] = json!(false);
                }
                save_cluster(&tx, &region, &secondary)?;
            }
        }
        catalog::refresh(doc);
        doc["Local"]["Transition"]["Stage"] = json!("rebuild");
        catalog::save(&tx, ctx, doc)?;
        tx.commit()?;
    }
    // Durable metadata now names the promoted primary. Rebuilding disposable
    // regional standbys can be retried without ever bringing the former writer back.
    runtime.start(live, &target).await?;
    members::start_cluster(runtime, store, &target_ctx, live, &target).await?;
    readers::endpoint(runtime, &target).await?;
    for member in doc["GlobalClusterMembers"].as_array().unwrap() {
        if member["IsWriter"] == true {
            continue;
        }
        let (region, mut secondary) =
            cluster(&*store.lock()?, ctx, required(member, "DBClusterArn")?)?;
        routes_down(runtime, store, &region, &secondary).await?;
        for reader in readers::documents(&secondary, true) {
            multi_az::fence(runtime, live, &reader).await?;
        }
        secondary["Local"]
            .as_object_mut()
            .unwrap()
            .remove("Readers");
        secondary["Local"].as_object_mut().unwrap().remove("Reader");
        finish_secondary(runtime, store, &region, live, &mut secondary).await?;
        secondary["Local"]
            .as_object_mut()
            .unwrap()
            .remove("GlobalTransition");
        save_cluster(&*store.lock()?, &region, &secondary)?;
    }
    // Keep the transition retryable until the stable writer endpoint is listening.
    endpoint(runtime, store, &target_ctx, &target).await?;
    doc["Local"].as_object_mut().unwrap().remove("Transition");
    doc.as_object_mut().unwrap().remove("FailoverState");
    doc["Status"] = json!("available");
    catalog::save(&*store.lock()?, ctx, doc)?;
    if detach && !mysql::engine(&source) {
        let slot = format!(
            "reader_{}",
            uuid::Uuid::parse_str(required(&target["Local"], "Id")?)
                .map_err(runtime_error)?
                .simple()
        );
        runtime.admin_sql(&source,&format!("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name={} AND NOT active",quote(&slot))).await?;
    }
    proxies::reconcile(store, runtime).await?;
    Ok(())
}
pub(super) async fn recover(
    runtime: &Databases,
    store: &Store,
    live: &mut HashMap<String, Child>,
) -> Result<(), Error> {
    let rows = {
        let db = store.lock()?;
        let mut q=db.prepare("SELECT account,region,document FROM rds_resources WHERE kind='global-cluster' AND json_extract(document,'$.Local.Transition') IS NOT NULL")?;
        q.query_map([], |r| {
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
        if let Err(error) = finish_transition(runtime, store, &ctx, live, &mut doc).await {
            tracing::warn!(%error,"Global cluster transition will retry");
        }
    }
    Ok(())
}

/// The global writer endpoint reuses the same native relay and certificate paths
/// as regional cluster/proxy endpoints, retaining its address across promotion.
pub(super) async fn endpoint(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    cluster_doc: &Value,
) -> Result<(), Error> {
    let Some(id) = text(cluster_doc, "GlobalClusterIdentifier") else {
        return Ok(());
    };
    if secondary(cluster_doc) {
        return Ok(());
    }
    let mut global = catalog::load(&*store.lock()?, ctx, id)?;
    if catalog::writer(&global) != text(cluster_doc, "DBClusterArn") {
        return Ok(());
    }
    if readers::endpoint_address(runtime).is_none() {
        return Ok(());
    }
    let mut regional = load(
        &*store.lock()?,
        ctx,
        "cluster",
        required(cluster_doc, "DBClusterIdentifier")?,
    )?;
    if global.get("Endpoint").is_none() {
        let port = regional["Port"]
            .as_u64()
            .ok_or_else(|| runtime_error("Global writer has no port"))? as u16;
        global["Endpoint"] = json!(loopback_address(port)?);
        global["Local"]["Port"] = json!(port);
        catalog::save(&*store.lock()?, ctx, &global)?;
    }
    if !regional["Local"]["ProxyHosts"]
        .as_array()
        .is_some_and(|v| v.contains(&global["Endpoint"]))
    {
        if !regional["Local"]["ProxyHosts"].is_array() {
            regional["Local"]["ProxyHosts"] = json!([]);
        }
        regional["Local"]["ProxyHosts"]
            .as_array_mut()
            .unwrap()
            .push(global["Endpoint"].clone());
        save_cluster(&*store.lock()?, ctx, &regional)?;
        runtime.reload(&regional).await?;
    }
    let relay = json!({"Engine":regional["Engine"],"Port":global["Local"]["Port"],"Local":{"Id":format!("global:{}",required(&global,"GlobalClusterResourceId")?)}});
    members::start(
        runtime,
        &relay,
        required(&global, "Endpoint")?
            .parse()
            .map_err(runtime_error)?,
        vec![native_port(&regional)? as u16],
        false,
    )
}
