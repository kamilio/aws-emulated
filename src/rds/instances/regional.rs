//! Aurora MySQL regional replicas share the native secondary replication path.
use super::*;

pub(super) fn prepare(
    db: &Connection,
    ctx: &Context,
    input: &Value,
) -> Result<Option<Value>, Error> {
    let Some(arn) = text(input, "ReplicationSourceIdentifier") else {
        return Ok(None);
    };
    if input.get("GlobalClusterIdentifier").is_some() {
        return Err(invalid(
            "ReplicationSourceIdentifier cannot be combined with GlobalClusterIdentifier",
        ));
    }
    let (region, name) = crate::rds::global::regional(ctx, arn)?;
    if region.region == ctx.region {
        return Err(invalid(
            "Regional replicas require a source in another region",
        ));
    }
    let source = load(db, &region, "cluster", &name)?;
    // Aurora PostgreSQL supports cross-Region replicas through global databases,
    // not the Aurora MySQL ReplicationSourceIdentifier workflow.
    if source["Engine"] != "aurora-mysql" || input["Engine"] != "aurora-mysql" {
        return Err(Error::unsupported(
            "Regional cluster replicas require Aurora MySQL; use Aurora Global Database for Aurora PostgreSQL",
        ));
    }
    if source["Status"] != "available" {
        return Err(clusters::state_error(
            "Replication source must be available",
        ));
    }
    if source.get("GlobalClusterIdentifier").is_some() || global::secondary(&source) {
        return Err(Error::unsupported("Global or chained regional replication"));
    }
    if source["StorageEncrypted"] == true || source.get("MasterUserSecret").is_some() {
        return Err(Error::unsupported(
            "Encrypted or managed-credential regional replication",
        ));
    }
    if source["BacktrackWindow"].as_u64().unwrap_or(0) > 0 {
        return Err(Error::unsupported(
            "Regional replication from backtrack-enabled clusters",
        ));
    }
    if source["EngineMode"] != "provisioned"
        || text(input, "EngineMode").is_some_and(|v| v != "provisioned")
    {
        return Err(Error::unsupported("Serverless regional replicas"));
    }
    if text(input, "DatabaseName").is_some_and(|v| source["DatabaseName"] != v)
        || text(input, "EngineVersion").is_some_and(|v| source["EngineVersion"] != v)
    {
        return Err(invalid(
            "Database and engine version must match the replication source",
        ));
    }
    Ok(Some(source))
}

pub(super) fn attach(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    doc: &mut Value,
) -> Result<(), Error> {
    let Some(mut source) = prepare(db, ctx, input)? else {
        return Ok(());
    };
    let (region, name) = crate::rds::global::regional(ctx, required(&source, "DBClusterArn")?)?;
    doc["ReplicationSourceIdentifier"] = source["DBClusterArn"].clone();
    // GlobalSource denotes the shared native regional-secondary runtime, while
    // GlobalClusterIdentifier alone denotes membership in a global database.
    doc["Local"]["GlobalSource"] = source["DBClusterArn"].clone();
    doc["Local"]["StandbySource"] = source["Local"]["Id"].clone();
    doc["EngineVersion"] = source["EngineVersion"].clone();
    if !source["ReadReplicaIdentifiers"].is_array() {
        source["ReadReplicaIdentifiers"] = json!([]);
    }
    source["ReadReplicaIdentifiers"]
        .as_array_mut()
        .unwrap()
        .push(doc["DBClusterArn"].clone());
    save(db, &region, "cluster", &name, &source)
}

pub(super) fn unlink(db: &Connection, ctx: &Context, doc: &Value) -> Result<(), Error> {
    let Some(arn) = text(doc, "ReplicationSourceIdentifier") else {
        return Ok(());
    };
    let (region, name) = crate::rds::global::regional(ctx, arn)?;
    let mut source = load(db, &region, "cluster", &name)?;
    if source["Local"]["Id"] != doc["Local"]["StandbySource"] {
        return Err(clusters::state_error(
            "Original replication source no longer exists",
        ));
    }
    if let Some(readers) = source["ReadReplicaIdentifiers"].as_array_mut() {
        readers.retain(|v| v != &doc["DBClusterArn"]);
    }
    save(db, &region, "cluster", &name, &source)
}

pub(super) fn guard(doc: &Value, action: &str) -> Result<(), Error> {
    let source = doc["ReadReplicaIdentifiers"]
        .as_array()
        .is_some_and(|v| !v.is_empty());
    let replica = doc.get("ReplicationSourceIdentifier").is_some();
    if (source || replica)
        && matches!(
            action,
            "ModifyDBCluster"
                | "StopDBCluster"
                | "StartDBCluster"
                | "FailoverDBCluster"
                | "RebootDBCluster"
        )
        || source && action == "DeleteDBCluster"
    {
        return Err(Error::unsupported(
            "Promote or delete regional replicas before changing this cluster",
        ));
    }
    Ok(())
}

pub(super) async fn finish(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    live: &mut HashMap<String, Child>,
    doc: &mut Value,
) -> Result<(), Error> {
    if doc.get("ReplicationSourceIdentifier").is_some() {
        global::routes_down(runtime, store, ctx, doc).await?;
        // The durable marker prevents recovery from reconnecting the old source.
        global::promote(runtime, live, doc).await?;
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        unlink(&tx, ctx, doc)?;
        doc.as_object_mut()
            .unwrap()
            .remove("ReplicationSourceIdentifier");
        for key in ["GlobalSource", "StandbySource"] {
            doc["Local"].as_object_mut().unwrap().remove(key);
        }
        if let Some(first) = doc["DBClusterMembers"].as_array_mut().unwrap().first_mut() {
            first["IsClusterWriter"] = json!(true);
        }
        save(
            &tx,
            ctx,
            "cluster",
            required(doc, "DBClusterIdentifier")?,
            doc,
        )?;
        tx.commit()?;
    }
    // Recovery can retry endpoint binding after detachment without replaying RESET.
    runtime.start(live, doc).await?;
    doc["Local"]
        .as_object_mut()
        .unwrap()
        .remove("RegionalPromotion");
    doc["Status"] = json!("available");
    save(
        &*store.lock()?,
        ctx,
        "cluster",
        required(doc, "DBClusterIdentifier")?,
        doc,
    )?;
    members::start_cluster(runtime, store, ctx, live, doc).await?;
    readers::endpoint(runtime, doc).await?;
    custom_endpoints::reconcile_cluster(store, runtime, ctx, doc).await?;
    proxies::reconcile(store, runtime).await
}

pub(super) async fn promote(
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
        if !matches!(key.as_str(), "Action" | "Version" | "DBClusterIdentifier") {
            return Err(Error::unsupported(&format!(
                "PromoteReadReplicaDBCluster {key}"
            )));
        }
    }
    let mut live = runtime.children.lock().await;
    blue_green::guarded(store, ctx, "PromoteReadReplicaDBCluster", input)?;
    let name = clusters::cluster_name(ctx, required(input, "DBClusterIdentifier")?)?;
    let mut doc = load(&*store.lock()?, ctx, "cluster", &name)?;
    if doc.get("ReplicationSourceIdentifier").is_none() || doc["Status"] != "available" {
        return Err(clusters::state_error(
            "Cluster must be an available regional read replica",
        ));
    }
    let (region, source_name) =
        crate::rds::global::regional(ctx, required(&doc, "ReplicationSourceIdentifier")?)?;
    let source = load(&*store.lock()?, &region, "cluster", &source_name)?;
    readers::catch_up_reader(runtime, &source, &doc).await?;
    doc["Local"]["RegionalPromotion"] = json!(true);
    doc["Status"] = json!("promoting");
    save(&*store.lock()?, ctx, "cluster", &name, &doc)?;
    finish(runtime, store, ctx, &mut live, &mut doc).await?;
    Ok(json!({"DBCluster":public(doc)}))
}
