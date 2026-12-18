//! Native MySQL replicas with durable blue/green catalog and endpoint cutover.
use super::*;
const KIND: &str = "blue-green-deployment";

fn state(message: &str) -> Error {
    Error::new("InvalidBlueGreenDeploymentStateFault", message)
}
fn cluster(doc: &Value) -> bool {
    doc.get("DBClusterArn").is_some()
}
fn kind(doc: &Value) -> &'static str {
    if cluster(doc) { "cluster" } else { "db" }
}
fn key(doc: &Value) -> &'static str {
    if cluster(doc) {
        "DBClusterIdentifier"
    } else {
        "DBInstanceIdentifier"
    }
}
fn arn_key(doc: &Value) -> &'static str {
    if cluster(doc) {
        "DBClusterArn"
    } else {
        "DBInstanceArn"
    }
}
fn status_key(doc: &Value) -> &'static str {
    if cluster(doc) {
        "Status"
    } else {
        "DBInstanceStatus"
    }
}
fn output(mut doc: Value) -> Value {
    let tags = doc
        .as_object_mut()
        .unwrap()
        .remove("Tags")
        .unwrap_or(json!({}));
    doc["TagList"] = json!(
        tags.as_object()
            .into_iter()
            .flatten()
            .map(|(k, v)| json!({"Key":k,"Value":v}))
            .collect::<Vec<_>>()
    );
    doc.as_object_mut().unwrap().remove("Local");
    doc
}
fn persist(store: &Store, ctx: &Context, doc: &Value) -> Result<(), Error> {
    save(
        &*store.lock()?,
        ctx,
        KIND,
        required(doc, "BlueGreenDeploymentIdentifier")?,
        doc,
    )
}
fn deployment(store: &Store, ctx: &Context, id: &str) -> Result<Value, Error> {
    load(&*store.lock()?, ctx, KIND, &id.to_lowercase())
}
fn database(store: &Store, ctx: &Context, value: &str) -> Result<Value, Error> {
    let (k, n) = resource(ctx, value)?;
    if !matches!(k, "db" | "cluster") {
        return Err(invalid("Source must be a database or cluster ARN"));
    }
    load(&*store.lock()?, ctx, k, n)
}
fn rename(ctx: &Context, doc: &mut Value, n: &str) {
    let k = key(doc);
    let a = arn_key(doc);
    let kind = kind(doc);
    doc[k] = json!(n);
    doc[a] = json!(arn(ctx, kind, n));
}
fn erase(db: &Connection, ctx: &Context, doc: &Value) -> Result<(), Error> {
    db.execute("DELETE FROM rds_resources WHERE account=?1 AND region=?2 AND kind=?3 AND json_extract(document,'$.Local.Id')=?4",params![ctx.account,ctx.region,kind(doc),required(&doc["Local"],"Id")?])?;
    Ok(())
}
fn save_db(db: &Connection, ctx: &Context, doc: &Value) -> Result<(), Error> {
    save(db, ctx, kind(doc), required(doc, key(doc))?, doc)
}
fn setting(doc: &mut Value, k: &str, v: Value) {
    doc["Local"][k] = v;
}
fn phase(doc: &mut Value, status: &str) {
    doc["Status"] = json!(status);
    for row in doc["SwitchoverDetails"].as_array_mut().unwrap() {
        row["Status"] = json!(status);
    }
}

pub(super) fn guarded(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<(), Error> {
    if action.starts_with("Describe")
        || action.starts_with("List")
        || action.contains("BlueGreenDeployment")
    {
        return Ok(());
    }
    let mut referenced = Vec::new();
    for (kind, field) in [
        ("db", "DBInstanceIdentifier"),
        ("cluster", "DBClusterIdentifier"),
        ("db", "SourceDBInstanceIdentifier"),
        ("cluster", "SourceDBClusterIdentifier"),
    ] {
        if let Some(value) = text(input, field) {
            if action == "CreateDBInstanceReadReplica" && field == "SourceDBInstanceIdentifier" {
                let (owner, name) = read_replicas::link(ctx, value)?;
                referenced.push((kind, name, Some(owner)));
                continue;
            }
            let n = if value.starts_with("arn:") {
                resource(ctx, value)?.1
            } else {
                value
            };
            referenced.push((kind, n.to_owned(), None));
        }
    }
    for (kind, field) in [
        ("db", "DBInstanceIdentifiers"),
        ("cluster", "DBClusterIdentifiers"),
    ] {
        for value in members(input, field)?.into_values() {
            referenced.push((kind, required(&value, "Value")?.to_owned(), None));
        }
    }
    for (k, n, owner) in referenced {
        let ctx = owner.as_ref().unwrap_or(ctx);
        let Ok(doc) = load(&*store.lock()?, ctx, k, &n) else {
            continue;
        };
        let Some(id) = text(&doc["Local"], "BlueGreenDeployment") else {
            continue;
        };
        let bg = deployment(store, ctx, id)?;
        if bg["Status"] == "SWITCHOVER_COMPLETED" {
            continue;
        }
        if doc["Local"]["BlueGreenFrozen"] == true
            || !matches!(action, "ModifyDBInstance" | "ModifyDBCluster")
        {
            return Err(state(
                "Delete the blue/green deployment before changing its resource topology",
            ));
        }
        if input.as_object().unwrap().keys().any(|k| {
            !matches!(
                k.as_str(),
                "Action"
                    | "Version"
                    | "DBInstanceIdentifier"
                    | "DBClusterIdentifier"
                    | "ApplyImmediately"
                    | "DBParameterGroupName"
                    | "DBClusterParameterGroupName"
                    | "DBInstanceClass"
            )
        }) {
            return Err(Error::unsupported(
                "Blue/green resource modification outside parameter groups and instance class",
            ));
        }
    }
    Ok(())
}
fn supported(db: &Connection, ctx: &Context, doc: &Value) -> Result<(), Error> {
    let replicating: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM rds_resources WHERE account=?1 AND kind='backup-replication' AND json_extract(document,'$.Enabled')=1 AND json_extract(document,'$.SourceId')=?2)", params![ctx.account,required(&doc["Local"],"Id")?], |r|r.get(0))?;
    if replicating {
        return Err(Error::unsupported("Stop automated backup replication before creating or switching a blue/green deployment"));
    }
    let fault = if cluster(doc) {
        "SourceClusterNotSupportedFault"
    } else {
        "SourceDatabaseNotSupportedFault"
    };
    if !mysql::engine(doc) || doc.get("DBClusterIdentifier").is_some() && !cluster(doc) {
        return Err(Error::new(
            fault,
            "Native blue/green supports MySQL instances and Aurora MySQL clusters",
        ));
    }
    if doc[status_key(doc)] != "available" {
        return Err(state("Source must be available"));
    }
    if doc["StorageEncrypted"] == true
        || doc["MultiAZ"] == true
        || doc["EngineMode"] == "serverless"
        || read_replicas::is_replica(doc)
        || read_replicas::has_replicas(doc)
        || doc.get("GlobalClusterIdentifier").is_some()
        || global::secondary(doc)
        || doc["ReadReplicaIdentifiers"].as_array().is_some_and(|v| !v.is_empty())
        || doc.get("MasterUserSecret").is_some()
        || doc["BacktrackWindow"].as_u64().unwrap_or(0) > 0
        || doc["Local"].get("NativePort").is_none()
        || doc["Local"].get("NetworkToken").is_some()
        || doc["Local"].get("SubnetGroup").is_some()
        || doc.get("DBSubnetGroup").is_some()
        || doc["Local"].get("SecretToken").is_some()
        || doc["Local"]["Options"]
            .as_array()
            .is_some_and(|v| !v.is_empty())
    {
        return Err(Error::unsupported(
            "Native blue/green requires unencrypted single-writer loopback MySQL without global topology, read replicas, managed credentials, native options, subnet bindings or backtrack",
        ));
    }
    if doc["DBClusterMembers"]
        .as_array()
        .is_some_and(|v| v.len() > 1 || v.iter().any(|m| m["IsClusterWriter"] != true))
    {
        return Err(Error::unsupported(
            "Aurora blue/green with reader instances",
        ));
    }
    if doc["BackupRetentionPeriod"].as_u64().unwrap_or(0) == 0 {
        return Err(state("Automated backups must be enabled on the source"));
    }
    if list(db, ctx, "cluster-endpoint")?
        .iter()
        .any(|e| e["Local"]["ClusterId"] == doc["Local"]["Id"])
    {
        return Err(Error::unsupported(
            "Blue/green with custom endpoint attachments",
        ));
    }
    Ok(())
}
fn copy(runtime: &Databases, ctx: &Context, source: &Value, n: &str) -> Result<Value, Error> {
    let mut doc = source.clone();
    rename(ctx, &mut doc, n);
    let resource_key = if cluster(source) {
        "DbClusterResourceId"
    } else {
        "DbiResourceId"
    };
    doc[resource_key] = json!(format!(
        "{}-{}",
        if cluster(source) { "cluster" } else { "db" },
        uuid::Uuid::new_v4().simple().to_string().to_uppercase()
    ));
    doc[status_key(source)] = json!("creating");
    doc["DeletionProtection"] = json!(false);
    doc[if cluster(source) {
        "ClusterCreateTime"
    } else {
        "InstanceCreateTime"
    }] = json!(chrono::Utc::now().to_rfc3339());
    doc["Local"] =
        json!({"Id":uuid::Uuid::new_v4().to_string(),"Parameters":source["Local"]["Parameters"]});
    for k in ["DatabaseName", "PublicEndpoint", "ProxyHosts"] {
        if let Some(v) = source["Local"].get(k) {
            doc["Local"][k] = v.clone();
        }
    }
    if source["Local"].get("NativePort").is_some() {
        doc["Local"]["NativePort"] = json!(
            TcpListener::bind((runtime.bind, 0))
                .map_err(runtime_error)?
                .local_addr()
                .map_err(runtime_error)?
                .port()
        );
    }
    let port = if cluster(source) {
        source["Port"].as_u64()
    } else {
        source["Endpoint"]["Port"].as_u64()
    }
    .ok_or_else(|| runtime_error("Missing public port"))? as u16;
    let address = loopback_address(port)?;
    if cluster(source) {
        doc["Endpoint"] = json!(address);
        doc["ReaderEndpoint"] = json!(loopback_address(port)?);
        doc["DBClusterMembers"] = json!([]);
    } else {
        doc["Endpoint"]["Address"] = json!(address);
    }
    doc.as_object_mut()
        .unwrap()
        .remove("EarliestRestorableTime");
    doc.as_object_mut().unwrap().remove("LatestRestorableTime");
    Ok(doc)
}
fn parameters_target(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    doc: &mut Value,
) -> Result<(), Error> {
    let field = if cluster(doc) {
        "TargetDBClusterParameterGroupName"
    } else {
        "TargetDBParameterGroupName"
    };
    if let Some(n) = text(input, field) {
        let kind = if cluster(doc) { "cluster-pg" } else { "pg" };
        let group = load(db, ctx, kind, n)?;
        if group["DBParameterGroupFamily"]
            != mysql::family(required(doc, "Engine")?, required(doc, "EngineVersion")?)
        {
            return Err(invalid(
                "Target parameter group must match the native engine family",
            ));
        }
        doc["Local"]["Parameters"] = json!(parameters::settings(&group)?);
        if cluster(doc) {
            doc["DBClusterParameterGroup"] = json!(n);
        } else {
            doc["DBParameterGroups"][0]["DBParameterGroupName"] = json!(n);
        }
    }
    if let Some(v) = text(input, "TargetDBInstanceClass") {
        if cluster(doc) {
            return Err(invalid("TargetDBInstanceClass does not apply to Aurora"));
        }
        if !v.starts_with("db.") {
            return Err(invalid("Invalid target instance class"));
        }
        doc["DBInstanceClass"] = json!(v);
    }
    Ok(())
}
pub(super) async fn start_green(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    live: &mut HashMap<String, Child>,
    doc: &mut Value,
) -> Result<(), Error> {
    let source = database(store, ctx, required(&doc["Local"], "BlueGreenSource")?)?;
    if source["Local"]["Id"] != doc["Local"]["BlueGreenSourceId"] {
        return Err(state("Original blue source no longer exists"));
    }
    mysql::replicas::start(runtime, live, &source, doc).await?;
    runtime.start(live, doc).await?;
    doc["Local"]["Initialized"] = json!(true);
    let status = status_key(doc);
    doc[status] = json!("available");
    save_database(store, ctx, doc)?;
    if cluster(doc) {
        members::start_cluster(runtime, store, ctx, live, doc).await?;
        readers::endpoint(runtime, doc).await?;
    }
    Ok(())
}
async fn provision(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    live: &mut HashMap<String, Child>,
    bg: &mut Value,
) -> Result<(), Error> {
    let mut green = database(store, ctx, required(bg, "Target")?)?;
    start_green(runtime, store, ctx, live, &mut green).await?;
    phase(bg, "AVAILABLE");
    bg["Tasks"][0]["Status"] = json!("COMPLETED");
    persist(store, ctx, bg)
}
async fn close(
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
    if cluster(doc) {
        readers::stop_endpoint(runtime, doc).await?;
        members::stop_cluster(runtime, store, ctx, doc, "stopped").await?;
    }
    Ok(())
}
fn pairs(store: &Store, ctx: &Context, bg: &Value) -> Result<Vec<(Value, Value)>, Error> {
    bg["SwitchoverDetails"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            Ok((
                database(store, ctx, required(row, "SourceMember")?)?,
                database(store, ctx, required(row, "TargetMember")?)?,
            ))
        })
        .collect()
}
fn snapshots(bg: &Value) -> Result<Vec<(Value, Value)>, Error> {
    bg["Local"]["Original"]
        .as_array()
        .ok_or_else(|| runtime_error("Missing switchover recovery state"))?
        .iter()
        .map(|p| Ok((p[0].clone(), p[1].clone())))
        .collect()
}
async fn detach_replication(runtime: &Databases, doc: &Value) -> Result<(), Error> {
    if runtime
        .admin_sql(
            doc,
            "SELECT count(*) FROM performance_schema.replication_connection_configuration",
        )
        .await?
        .trim()
        != "0"
    {
        runtime
            .admin_sql(doc, "STOP REPLICA; RESET REPLICA ALL")
            .await?;
    }
    Ok(())
}
async fn finish_switch(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    live: &mut HashMap<String, Child>,
    bg: &mut Value,
) -> Result<(), Error> {
    if bg["Local"]["Stage"] == "freezing" {
        let mut pair = pairs(store, ctx, bg)?;
        let (blue, green) = &pair[0];
        runtime.start_native(live, blue).await?;
        runtime.start_native(live, green).await?;
        close(runtime, store, ctx, blue).await?;
        close(runtime, store, ctx, green).await?;
        runtime
            .admin_sql(blue, "SET GLOBAL super_read_only=ON")
            .await?;
        runtime
            .admin_sql(green, "SET GLOBAL super_read_only=ON")
            .await?;
        mysql::replicas::catch_up(runtime, blue, green).await?;
        detach_replication(runtime, green).await?;
        for (i, (blue, green)) in pair.iter_mut().enumerate() {
            let original = required(blue, key(blue))?.to_owned();
            let old = required(&bg["Local"]["OldNames"][i], "Name")?;
            rename(ctx, blue, old);
            rename(ctx, green, &original);
            std::mem::swap(&mut blue["Endpoint"], &mut green["Endpoint"]);
            if cluster(blue) {
                std::mem::swap(&mut blue["ReaderEndpoint"], &mut green["ReaderEndpoint"]);
            }
            blue["Local"]["BlueGreenOld"] = json!(true);
            green["Local"]
                .as_object_mut()
                .unwrap()
                .remove("BlueGreenSource");
            green["Local"]
                .as_object_mut()
                .unwrap()
                .remove("BlueGreenSourceId");
            bg["SwitchoverDetails"][i]["SourceMember"] = blue[arn_key(blue)].clone();
            bg["SwitchoverDetails"][i]["TargetMember"] = green[arn_key(green)].clone();
        }
        if cluster(&pair[0].0) {
            let blue_name = pair[0].0["DBClusterIdentifier"].clone();
            let green_name = pair[0].1["DBClusterIdentifier"].clone();
            for (blue, green) in pair.iter_mut().skip(1) {
                blue["DBClusterIdentifier"] = blue_name.clone();
                green["DBClusterIdentifier"] = green_name.clone();
            }
            let blue_members=pair.iter().skip(1).map(|(b,_)|json!({"DBInstanceIdentifier":b["DBInstanceIdentifier"],"IsClusterWriter":true,"DBClusterParameterGroupStatus":"in-sync","PromotionTier":0})).collect::<Vec<_>>();
            let green_members=pair.iter().skip(1).map(|(_,g)|json!({"DBInstanceIdentifier":g["DBInstanceIdentifier"],"IsClusterWriter":true,"DBClusterParameterGroupStatus":"in-sync","PromotionTier":0})).collect::<Vec<_>>();
            pair[0].0["DBClusterMembers"] = json!(blue_members);
            pair[0].1["DBClusterMembers"] = json!(green_members);
            pair[0].0["Local"]["MemberEndpointHosts"] = json!(
                pair.iter()
                    .skip(1)
                    .map(|(b, _)| b["Endpoint"]["Address"].clone())
                    .collect::<Vec<_>>()
            );
            pair[0].1["Local"]["MemberEndpointHosts"] = json!(
                pair.iter()
                    .skip(1)
                    .map(|(_, g)| g["Endpoint"]["Address"].clone())
                    .collect::<Vec<_>>()
            );
        }
        bg["Source"] = pair[0].0[arn_key(&pair[0].0)].clone();
        bg["Target"] = pair[0].1[arn_key(&pair[0].1)].clone();
        bg["Local"]["Stage"] = json!("cutover");
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        for (b, g) in &pair {
            erase(&tx, ctx, b)?;
            erase(&tx, ctx, g)?;
        }
        for (b, g) in &pair {
            save_db(&tx, ctx, b)?;
            save_db(&tx, ctx, g)?;
        }
        save(
            &tx,
            ctx,
            KIND,
            required(bg, "BlueGreenDeploymentIdentifier")?,
            bg,
        )?;
        tx.commit()?;
    }
    let mut blue = database(store, ctx, required(bg, "Source")?)?;
    let mut green = database(store, ctx, required(bg, "Target")?)?;
    runtime.start_native(live, &blue).await?;
    runtime.start_native(live, &green).await?;
    runtime.reload(&blue).await?;
    runtime.reload(&green).await?;
    runtime.start(live, &blue).await?;
    runtime.start(live, &green).await?;
    if cluster(&blue) {
        members::start_cluster(runtime, store, ctx, live, &blue).await?;
        members::start_cluster(runtime, store, ctx, live, &green).await?;
        readers::endpoint(runtime, &blue).await?;
        readers::endpoint(runtime, &green).await?;
    }
    if bg["Local"]["Stage"] != "committed" {
        setting(&mut blue, "BlueGreenFrozen", json!(false));
        setting(&mut green, "BlueGreenFrozen", json!(false));
        phase(bg, "SWITCHOVER_COMPLETED");
        bg["Local"]["Stage"] = json!("committed");
        let saved_pairs = pairs_from_values(store, ctx, bg, &blue, &green)?;
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        proxies::retarget(&tx, ctx, &blue, &green)?;
        for (b, g) in saved_pairs {
            save_db(&tx, ctx, &b)?;
            save_db(&tx, ctx, &g)?;
        }
        save(
            &tx,
            ctx,
            KIND,
            required(bg, "BlueGreenDeploymentIdentifier")?,
            bg,
        )?;
        tx.commit()?;
    }
    runtime
        .admin_sql(
            &green,
            "SET GLOBAL super_read_only=OFF; SET GLOBAL read_only=OFF",
        )
        .await?;
    proxies::refresh_target(store, runtime, ctx, &green).await?;
    bg["Local"].as_object_mut().unwrap().remove("Stage");
    bg["Local"].as_object_mut().unwrap().remove("Original");
    bg["Local"].as_object_mut().unwrap().remove("OldNames");
    persist(store, ctx, bg)
}
fn pairs_from_values(
    store: &Store,
    ctx: &Context,
    bg: &Value,
    blue: &Value,
    green: &Value,
) -> Result<Vec<(Value, Value)>, Error> {
    let mut rows = pairs(store, ctx, bg)?;
    rows[0] = (blue.clone(), green.clone());
    for (b, g) in &mut rows {
        b["Local"]
            .as_object_mut()
            .unwrap()
            .remove("BlueGreenFrozen");
        g["Local"]
            .as_object_mut()
            .unwrap()
            .remove("BlueGreenFrozen");
    }
    Ok(rows)
}
async fn rollback(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    live: &mut HashMap<String, Child>,
    bg: &mut Value,
) -> Result<(), Error> {
    bg["Local"]["Stage"] = json!("rollback");
    persist(store, ctx, bg)?;
    let original = snapshots(bg)?;
    for source in ["Source", "Target"] {
        if let Ok(doc) = database(store, ctx, required(bg, source)?) {
            close(runtime, store, ctx, &doc).await?;
        }
    }
    {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        for (b, g) in &original {
            erase(&tx, ctx, b)?;
            erase(&tx, ctx, g)?;
        }
        for (b, g) in &original {
            save_db(&tx, ctx, b)?;
            save_db(&tx, ctx, g)?;
        }
        tx.commit()?;
    }
    let (blue, green) = &original[0];
    runtime.start_native(live, blue).await?;
    runtime
        .admin_sql(
            blue,
            "SET GLOBAL super_read_only=OFF; SET GLOBAL read_only=OFF",
        )
        .await?;
    runtime.reload(blue).await?;
    runtime.start(live, blue).await?;
    let mut green = green.clone();
    start_green(runtime, store, ctx, live, &mut green).await?;
    runtime.reload(&green).await?;
    if cluster(blue) {
        members::start_cluster(runtime, store, ctx, live, blue).await?;
        readers::endpoint(runtime, blue).await?;
    }
    bg["Source"] = blue[arn_key(blue)].clone();
    bg["Target"] = green[arn_key(&green)].clone();
    for (i, (b, g)) in original.iter().enumerate() {
        bg["SwitchoverDetails"][i]["SourceMember"] = b[arn_key(b)].clone();
        bg["SwitchoverDetails"][i]["TargetMember"] = g[arn_key(g)].clone();
    }
    phase(bg, "SWITCHOVER_FAILED");
    bg["StatusDetails"] =
        json!("Switchover did not commit; original production endpoints and replication restored");
    for k in ["Stage", "Original", "OldNames"] {
        bg["Local"].as_object_mut().unwrap().remove(k);
    }
    persist(store, ctx, bg)
}
async fn remove(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    live: &mut HashMap<String, Child>,
    bg: &mut Value,
) -> Result<(), Error> {
    let id = required(bg, "BlueGreenDeploymentIdentifier")?.to_owned();
    let delete_target = bg["Local"]["DeleteTarget"] == true;
    let mut green = match database(store, ctx, required(bg, "Target")?) {
        Ok(doc) => Some(doc),
        Err(error)
            if matches!(
                error.code.as_str(),
                "DBInstanceNotFound" | "DBClusterNotFoundFault"
            ) =>
        {
            None
        }
        Err(error) => return Err(error),
    };
    if let Some(doc) = green.as_mut() {
        if delete_target {
            close(runtime, store, ctx, doc).await?;
            if let Some(mut child) = live.remove(required(&doc["Local"], "Id")?) {
                stop_child(&mut child).await;
            }
            mysql::fence(runtime, doc).await?;
            runtime.remove(doc).await?;
            let db = store.lock()?;
            for row in bg["SwitchoverDetails"].as_array().unwrap().iter().rev() {
                let (k, n) = resource(ctx, required(row, "TargetMember")?)?;
                db.execute("DELETE FROM rds_resources WHERE account=?1 AND region=?2 AND kind=?3 AND name=?4",params![ctx.account,ctx.region,k,n])?;
            }
        } else if doc["Local"]["BlueGreenDeployment"] == id
            && doc["Local"].get("BlueGreenSource").is_some()
        {
            runtime.start_native(live, doc).await?;
            detach_replication(runtime, doc).await?;
            runtime
                .admin_sql(
                    doc,
                    "SET GLOBAL super_read_only=OFF; SET GLOBAL read_only=OFF",
                )
                .await?;
            for k in ["BlueGreenSource", "BlueGreenSourceId"] {
                doc["Local"].as_object_mut().unwrap().remove(k);
            }
            save_database(store, ctx, doc)?;
            runtime.start(live, doc).await?;
        }
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    for row in bg["SwitchoverDetails"].as_array().unwrap() {
        for key in ["SourceMember", "TargetMember"] {
            let (k, n) = resource(ctx, required(row, key)?)?;
            match load(&tx, ctx, k, n) {
                Ok(mut doc) => {
                    if doc["Local"]["BlueGreenDeployment"] == id {
                        doc["Local"]
                            .as_object_mut()
                            .unwrap()
                            .remove("BlueGreenDeployment");
                        save_db(&tx, ctx, &doc)?;
                    }
                }
                Err(error)
                    if matches!(
                        error.code.as_str(),
                        "DBInstanceNotFound" | "DBClusterNotFoundFault"
                    ) => {}
                Err(error) => return Err(error),
            }
        }
    }
    tx.execute(
        "DELETE FROM rds_resources WHERE account=?1 AND region=?2 AND kind=?3 AND name=?4",
        params![ctx.account, ctx.region, KIND, id],
    )?;
    tx.commit()?;
    Ok(())
}
pub(super) async fn dispatch(
    store: &Store,
    runtime: &Databases,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "DescribeBlueGreenDeployments" {
        let mut rows = if let Some(id) = text(input, "BlueGreenDeploymentIdentifier") {
            vec![deployment(store, ctx, id)?]
        } else {
            list(&*store.lock()?, ctx, KIND)?
        };
        for filter in members(input, "Filters")?.into_values() {
            let key = match required(&filter, "Name")? {
                "blue-green-deployment-identifier" => "BlueGreenDeploymentIdentifier",
                "blue-green-deployment-name" => "BlueGreenDeploymentName",
                "source" => "Source",
                "target" => "Target",
                _ => return Err(invalid("Invalid blue/green filter")),
            };
            let values = members(&filter, "Values")?
                .into_values()
                .map(|v| Ok(required(&v, "Value")?.to_owned()))
                .collect::<Result<Vec<_>, Error>>()?;
            if values.is_empty() {
                return Err(invalid("Filter values cannot be empty"));
            }
            rows.retain(|r| values.iter().any(|v| r[key] == *v));
        }
        return page(
            ctx,
            action,
            input,
            "BlueGreenDeployments",
            rows.into_iter().map(output).collect(),
        );
    }
    for k in input
        .as_object()
        .ok_or_else(|| invalid("Expected Query fields"))?
        .keys()
    {
        let k = k.split('.').next().unwrap();
        let allowed = match action {
            "CreateBlueGreenDeployment" => matches!(
                k,
                "BlueGreenDeploymentName"
                    | "Source"
                    | "TargetEngineVersion"
                    | "TargetDBParameterGroupName"
                    | "TargetDBClusterParameterGroupName"
                    | "TargetDBInstanceClass"
                    | "Tags"
            ),
            "SwitchoverBlueGreenDeployment" => {
                matches!(k, "BlueGreenDeploymentIdentifier" | "SwitchoverTimeout")
            }
            "DeleteBlueGreenDeployment" => {
                matches!(k, "BlueGreenDeploymentIdentifier" | "DeleteTarget")
            }
            _ => false,
        };
        if !allowed && !matches!(k, "Action" | "Version") {
            return Err(Error::unsupported(&format!("RDS {action} {k}")));
        }
    }
    let mut live = runtime.children.lock().await;
    if action == "CreateBlueGreenDeployment" {
        let n = required(input, "BlueGreenDeploymentName")?;
        if n.len() > 60
            || !n.as_bytes()[0].is_ascii_alphabetic()
            || n.ends_with('-')
            || n.contains("--")
            || !n.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
        {
            return Err(invalid("Invalid BlueGreenDeploymentName"));
        }
        let mut blue = database(store, ctx, required(input, "Source")?)?;
        let id = format!("bgd-{}", uuid::Uuid::new_v4().simple());
        let suffix = &id[id.len() - 6..];
        let original = required(&blue, key(&blue))?.to_owned();
        let target = format!("{}-green-{suffix}", &original[..original.len().min(50)]);
        let mut bg = {
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            supported(&tx, ctx, &blue)?;
            if let Some(owner) = text(&blue["Local"], "BlueGreenDeployment") {
                let existing = load(&tx, ctx, KIND, owner)?;
                if existing["Status"] != "SWITCHOVER_COMPLETED" {
                    return Err(state(
                        "Source is already owned by an active blue/green deployment",
                    ));
                }
            }

            for existing in list(&tx, ctx, KIND)? {
                if existing["BlueGreenDeploymentName"] == n {
                    return Err(Error::new(
                        "BlueGreenDeploymentAlreadyExistsFault",
                        "Deployment name already exists",
                    ));
                }
                if existing["Source"] == blue[arn_key(&blue)]
                    && existing["Status"] != "SWITCHOVER_COMPLETED"
                {
                    return Err(state("Source already belongs to a blue/green deployment"));
                }
            }
            if let Some(version) = text(input, "TargetEngineVersion") {
                if blue["EngineVersion"] != version {
                    return Err(Error::unsupported(
                        "Blue/green upgrades across different native MySQL versions",
                    ));
                }
            }
            if cluster(&blue) && input.get("TargetDBParameterGroupName").is_some()
                || !cluster(&blue) && input.get("TargetDBClusterParameterGroupName").is_some()
            {
                return Err(Error::unsupported(
                    "Target parameter group for a different resource type",
                ));
            }
            absent(&tx, ctx, kind(&blue), &target)?;
            let mut green = copy(runtime, ctx, &blue, &target)?;
            parameters_target(&tx, ctx, input, &mut green)?;
            setting(&mut green, "BlueGreenSource", blue[arn_key(&blue)].clone());
            setting(&mut green, "BlueGreenSourceId", blue["Local"]["Id"].clone());
            setting(&mut blue, "BlueGreenDeployment", json!(id));
            setting(&mut green, "BlueGreenDeployment", json!(id));
            let mut details = vec![
                json!({"SourceMember":blue[arn_key(&blue)],"TargetMember":green[arn_key(&green)],"Status":"PROVISIONING"}),
            ];
            for member in blue["DBClusterMembers"].as_array().into_iter().flatten() {
                let mut original_member =
                    load(&tx, ctx, "db", required(member, "DBInstanceIdentifier")?)?;
                let original_name = required(&original_member, "DBInstanceIdentifier")?;
                let member_name = format!(
                    "{}-green-{suffix}",
                    &original_name[..original_name.len().min(50)]
                );
                absent(&tx, ctx, "db", &member_name)?;
                let mut cloned = copy(runtime, ctx, &original_member, &member_name)?;
                cloned["DBClusterIdentifier"] = green["DBClusterIdentifier"].clone();
                setting(&mut cloned, "ClusterId", green["Local"]["Id"].clone());
                setting(&mut original_member, "BlueGreenDeployment", json!(id));
                setting(&mut cloned, "BlueGreenDeployment", json!(id));
                green["DBClusterMembers"] = json!([{"DBInstanceIdentifier":member_name,"IsClusterWriter":true,"DBClusterParameterGroupStatus":"in-sync","PromotionTier":member["PromotionTier"]}]);
                green["Local"]["MemberEndpointHosts"] = json!([cloned["Endpoint"]["Address"]]);
                details.push(json!({"SourceMember":original_member["DBInstanceArn"],"TargetMember":cloned["DBInstanceArn"],"Status":"PROVISIONING"}));
                save_db(&tx, ctx, &original_member)?;
                save_db(&tx, ctx, &cloned)?;
            }
            let bg = json!({"BlueGreenDeploymentIdentifier":id,"BlueGreenDeploymentName":n,"Source":blue[arn_key(&blue)],"Target":green[arn_key(&green)],"SwitchoverDetails":details,"Tasks":[{"Name":"CREATING_READ_REPLICA_OF_SOURCE","Status":"IN_PROGRESS"}],"Status":"PROVISIONING","CreateTime":chrono::Utc::now().to_rfc3339(),"Tags":tags(input)?,"Local":{}});
            save_db(&tx, ctx, &blue)?;
            save_db(&tx, ctx, &green)?;
            save(&tx, ctx, KIND, &id, &bg)?;
            tx.commit()?;
            bg
        };
        if let Err(error) = provision(runtime, store, ctx, &mut live, &mut bg).await {
            bg["Status"] = json!("INVALID_CONFIGURATION");
            bg["StatusDetails"] = json!(error.message);
            bg["Tasks"][0]["Status"] = json!("FAILED");
            persist(store, ctx, &bg)?;
            return Err(error);
        }
        return Ok(json!({"BlueGreenDeployment":output(bg)}));
    }
    let mut bg = deployment(
        store,
        ctx,
        required(input, "BlueGreenDeploymentIdentifier")?,
    )?;
    if action == "DeleteBlueGreenDeployment" {
        if bg["Status"] == "SWITCHOVER_IN_PROGRESS" {
            return Err(state("Switchover is in progress"));
        }
        let delete = clusters::boolean(input, "DeleteTarget", false)?;
        if delete && bg["Status"] == "SWITCHOVER_COMPLETED" {
            return Err(invalid(
                "DeleteTarget cannot delete the new production environment",
            ));
        }
        bg["Status"] = json!("DELETING");
        bg["DeleteTime"] = json!(chrono::Utc::now().to_rfc3339());
        bg["Local"]["DeleteTarget"] = json!(delete);
        persist(store, ctx, &bg)?;
        remove(runtime, store, ctx, &mut live, &mut bg).await?;
        return Ok(json!({"BlueGreenDeployment":output(bg)}));
    }
    if action != "SwitchoverBlueGreenDeployment" {
        return Err(Error::unsupported(action));
    }
    if !matches!(text(&bg, "Status"), Some("AVAILABLE" | "SWITCHOVER_FAILED")) {
        return Err(state("Deployment is not ready to switch over"));
    }
    let seconds = text(input, "SwitchoverTimeout")
        .unwrap_or("300")
        .parse::<i32>()
        .ok()
        .filter(|v| (30..=3600).contains(v))
        .ok_or_else(|| invalid("SwitchoverTimeout must be 30 to 3600 seconds"))?;
    let mut pairs = pairs(store, ctx, &bg)?;
    supported(&*store.lock()?, ctx, &pairs[0].0)?;
    supported(&*store.lock()?, ctx, &pairs[0].1)?;
    let mut old_names = Vec::new();
    for (blue, green) in &pairs {
        if blue["Local"]["BlueGreenDeployment"] != bg["BlueGreenDeploymentIdentifier"]
            || green["Local"]["BlueGreenDeployment"] != bg["BlueGreenDeploymentIdentifier"]
        {
            return Err(state("Deployment resource ownership changed"));
        }
        if blue[status_key(blue)] != "available" || green[status_key(green)] != "available" {
            return Err(state("Both environments must be available"));
        }
        let n = required(blue, key(blue))?;
        let mut old = None;
        for i in 1..1000 {
            let candidate = format!("{}-old{i}", &n[..n.len().min(55)]);
            match load(&*store.lock()?, ctx, kind(blue), &candidate) {
                Ok(_) => {}
                Err(error)
                    if matches!(
                        error.code.as_str(),
                        "DBInstanceNotFound" | "DBClusterNotFoundFault"
                    ) =>
                {
                    old = Some(candidate);
                    break;
                }
                Err(error) => return Err(error),
            }
        }
        old_names.push(
            json!({"Name":old.ok_or_else(||state("No old-environment identifier is available"))?}),
        );
    }
    bg["Local"]["Original"] = json!(pairs.iter().map(|(b, g)| json!([b, g])).collect::<Vec<_>>());
    bg["Local"]["OldNames"] = json!(old_names);
    bg["Local"]["Stage"] = json!("freezing");
    bg["Local"]["Deadline"] =
        json!((chrono::Utc::now() + chrono::Duration::seconds(seconds as i64)).to_rfc3339());
    phase(&mut bg, "SWITCHOVER_IN_PROGRESS");
    {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        for (b, g) in &mut pairs {
            setting(b, "BlueGreenFrozen", json!(true));
            setting(g, "BlueGreenFrozen", json!(true));
            save_db(&tx, ctx, b)?;
            save_db(&tx, ctx, g)?;
        }
        save(
            &tx,
            ctx,
            KIND,
            required(&bg, "BlueGreenDeploymentIdentifier")?,
            &bg,
        )?;
        tx.commit()?;
    }
    let result = tokio::time::timeout(
        Duration::from_secs(seconds as u64),
        finish_switch(runtime, store, ctx, &mut live, &mut bg),
    )
    .await;
    match result {
        Ok(Ok(())) => Ok(json!({"BlueGreenDeployment":output(bg)})),
        error => {
            // Reload durable phase: a failed SQLite commit must never be treated
            // as a committed native cutover merely because the local Value changed.
            let mut current =
                deployment(store, ctx, required(&bg, "BlueGreenDeploymentIdentifier")?)?;
            if current["Local"]["Stage"] != "committed" {
                rollback(runtime, store, ctx, &mut live, &mut current).await?;
            }
            Err(match error {
                _ if current["Local"]["Stage"] == "committed" => {
                    state("Cutover committed; endpoint publication will resume")
                }
                Ok(Err(e)) => e,
                _ => state("Switchover timed out; original production environment restored"),
            })
        }
    }
}
pub(super) async fn recover(
    runtime: &Databases,
    store: &Store,
    live: &mut HashMap<String, Child>,
) -> Result<(), Error> {
    let rows = {
        let db = store.lock()?;
        let mut q = db.prepare(
            "SELECT account,region,document FROM rds_resources WHERE kind='blue-green-deployment'",
        )?;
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
        let mut bg: Value = serde_json::from_str(&raw)?;
        let result = async {
            if bg["Status"] == "DELETING" {
                remove(runtime, store, &ctx, live, &mut bg).await
            } else if bg["Local"]["Stage"] == "rollback" {
                rollback(runtime, store, &ctx, live, &mut bg).await
            } else if bg["Local"].get("Stage").is_some() {
                if bg["Local"]["Stage"] != "committed"
                    && crate::rds::backups::time(&bg["Local"]["Deadline"])
                        .is_ok_and(|t| t < chrono::Utc::now())
                {
                    rollback(runtime, store, &ctx, live, &mut bg).await
                } else {
                    finish_switch(runtime, store, &ctx, live, &mut bg).await
                }
            } else if matches!(
                text(&bg, "Status"),
                Some("PROVISIONING" | "AVAILABLE" | "SWITCHOVER_FAILED")
            ) {
                let mut green = database(store, &ctx, required(&bg, "Target")?)?;
                if bg["Status"] == "PROVISIONING" {
                    provision(runtime, store, &ctx, live, &mut bg).await
                } else {
                    if live
                        .get_mut(required(&green["Local"], "Id")?)
                        .is_some_and(|child| child.try_wait().is_ok_and(|state| state.is_none()))
                    {
                        Ok(())
                    } else {
                        start_green(runtime, store, &ctx, live, &mut green).await
                    }
                }
            } else {
                Ok(())
            }
        }
        .await;
        if let Err(error) = result {
            tracing::warn!(%error,"Native blue/green operation remains recoverable");
        }
    }
    Ok(())
}
