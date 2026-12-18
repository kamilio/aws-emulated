//! Stable PostgreSQL TCP listeners for Aurora members and RDS proxies.
use super::*;
use tokio::task::{JoinHandle, JoinSet};

// All endpoints of a proxy share counts by physical target. Each passthrough
// connection pins a backend until its task ends, including on cancellation.
type Counts = tokio::sync::watch::Sender<BTreeMap<u16, usize>>;

#[derive(Clone)]
pub(super) struct Budget {
    counts: Counts,
    route: tokio::sync::watch::Receiver<Vec<u16>>,
}

pub(super) struct Session {
    counts: Counts,
    pub(super) port: u16,
}
impl Drop for Session {
    fn drop(&mut self) {
        self.counts.send_modify(|active| {
            if let Some(count) = active.get_mut(&self.port) {
                *count -= 1;
                if *count == 0 { active.remove(&self.port); }
            }
        });
    }
}

pub(super) fn try_borrow(budget: &Budget, port: u16, settings: &Value) -> Option<Session> {
    let limit = settings["Limit"].as_u64()? as usize;
    let ports = budget.route.borrow();
    let mut selected = None;
    // Keep round-robin preference, but reserve a free slot on any current reader.
    budget.counts.send_if_modified(|active| {
        let available = |p: &u16| *p != 0 && active.get(p).copied().unwrap_or(0) < limit;
        selected = ports.iter().copied().find(|p| *p == port && available(p))
            .or_else(|| ports.iter().copied().find(available));
        if let Some(port) = selected {
            *active.entry(port).or_default() += 1;
        }
        false // Only releases, routing and settings changes can admit another waiter.
    });
    selected.map(|port| Session { counts: budget.counts.clone(), port })
}

pub(super) async fn borrow(
    mut budget: Budget, port: u16, mut settings: tokio::sync::watch::Receiver<Value>,
) -> Option<Session> {
    let mut released = budget.counts.subscribe();
    let seconds = settings.borrow()["ConnectionBorrowTimeout"].as_u64().unwrap_or(120);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(seconds);
    loop {
        released.borrow_and_update();
        if budget.route.borrow_and_update().is_empty() { return None; }
        if let Some(session) = try_borrow(&budget, port, &settings.borrow_and_update()) {
            return Some(session);
        }
        if tokio::time::Instant::now() >= deadline { return None; }
        tokio::select! {
            _ = tokio::time::sleep_until(deadline) => return None,
            _ = released.changed() => (),
            result = budget.route.changed() => result.ok()?,
            result = settings.changed() => result.ok()?,
        }
    }
}

pub(super) struct Relay {
    budget: Option<Counts>,
    task: JoinHandle<()>,
    initialization: tokio::sync::watch::Sender<Value>,
    pub(super) targets: tokio::sync::watch::Sender<Vec<u16>>,
}
impl Drop for Relay {
    fn drop(&mut self) {
        self.task.abort();
    }
}
fn state_error(message: &str) -> Error {
    Error::new("InvalidDBInstanceState", message)
}
fn parameter_group(cluster: &Value) -> Result<String, Error> {
    Ok(format!("default.{}",mysql::family(required(cluster,"Engine")?,required(cluster,"EngineVersion")?)))
}
pub(super) fn parent(db: &Connection, ctx: &Context, doc: &Value) -> Result<Value, Error> {
    let cluster = load(db, ctx, "cluster", required(doc, "DBClusterIdentifier")?)?;
    if cluster["Local"]["Id"] != doc["Local"]["ClusterId"] {
        return Err(state_error("The original DB cluster no longer exists"));
    }
    Ok(cluster)
}
pub(super) fn handles(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<bool, Error> {
    if action == "CreateDBInstance" {
        return Ok(input.get("DBClusterIdentifier").is_some());
    }
    if !matches!(
        action,
        "ModifyDBInstance"
            | "DeleteDBInstance"
            | "StopDBInstance"
            | "StartDBInstance"
            | "RebootDBInstance"
    ) {
        return Ok(false);
    }
    Ok(load(
        db,
        ctx,
        "db",
        &instance_name(ctx, required(input, "DBInstanceIdentifier")?)?,
    )?
    .get("DBClusterIdentifier")
    .is_some())
}
pub(super) fn target_port(cluster: &Value, member: &Value) -> Result<u16, Error> {
    if readers::writer(cluster, member) || global::secondary(cluster) {
        Ok(native_port(cluster)? as u16)
    } else {
        readers::selected(cluster, member).and_then(|reader| reader["Port"].as_u64())
            .map(|port| port as u16).ok_or_else(|| runtime_error("Reader is not available"))
    }
}
fn address(runtime: &Databases, member: &Value) -> Result<IpAddr, Error> {
    if member["Local"]["PublicEndpoint"] == true {
        required(&member["Endpoint"], "Address")?.parse().map_err(runtime_error)
    } else { Ok(runtime.bind) }
}
pub(super) fn running(runtime: &Databases, doc: &Value) -> Result<bool, Error> {
    Ok(runtime
        .relays
        .lock()
        .map_err(runtime_error)?
        .get(required(&doc["Local"], "Id")?)
        .is_some_and(|relay| !relay.task.is_finished()))
}
pub(super) fn start(
    runtime: &Databases,
    doc: &Value,
    bind: IpAddr,
    ports: Vec<u16>,
    route_cancellation: bool,
) -> Result<(), Error> {
    let mut initialization = doc["ConnectionPoolConfig"].clone();
    if let Some(timeout) = doc.get("IdleClientTimeout") {
        initialization["IdleClientTimeout"] = timeout.clone();
        initialization["Limit"] = doc["Local"]["Limit"].clone();
    }
    let mut relays = runtime.relays.lock().map_err(runtime_error)?;
    let id = required(&doc["Local"], "Id")?;
    if let Some(relay) = relays.get(id).filter(|relay| !relay.task.is_finished()) {
        relay.targets.send_if_modified(|current| {
            if *current == ports { return false; }
            *current = ports;
            true
        });
        relay.initialization.send_if_modified(|current| {
            if *current == initialization { return false; }
            *current = initialization;
            true
        });
        return Ok(());
    }
    let budget = text(&doc["Local"], "ProxyPrefix").map(|prefix| {
        relays.iter().find_map(|(id, relay)| {
            if id.starts_with(prefix) { relay.budget.clone() } else { None }
        }).unwrap_or_else(|| tokio::sync::watch::channel(BTreeMap::new()).0)
    });
    let shared = budget.clone();
    let listener = TcpListener::bind((bind, native_port(doc)? as u16)).map_err(runtime_error)?;
    listener.set_nonblocking(true).map_err(runtime_error)?;
    let listener = tokio::net::TcpListener::from_std(listener).map_err(runtime_error)?;
    let address = if runtime.bind.is_unspecified() {
        if runtime.bind.is_ipv6() {
            "::1".parse::<IpAddr>().unwrap()
        } else {
            "127.0.0.1".parse().unwrap()
        }
    } else {
        runtime.bind
    };
    let (targets, route) = tokio::sync::watch::channel(ports);
    let (initialization, settings) = tokio::sync::watch::channel(initialization);
    let require_tls = doc["RequireTLS"] == true;
    let mysql = mysql::engine(doc) || doc["EngineFamily"] == "MYSQL";
    let certificates = runtime.certificates.clone();
    let task = tokio::spawn(async move {
        let mut connections = JoinSet::new();
        let mut active = BTreeMap::<u16, usize>::new();
        let mut next = 0usize;
        loop {
            tokio::select! {
                finished = connections.join_next(), if !connections.is_empty() => {
                    if let Some(Ok(Some(port))) = finished {
                        if let Some(count) = active.get_mut(&port) {
                            *count -= 1;
                            if *count == 0 { active.remove(&port); }
                        }
                    }
                },
                accepted = listener.accept() => {
                    let Ok((client, _)) = accepted else { break };
                    let ports = route.borrow().clone();
                    let selected = if ports.is_empty() { None } else {
                        let port = ports[next % ports.len()];
                        next = next.wrapping_add(1);
                        Some(port)
                    };
                    // A CancelRequest uses a new connection. Forward its native
                    // PID/secret to current targets and members with live sessions,
                    // including sessions retained across membership changes.
                    let cancel_ports = ports.into_iter().chain(active.keys().copied()).collect::<BTreeSet<_>>();
                    if let Some(port) = selected { *active.entry(port).or_default() += 1; }
                    let certificates = certificates.clone();
                    let initialization = settings.clone();
                    let budget = shared.clone().map(|counts| Budget { counts, route: route.clone() });
                    connections.spawn(async move {
                        if mysql {
                            let _ = mysql::transport::forward(client,address,selected,require_tls,certificates,initialization,budget).await;
                        } else {
                            let _ = transport::forward(client,address,selected,cancel_ports,require_tls,route_cancellation,certificates,initialization,budget).await;
                        }
                        selected
                    });
                }
            }
        }
    });
    relays.insert(id.to_owned(), Relay { task, targets, initialization, budget });
    Ok(())
}
pub(super) async fn stop(runtime: &Databases, id: &str) -> Result<(), Error> {
    let relay = runtime.relays.lock().map_err(runtime_error)?.remove(id);
    if let Some(mut relay) = relay {
        relay.task.abort();
        let _ = (&mut relay.task).await;
    }
    Ok(())
}
pub(super) async fn stop_all(runtime: &Databases) {
    let relays = std::mem::take(
        &mut *runtime
            .relays
            .lock()
            .unwrap_or_else(|error| error.into_inner()),
    );
    for (_, mut relay) in relays {
        relay.task.abort();
        let _ = (&mut relay.task).await;
    }
}
fn tier(input: &Value, default: u64) -> Result<u64, Error> {
    text(input, "PromotionTier")
        .map(|value| {
            value
                .parse::<u64>()
                .ok()
                .filter(|value| *value <= 15)
                .ok_or_else(|| invalid("PromotionTier must be 0 to 15"))
        })
        .unwrap_or(Ok(default))
}
fn membership(db: &Connection, ctx: &Context, doc: &Value, deleting: bool) -> Result<(), Error> {
    let mut cluster = parent(db, ctx, doc)?;
    let name = required(doc, "DBInstanceIdentifier")?;
    if deleting { custom_endpoints::remove_member(db, ctx, &cluster["Local"]["Id"], name)?; }
    let secondary = global::secondary(&cluster);
    let values = cluster["DBClusterMembers"]
        .as_array_mut()
        .ok_or_else(|| runtime_error("Invalid cluster membership"))?;
    if deleting {
        values.retain(|member| member["DBInstanceIdentifier"] != name);
    } else if let Some(member) = values
        .iter_mut()
        .find(|member| member["DBInstanceIdentifier"] == name)
    {
        member["PromotionTier"] = doc["PromotionTier"].clone();
    } else {
        values.push(json!({"DBInstanceIdentifier":name,"IsClusterWriter":values.is_empty(),"PromotionTier":doc["PromotionTier"],"DBClusterParameterGroupStatus":"in-sync"}));
    }
    if !values.is_empty() && !values.iter().any(|value| value["IsClusterWriter"] == true) {
        let mut preferred = None;
        for (index, member) in values.iter().enumerate() {
            let instance = load(db, ctx, "db", required(member, "DBInstanceIdentifier")?)?;
            let rank = (instance["DBInstanceStatus"] != "available", member["PromotionTier"].as_u64().unwrap_or(1));
            if preferred.is_none_or(|(_, previous)| rank < previous) {
                preferred = Some((index, rank));
            }
        }
        values[preferred.expect("nonempty members").0]["IsClusterWriter"] = json!(true);
    }
    if secondary {for member in values.iter_mut(){member["IsClusterWriter"]=json!(false);}}
    if deleting {
        // Persist retirement with membership removal so recreating a name cannot
        // reattach its old physical standby after interrupted cleanup.
        let writer = values.iter().find(|member| member["IsClusterWriter"] == true)
            .map(|member| member["DBInstanceIdentifier"].clone());
        if let Some(readers) = cluster["Local"]["Readers"].as_object_mut() {
            for (id, reader) in readers {
                if doc["Local"]["Id"] == *id || writer.as_ref() == Some(&reader["Member"]) {
                    reader["Retired"] = json!(true);
                }
            }
        }
    }
    cluster["Local"]["MemberEndpointHosts"] = json!(cluster["DBClusterMembers"].as_array().unwrap().iter().map(|member| {
        load(db, ctx, "db", required(member, "DBInstanceIdentifier")?)
            .map(|doc| doc["Endpoint"]["Address"].clone())
    }).collect::<Result<Vec<_>, Error>>()?);
    parameters::status(&mut cluster);
    save(
        db,
        ctx,
        "cluster",
        required(&cluster, "DBClusterIdentifier")?,
        &cluster,
    )
}
fn create(
    db: &Connection,
    runtime: &Databases,
    ctx: &Context,
    input: &Value,
) -> Result<Value, Error> {
    let name = name(input, "DBInstanceIdentifier")?;
    if name.len() > 63 {
        return Err(invalid("DBInstanceIdentifier cannot exceed 63 characters"));
    }
    absent(db, ctx, "db", &name)?;
    let cluster = load(
        db,
        ctx,
        "cluster",
        &clusters::cluster_name(ctx, required(input, "DBClusterIdentifier")?)?,
    )?;
    if cluster["ClusterScalabilityType"] == "limitless" {
        return Err(Error::new("InvalidDBClusterStateFault", "Limitless clusters use DB shard groups instead of DB instances"));
    }
    if cluster["Status"] != "available" {
        return Err(Error::new(
            "InvalidDBClusterStateFault",
            "Cluster must be available",
        ));
    }
    if input.get("MasterUsername").is_some() || input.get("MasterUserPassword").is_some() {
        return Err(Error::new(
            "InvalidParameterCombination",
            "Set master credentials on the DB cluster",
        ));
    }
    if cluster["Engine"] != required(input, "Engine")? {
        return Err(invalid("Engine must match the DB cluster"));
    }
    if text(input, "EngineVersion").is_some_and(|v| {
        cluster["EngineVersion"] != v
            && !(mysql::engine(&cluster) && cluster["EngineVersion"].as_str().is_some_and(|current|current.starts_with(&format!("{v}."))))
            && cluster["EngineVersion"]
                .as_str()
                .and_then(|s| s.split('.').next())
                != Some(v)
    }) {
        return Err(invalid("EngineVersion must match the DB cluster"));
    }
    if cluster["EngineMode"]=="serverless" { return Err(Error::new("InvalidDBClusterStateFault","Serverless v1 clusters manage capacity without DB instance members")); }
    let class = required(input, "DBInstanceClass")?;
    if cluster.get("DBClusterGroupIdentifier").is_some() && class.starts_with("db.t") {
        return Err(invalid("Cluster groups do not support burstable instances"));
    }
    if class == "db.serverless" && cluster.get("ServerlessV2ScalingConfiguration").is_none() {
        return Err(Error::new("InvalidParameterCombination", "Configure the cluster ServerlessV2ScalingConfiguration before creating a db.serverless member"));
    }
    if !class.starts_with("db.") {
        return Err(invalid("DBInstanceClass must start with db."));
    }
    let parameter_group = parameter_group(&cluster)?;
    for (key, value) in input
        .as_object()
        .ok_or_else(|| invalid("Expected Query fields"))?
    {
        match key.split('.').next().unwrap_or(key) {
            "Action"
            | "Version"
            | "DBInstanceIdentifier"
            | "DBClusterIdentifier"
            | "DBInstanceClass"
            | "CACertificateIdentifier"
            | "Engine"
            | "EngineVersion"
            | "Tags"
            | "PromotionTier"
            | "AvailabilityZone"
            | "PubliclyAccessible"
            | "AutoMinorVersionUpgrade"
            | "CopyTagsToSnapshot"
            | "PreferredMaintenanceWindow" => {}
            "DBSubnetGroupName" if *value == cluster["DBSubnetGroup"] => {}
            "DBParameterGroupName" => {
                if value != &parameter_group {
                    return Err(invalid(
                        "Parameter group must match the cluster engine version",
                    ));
                }
            }
            "StorageEncrypted" => {
                if clusters::boolean(input,key,false)? != (cluster["StorageEncrypted"] == true) {
                    return Err(Error::new("InvalidParameterCombination","StorageEncrypted is inherited from the cluster"));
                }
            }
            "MonitoringInterval" if value == "0" => {}
            "EnablePerformanceInsights"
            | "MultiAZ"
            | "EnableIAMDatabaseAuthentication"
                if value == "false" => {}
            _ => {
                return Err(Error::unsupported(&format!(
                    "Aurora CreateDBInstance {key}"
                )));
            }
        }
    }
    let zone = text(input, "AvailabilityZone")
        .unwrap_or_else(|| cluster["AvailabilityZones"][0].as_str().unwrap_or(""));
    if !cluster["AvailabilityZones"]
        .as_array()
        .is_some_and(|zones| zones.iter().any(|value| value == zone))
    {
        return Err(invalid("AvailabilityZone must belong to the cluster"));
    }
    let port = TcpListener::bind((runtime.bind, 0))
        .map_err(runtime_error)?
        .local_addr()
        .map_err(runtime_error)?
        .port();
    maintenance::windows::validate(required(&cluster, "PreferredBackupWindow")?, text(input, "PreferredMaintenanceWindow").unwrap_or(required(&cluster, "PreferredMaintenanceWindow")?))?;
    let mut doc = json!({"DBInstanceIdentifier":name,"DBInstanceArn":arn(ctx,"db",&name),"DbiResourceId":format!("db-{}",uuid::Uuid::new_v4().simple().to_string().to_uppercase()),
        "DBInstanceStatus":"creating","DBClusterIdentifier":cluster["DBClusterIdentifier"],"DBInstanceClass":class,"Engine":cluster["Engine"],"EngineVersion":cluster["EngineVersion"],
        "MasterUsername":cluster["MasterUsername"],"Endpoint":{"Address":runtime.host,"Port":port,"HostedZoneId":"LOCAL"},"AvailabilityZone":zone,"PromotionTier":tier(input,1)?,
        "DBParameterGroups":[{"DBParameterGroupName":parameter_group,"ParameterApplyStatus":"in-sync"}],"VpcSecurityGroups":cluster["VpcSecurityGroups"],"DBSecurityGroups":[],"OptionGroupMemberships":[],
        "PendingModifiedValues":{},"ReadReplicaDBInstanceIdentifiers":[],"ReadReplicaDBClusterIdentifiers":[],"MultiAZ":false,"AllocatedStorage":1,"StorageType":"aurora","StorageEncrypted":cluster["StorageEncrypted"],
        "IAMDatabaseAuthenticationEnabled":false,"PerformanceInsightsEnabled":false,"MonitoringInterval":0,"NetworkType":"IPV4","LicenseModel":if mysql::engine(&cluster) {"general-public-license"} else {"postgresql-license"},"InstanceCreateTime":chrono::Utc::now().to_rfc3339(),
        "PreferredMaintenanceWindow":text(input,"PreferredMaintenanceWindow").map(Value::from).unwrap_or_else(||cluster["PreferredMaintenanceWindow"].clone()),"PreferredBackupWindow":cluster["PreferredBackupWindow"],"BackupRetentionPeriod":cluster["BackupRetentionPeriod"],"Tags":tags(input)?,
        "Local":{"Id":uuid::Uuid::new_v4().to_string(),"ClusterId":cluster["Local"]["Id"]}});
    if cluster["Local"].get("NativePort").is_some() {
        doc["Endpoint"]["Port"] = cluster["Port"].clone();
        doc["Endpoint"]["Address"] = json!(loopback_address(cluster["Port"].as_u64().unwrap() as u16)?);
        doc["Local"]["PublicEndpoint"] = json!(true);
    }
    for (key, default) in [
        ("PubliclyAccessible", false),
        ("AutoMinorVersionUpgrade", true),
        ("CopyTagsToSnapshot", false),
    ] {
        doc[key] = json!(clusters::boolean(input, key, default)?);
    }
    if let Some(database) = cluster.get("DatabaseName") {
        doc["DBName"] = database.clone();
    }
    if let Some(group) = cluster["Local"].get("SubnetGroup") {
        if !group["Subnets"].as_array().is_some_and(|subnets| subnets.iter().any(|subnet|
            subnet["SubnetAvailabilityZone"]["Name"] == zone)) {
            return Err(invalid("AvailabilityZone must have a subnet in the cluster subnet group"));
        }
        doc["DBSubnetGroup"] = public(group.clone());
    }
    for key in [
        "NetworkToken",
        "ServiceRoleToken",
        "ServiceRoleId",
        "ServiceRoleArn",
    ] {
        if let Some(value) = cluster["Local"].get(key) {
            doc["Local"][key] = value.clone();
        }
    }
    certificates::apply(db, ctx, input, &mut doc)?;
    save(db, ctx, "db", &name, &doc)?;
    membership(db, ctx, &doc, false)?;
    Ok(doc)
}
pub(super) async fn finish(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    live: &mut HashMap<String, Child>,
    doc: &mut Value,
) -> Result<(), Error> {
    let id = required(&doc["Local"], "Id")?.to_owned();
    if doc["DBInstanceStatus"] == "deleting" {
        stop(runtime, &id).await?;
        {
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            membership(&tx, ctx, doc, true)?;
            tx.execute(
            "DELETE FROM rds_resources WHERE account=?1 AND region=?2 AND kind='db' AND name=?3",
            params![
                ctx.account,
                ctx.region,
                required(doc, "DBInstanceIdentifier")?
            ],
        )?;
            tx.commit()?;
        }
        let mut cluster = parent(&*store.lock()?, ctx, doc)?;
        readers::prune(runtime, store, ctx, live, &mut cluster).await?;
        if cluster["Status"] == "available" {
            let remaining = list(&*store.lock()?, ctx, "db")?;
            for mut member in remaining.into_iter().filter(|member| {
                member["Local"]["ClusterId"] == cluster["Local"]["Id"]
                    && readers::writer(&cluster, member)
            }) {
                let port = native_port(&cluster)? as u16;
                let changed = runtime
                    .relays
                    .lock()
                    .map_err(runtime_error)?
                    .get(required(&member["Local"], "Id")?)
                    .is_some_and(|relay| relay.targets.borrow().as_slice() != [port]);
                if changed {
                    stop(runtime, required(&member["Local"], "Id")?).await?;
                    if let Err(error) = start(runtime, &member, address(runtime, &member)?, vec![port], false) {
                        member["DBInstanceStatus"] = json!("failed");
                        save_database(store, ctx, &member)?;
                        return Err(error);
                    }
                }
            }
        }
        readers::endpoint(runtime, &cluster).await?;
        custom_endpoints::reconcile_cluster(store, runtime, ctx, &cluster).await?;
        return Ok(());
    }
    let mut cluster = parent(&*store.lock()?, ctx, doc)?;
    // Older versions advertised the 16 family even for a PostgreSQL 17 member.
    doc["DBParameterGroups"][0]["DBParameterGroupName"] = json!(parameter_group(&cluster)?);
    if cluster["Status"] == "stopped" || cluster["Status"] == "stopping" {
        stop(runtime, &id).await?;
        doc["DBInstanceStatus"] = json!("stopped");
        return save_database(store, ctx, doc);
    }
    if cluster["Status"] != "available" {
        return Err(state_error("Cluster is not available"));
    }
    if doc["DBInstanceStatus"] == "rebooting" {
        stop(runtime, &id).await?;
        if !readers::writer(&cluster, doc)
            && let Some(reader) = readers::selected(&cluster, doc)
            && let Some(mut child) = live.remove(required(reader, "Id")?)
        { stop_child(&mut child).await; }
    }
    runtime.start(live, &cluster).await?;
    if doc["Local"]["PublicEndpoint"] == true && doc["Local"]["CertificateReady"] != true {
        runtime.reload(&cluster).await?;
        readers::reload(runtime, &cluster).await?;
        doc["Local"]["CertificateReady"] = json!(true);
    }
    let port = if readers::writer(&cluster, doc) || global::secondary(&cluster) {
        native_port(&cluster)? as u16
    } else {
        readers::start(runtime, store, ctx, live, &mut cluster, doc).await?
    };
    let changed = runtime
        .relays
        .lock()
        .map_err(runtime_error)?
        .get(&id)
        .is_some_and(|relay| relay.targets.borrow().as_slice() != [port]);
    if changed {
        stop(runtime, &id).await?;
    }
    if let Err(error) = start(runtime, doc, address(runtime, doc)?, vec![port], false) {
        doc["DBInstanceStatus"] = json!("failed");
        save_database(store, ctx, doc)?;
        return Err(error);
    }
    readers::endpoint(runtime, &cluster).await?;
    doc["DBInstanceStatus"] = json!("available");
    save_database(store, ctx, doc)?;
    custom_endpoints::reconcile_cluster(store, runtime, ctx, &cluster).await
}
pub(super) async fn stop_cluster(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    cluster: &Value,
    status: &str,
) -> Result<(), Error> {
    let docs = list(&*store.lock()?, ctx, "db")?;
    for mut doc in docs
        .into_iter()
        .filter(|doc| doc["Local"]["ClusterId"] == cluster["Local"]["Id"])
    {
        stop(runtime, required(&doc["Local"], "Id")?).await?;
        if doc["DBInstanceStatus"] != "deleting" {
            doc["DBInstanceStatus"] = json!(status);
            save_database(store, ctx, &doc)?;
        }
    }
    Ok(())
}
pub(super) async fn start_cluster(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    live: &mut HashMap<String, Child>,
    cluster: &Value,
) -> Result<(), Error> {
    let docs = list(&*store.lock()?, ctx, "db")?;
    let mut failure = None;
    for mut doc in docs
        .into_iter()
        .filter(|doc| doc["Local"]["ClusterId"] == cluster["Local"]["Id"])
    {
        if let Err(error) = finish(runtime, store, ctx, live, &mut doc).await {
            if failure.is_none() {
                failure = Some(error);
            }
        }
    }
    failure.map_or(Ok(()), Err)
}
pub(super) async fn reconcile(
    runtime: &Databases,
    store: &Store,
    live: &mut HashMap<String, Child>,
    recovering: bool,
) -> Result<(), Error> {
    let rows = {
        let db = store.lock()?;
        let mut q=db.prepare("SELECT account,region,document FROM rds_resources WHERE kind='db' AND json_extract(document,'$.DBClusterIdentifier') IS NOT NULL AND (?1 OR json_extract(document,'$.DBInstanceStatus') IN ('creating','rebooting','deleting','failed','available'))")?;
        q.query_map([recovering], |r| {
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
        if !recovering && doc["DBInstanceStatus"] == "available" {
            let cluster = parent(&*store.lock()?, &ctx, &doc)?;
            let primary_running = match live.get_mut(required(&cluster["Local"], "Id")?) {
                Some(child) => child.try_wait().map_err(runtime_error)?.is_none(),
                None => false,
            };
            // Reader failures should heal without a Describe call. Primary
            // failures retain the existing explicit cluster recovery behavior.
            if cluster["Status"] != "available"
                || !primary_running
                || running(runtime, &doc)? && readers::running(live, &cluster, &doc)?
            {
                continue;
            }
            doc["DBInstanceStatus"] = json!("failed");
            save_database(store, &ctx, &doc)?;
        }
        if let Err(error) = finish(runtime, store, &ctx, live, &mut doc).await {
            tracing::warn!(%error,"Aurora member recovery will retry");
        }
    }
    Ok(())
}
pub(super) async fn dispatch(
    store: &Store,
    runtime: &Databases,
    ctx: &Context,
    live: &mut HashMap<String, Child>,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "CreateDBInstance" {
        let mut doc = {
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            let doc = create(&tx, runtime, ctx, input)?;
            tx.commit()?;
            doc
        };
        finish(runtime, store, ctx, live, &mut doc).await?;
        return Ok(json!({"DBInstance":public(doc)}));
    }
    let name = instance_name(ctx, required(input, "DBInstanceIdentifier")?)?;
    let mut doc = load(&*store.lock()?, ctx, "db", &name)?;
    let mut cluster = parent(&*store.lock()?, ctx, &doc)?;
    if cluster["Local"].get("Failover").is_some() {
        return Err(state_error("Cluster failover is still in progress"));
    }
    if matches!(action, "StopDBInstance" | "StartDBInstance") {
        return Err(state_error(
            "Use StopDBCluster or StartDBCluster for a cluster member",
        ));
    }
    if action == "ModifyDBInstance" {
        maintenance::windows::validate(required(&cluster, "PreferredBackupWindow")?, text(input, "PreferredMaintenanceWindow").unwrap_or(required(&doc, "PreferredMaintenanceWindow")?))?;
        if doc["DBInstanceStatus"] != "available" || cluster["Status"] != "available" {
            return Err(state_error("Member and cluster must be available"));
        }
        let promotion = tier(input, doc["PromotionTier"].as_u64().unwrap_or(1))?;
        let parameter_group = parameter_group(&cluster)?;
        for (key, value) in input
            .as_object()
            .ok_or_else(|| invalid("Expected Query fields"))?
        {
            match key.as_str() {
                "Action" | "Version" | "DBInstanceIdentifier" | "PromotionTier" => {}
                "CACertificateIdentifier" => certificates::apply(&*store.lock()?, ctx, input, &mut doc)?,
                "CertificateRotationRestart" if value == "true" || value == "false" => {}
                "ApplyImmediately" | "AllowMajorVersionUpgrade" => {
                    clusters::boolean(input, key, false)?;
                }
                "DBInstanceClass" if value.as_str().is_some_and(|v| v.starts_with("db.")) => {
                    if cluster.get("DBClusterGroupIdentifier").is_some() && value.as_str().is_some_and(|class| class.starts_with("db.t")) {
                        return Err(invalid("Cluster groups do not support burstable instances"));
                    }
                    if value == "db.serverless" && cluster.get("ServerlessV2ScalingConfiguration").is_none() {
                        return Err(Error::new("InvalidParameterCombination", "Configure the cluster ServerlessV2ScalingConfiguration before using db.serverless"));
                    }
                    doc[key] = value.clone()
                }
                "PubliclyAccessible" | "AutoMinorVersionUpgrade" | "CopyTagsToSnapshot" => {
                    doc[key] = json!(clusters::boolean(input, key, false)?)
                }
                "PreferredMaintenanceWindow" => doc[key] = json!(required(input, key)?),
                "DBParameterGroupName" => {
                    if value != &parameter_group {
                        return Err(invalid(
                            "Parameter group must match the cluster engine version",
                        ));
                    }
                }
                "MonitoringInterval" if value == "0" => {}
                "EnablePerformanceInsights" if value == "false" => {}
                "EngineVersion"
                    if *value == cluster["EngineVersion"]
                        || value.as_str()
                            == cluster["EngineVersion"]
                                .as_str()
                                .and_then(|v| v.split('.').next()) => {}
                _ => {
                    return Err(Error::unsupported(&format!(
                        "Aurora ModifyDBInstance {key}"
                    )));
                }
            }
        }
        doc["PromotionTier"] = json!(promotion);
        doc["DBParameterGroups"][0]["DBParameterGroupName"] = json!(parameter_group);
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        save(&tx, ctx, "db", &name, &doc)?;
        membership(&tx, ctx, &doc, false)?;
        tx.commit()?;
        return Ok(json!({"DBInstance":public(doc)}));
    }
    for key in input
        .as_object()
        .ok_or_else(|| invalid("Expected Query fields"))?
        .keys()
    {
        match (action, key.as_str()) {
            (_, "Action" | "Version" | "DBInstanceIdentifier") => {}
            ("DeleteDBInstance", "SkipFinalSnapshot" | "DeleteAutomatedBackups") => {
                clusters::boolean(input, key, false)?;
            }
            ("RebootDBInstance", "ForceFailover") if !clusters::boolean(input, key, false)? => {}
            _ => return Err(Error::unsupported(&format!("Aurora {action} {key}"))),
        }
    }
    if action == "RebootDBInstance" {
        if cluster["Status"] != "available" {
            return Err(state_error("Cluster must be available"));
        }
        if matches!(
            text(&doc, "DBInstanceStatus"),
            Some("creating" | "deleting")
        ) {
            return Err(state_error("Member is not ready to reboot"));
        }
        let writer = cluster["DBClusterMembers"]
            .as_array()
            .is_some_and(|members| {
                members.iter().any(|member| {
                    member["DBInstanceIdentifier"] == name && member["IsClusterWriter"] == true
                })
            });
        doc["DBInstanceStatus"] = json!("rebooting");
        if writer {
            parameters::reboot(&mut cluster)?;
            cluster["Status"] = json!("rebooting");
            {
                let mut db = store.lock()?;
                let tx = db.transaction()?;
                save(&tx, ctx, "db", &name, &doc)?;
                save(
                    &tx,
                    ctx,
                    "cluster",
                    required(&cluster, "DBClusterIdentifier")?,
                    &cluster,
                )?;
                tx.commit()?;
            }
            clusters::finish(runtime, store, ctx, live, &mut cluster).await?;
            return Ok(json!({"DBInstance":public(load(&*store.lock()?,ctx,"db",&name)?)}));
        }
    } else {
        doc["DBInstanceStatus"] = json!("deleting");
    }
    save_database(store, ctx, &doc)?;
    finish(runtime, store, ctx, live, &mut doc).await?;
    Ok(json!({"DBInstance":public(doc)}))
}
