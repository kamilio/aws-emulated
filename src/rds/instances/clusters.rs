//! Aurora PostgreSQL cluster catalogs backed by their own native SQL process.
use super::*;

pub(super) fn is_action(action: &str) -> bool {
    matches!(
        action,
        "CreateDBCluster"
            | "RestoreDBClusterFromSnapshot"
            | "RestoreDBClusterToPointInTime"
            | "DescribeDBClusters"
            | "ModifyDBCluster"
            | "ModifyCurrentDBClusterCapacity"
            | "BacktrackDBCluster"
            | "DescribeDBClusterBacktracks"
            | "DeleteDBCluster"
            | "StopDBCluster"
            | "StartDBCluster"
            | "RebootDBCluster"
            | "FailoverDBCluster"
            | "EnableHttpEndpoint"
            | "DisableHttpEndpoint"
    )
}
pub(super) fn cluster_name(ctx: &Context, value: &str) -> Result<String, Error> {
    let value = if value.starts_with("arn:") {
        let (kind, id) = resource(ctx, value)?;
        if kind != "cluster" {
            return Err(invalid("Expected a DB cluster ARN"));
        }
        id
    } else {
        value
    };
    let name = name(&json!({"DBClusterIdentifier":value}), "DBClusterIdentifier")?;
    if name.len() > 63 {
        return Err(invalid("DBClusterIdentifier cannot exceed 63 characters"));
    }
    Ok(name)
}
pub(super) fn state_error(message: &str) -> Error {
    Error::new("InvalidDBClusterStateFault", message)
}
pub(super) fn boolean(input: &Value, key: &str, default: bool) -> Result<bool, Error> {
    match text(input, key) {
        None => Ok(default),
        Some("true") => Ok(true),
        Some("false") => Ok(false),
        _ => Err(invalid(format!("{key} must be true or false"))),
    }
}
fn scaling(input: &Value, previous: Option<&Value>) -> Result<Option<Value>, Error> {
    let prefix = "ServerlessV2ScalingConfiguration.";
    let fields = input.as_object().ok_or_else(|| invalid("Expected Query fields"))?;
    let keys = fields.keys().filter_map(|key| key.strip_prefix(prefix)).collect::<Vec<_>>();
    if keys.is_empty() { return Ok(None); }
    if keys.iter().any(|key| !matches!(*key, "MinCapacity" | "MaxCapacity" | "SecondsUntilAutoPause")) {
        return Err(invalid("Unknown ServerlessV2ScalingConfiguration member"));
    }
    let mut result = previous.cloned().unwrap_or_else(|| json!({}));
    for (key, minimum) in [("MinCapacity", 0.0), ("MaxCapacity", 1.0)] {
        let value = if let Some(value) = text(input, &format!("{prefix}{key}")) {
            value.parse::<f64>().map_err(|_| invalid(format!("{key} must be an ACU value")))?
        } else {
            result[key].as_f64().ok_or_else(|| Error::new("InvalidParameterCombination",
                "ServerlessV2ScalingConfiguration requires MinCapacity and MaxCapacity"))?
        };
        if !value.is_finite() || value < minimum || value > 256.0 || (value * 2.0).fract() != 0.0 {
            return Err(invalid(format!("{key} must be {minimum} to 256 ACUs in half-step increments")));
        }
        result[key] = json!(value);
    }
    if result["MinCapacity"].as_f64().unwrap() > result["MaxCapacity"].as_f64().unwrap() {
        return Err(Error::new("InvalidParameterCombination", "MaxCapacity must be at least MinCapacity"));
    }
    let seconds = match text(input, &format!("{prefix}SecondsUntilAutoPause")) {
        Some(value) => value.parse::<u64>().ok().filter(|n| (300..=86400).contains(n))
            .ok_or_else(|| invalid("SecondsUntilAutoPause must be 300 to 86400 seconds"))?,
        None => result["SecondsUntilAutoPause"].as_u64().unwrap_or(300),
    };
    if result["MinCapacity"].as_f64() == Some(0.0) {
        result["SecondsUntilAutoPause"] = json!(seconds);
    } else {
        result.as_object_mut().unwrap().remove("SecondsUntilAutoPause");
    }
    Ok(Some(result))
}

fn persist(store: &Store, ctx: &Context, doc: &Value) -> Result<(), Error> {
    save(
        &*store.lock()?,
        ctx,
        "cluster",
        required(doc, "DBClusterIdentifier")?,
        doc,
    )
}
pub(super) fn create(
    db: &Connection,
    runtime: &Databases,
    ctx: &Context,
    input: &Value,
    version: &str,
    prepared: Option<&network::Prepared>,
    snapshot: Option<&Value>,
    global_source: Option<&Value>,
) -> Result<Value, Error> {
    let origin=snapshot.or(global_source);
    if let Some(snapshot) = origin {
        if mysql::engine(snapshot) && !mysql::compatible_version(required(snapshot,"EngineVersion")?,version,snapshot["Engine"] == "aurora-mysql") {
            return Err(invalid("MySQL snapshot version must match the installed runtime"));
        }
        if text(snapshot, "EngineVersion").and_then(|v| v.split('.').next()) != version.split('.').next() {
            return Err(invalid("Snapshot database major version must match the installed runtime"));
        }
    }
    network::recheck(db, ctx, prepared)?;
    let name = cluster_name(ctx, required(input, "DBClusterIdentifier")?)?;
    absent(db, ctx, "cluster", &name)?;
    let engine = required(input,"Engine")?;
    if !matches!(engine, "aurora-postgresql" | "aurora-mysql") {
        return Err(Error::unsupported(
            "Native clusters require aurora-postgresql or aurora-mysql",
        ));
    }
    if text(input, "EngineVersion")
        .is_some_and(|v| if engine == "aurora-mysql" { !mysql::compatible_version(v,version,true) } else { v != version && Some(v) != version.split('.').next() })
    {
        return Err(invalid(format!(
            "The installed database engine version is {version}"
        )));
    }
    for (key, value) in input
        .as_object()
        .ok_or_else(|| invalid("Expected Query fields"))?
    {
        let field = key.split('.').next().unwrap_or(key);
        if origin.is_some() && matches!(field, "MasterUsername" | "MasterUserPassword" | "ManageMasterUserPassword" | "MasterUserSecretKmsKeyId") {
            return Err(invalid(format!("{field} cannot be specified during snapshot restore")));
        }
        match field {
            "SnapshotIdentifier" if snapshot.is_some() => {}
            "DataGroupRestoreConfigurations" if snapshot.is_some() && engine=="aurora-postgresql" => {}
            "Action"
            | "Version"
            | "DBClusterIdentifier"
            | "GlobalClusterIdentifier"
            | "ReplicationSourceIdentifier"
            | "Engine"
            | "EngineVersion"
            | "MasterUsername"
            | "MasterUserPassword"
            | "MasterUserSecretKmsKeyId"
            | "DatabaseName"
            | "Port"
            | "Tags"
            | "DBSubnetGroupName"
            | "VpcSecurityGroupIds"
            | "AvailabilityZones"
            | "DeletionProtection"
            | "CopyTagsToSnapshot"
            | "EnableHttpEndpoint"
            | "PreferredBackupWindow"
            | "PreferredMaintenanceWindow" => {}
            "StorageType" if value == "aurora-iopt1" || value == "aurora" => {}
            "ClusterScalabilityType" if value == "standard" || value == "limitless" => {}
            "EngineMode" if value == "provisioned" || value == "serverless" => {}
            "BackupRetentionPeriod" => { crate::rds::backups::retention(input, 1)?; }
            "BacktrackWindow" => {}
            "StorageEncrypted" => { boolean(input,"StorageEncrypted",false)?; }
            "EnableIAMDatabaseAuthentication"
            | "EnableGlobalWriteForwarding"
            | "EnableLocalWriteForwarding"
                if value == "false" => {}
            "NetworkType" if value == "IPV4" => {}
            "EngineLifecycleSupport" if value == "open-source-rds-extended-support-disabled" => {}
            "DBClusterParameterGroupName" | "ServerlessV2ScalingConfiguration" | "ScalingConfiguration" => {}
            "ManageMasterUserPassword" => { boolean(input, field, false)?; }
            _ => return Err(Error::unsupported(&format!("RDS CreateDBCluster {field}"))),
        }
    }
    if text(input,"ClusterScalabilityType") == Some("limitless") {
        crate::rds::shard_groups::engine(engine, version, text(input,"EngineMode").unwrap_or("provisioned"))?;
    }
    let username = required(origin.unwrap_or(input), "MasterUsername")?;
    if username.len() > if engine == "aurora-mysql" {16} else {63}
        || !username.as_bytes()[0].is_ascii_alphabetic()
        || !username
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_')
        || matches!(
            username.to_ascii_lowercase().as_str(),
            "rdsadmin" | "public"
        )
    {
        return Err(invalid("Invalid database master username"));
    }
    if engine == "aurora-mysql" && username.eq_ignore_ascii_case("root") { return Err(invalid("Invalid database master username")); }
    let managed = boolean(input, "ManageMasterUserPassword", false)?;
    if managed && input.get("MasterUserPassword").is_some() {
        return Err(invalid("MasterUserPassword cannot be supplied with ManageMasterUserPassword=true"));
    }
    if !managed && input.get("MasterUserSecretKmsKeyId").is_some() {
        return Err(invalid("MasterUserSecretKmsKeyId requires ManageMasterUserPassword=true"));
    }
    if !managed && origin.is_none() { master_password(input)?; }
    let global_catalog=text(input,"GlobalClusterIdentifier").map(|id|crate::rds::global::load(db,ctx,id)).transpose()?;
    let database = text(input, "DatabaseName")
        .or_else(|| origin.and_then(|doc| text(&doc["Local"], "DatabaseName").or_else(||text(doc,"DatabaseName"))))
        .or_else(||global_catalog.as_ref().and_then(|doc|text(doc,"DatabaseName")))
        .unwrap_or("postgres");
    if let Some(snapshot) = snapshot {
        if text(input, "DatabaseName").is_some_and(|name| name != text(&snapshot["Local"], "DatabaseName").unwrap_or("postgres")) {
            return Err(Error::unsupported("Renaming the database during cluster snapshot restore"));
        }
    }
    if database.is_empty()
        || database.len() > 63
        || !database.as_bytes()[0].is_ascii_alphabetic()
        || !database
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_')
        || matches!(database, "template0" | "template1")
        || engine == "aurora-mysql" && matches!(database.to_lowercase().as_str(), "mysql" | "sys" | "information_schema" | "performance_schema")
    {
        return Err(invalid("Invalid DatabaseName"));
    }
    let loopback = readers::endpoint_address(runtime).is_some();
    let port = if let Some(port) = text(input, "Port") {
        port.parse::<u16>()
            .ok()
            .filter(|p| *p >= 1150)
            .ok_or_else(|| invalid("Port must be 1150 to 65535"))?
    } else if loopback {
        if engine == "aurora-mysql" {3306} else {5432}
    } else {
        TcpListener::bind((runtime.bind, 0))
            .map_err(runtime_error)?
            .local_addr()
            .map_err(runtime_error)?
            .port()
    };
    let family = mysql::family(engine,version);
    let default_group = format!("default.{family}");
    let group_name = text(input, "DBClusterParameterGroupName").unwrap_or(&default_group).to_lowercase();
    let group = load(db, ctx, "cluster-pg", &group_name)?;
    if group["DBParameterGroupFamily"] != family { return Err(invalid("Parameter group family must match the database engine version")); }
    let settings = parameters::settings(&group)?;
    let (backup_window, maintenance_window) = maintenance::windows::defaults(text(input, "PreferredBackupWindow"), text(input, "PreferredMaintenanceWindow"))?;
    let mut doc = json!({"DBClusterIdentifier":name,"DBClusterArn":arn(ctx,"cluster",&name),"DbClusterResourceId":format!("cluster-{}",uuid::Uuid::new_v4().simple().to_string().to_uppercase()),
        "Status":"creating","Engine":engine,"EngineVersion":if engine == "aurora-mysql" {text(input,"EngineVersion").or_else(||snapshot.and_then(|doc|text(doc,"EngineVersion"))).unwrap_or(version)} else {version},"EngineMode":text(input,"EngineMode").unwrap_or("provisioned"),"MasterUsername":username,"DatabaseName":database,
        "Endpoint":runtime.host,"ReaderEndpoint":readers::endpoint_address(runtime).map(|ip|ip.to_string()).unwrap_or_else(||runtime.host.clone()),"Port":port,"HostedZoneId":"LOCAL","DBClusterMembers":[],"VpcSecurityGroups":[],"AvailabilityZones":[],
        "DBClusterParameterGroup":group_name,"BackupRetentionPeriod":crate::rds::backups::retention(input,1)?,"AllocatedStorage":1,"StorageEncrypted":false,"IAMDatabaseAuthenticationEnabled":false,"MultiAZ":false,
        "PreferredBackupWindow":backup_window,"PreferredMaintenanceWindow":maintenance_window,
        "AssociatedRoles":[],"EnabledCloudwatchLogsExports":[],"PendingModifiedValues":{},"NetworkType":"IPV4","ClusterCreateTime":chrono::Utc::now().to_rfc3339(),"Tags":tags(input)?,
        "Local":{"Id":uuid::Uuid::new_v4().to_string(),"Parameters":settings}});
    if let Some(storage) = text(input,"StorageType").or_else(||snapshot.and_then(|s|text(s,"StorageType"))) {
        doc["StorageType"]=json!(storage);
        if engine=="aurora-postgresql" {
            // The AWS preview assigns one common domain to all supported clusters.
            doc["DataGroupDomainIdentifier"]=json!("dg-domain-0000000000000001");
            doc["CustomDataGroupPresent"]=json!(false);
        }
    }
    if let Some(value) = text(input,"ClusterScalabilityType") { doc["ClusterScalabilityType"] = json!(value); }
    if loopback {
        doc["Endpoint"] = json!(loopback_address(port)?);
        doc["ReaderEndpoint"] = json!(loopback_address(port)?);
        doc["Local"]["NativePort"] = json!(TcpListener::bind((runtime.bind, 0))
            .map_err(runtime_error)?.local_addr().map_err(runtime_error)?.port());
    }
    let encrypted = snapshot.is_some_and(|source| source["StorageEncrypted"] == true);
    if encrypted && text(input,"StorageEncrypted") == Some("false") { return Err(invalid("An encrypted snapshot cannot be restored without encryption")); }
    doc["StorageEncrypted"] = json!(boolean(input,"StorageEncrypted",encrypted)?);
    capacity::configure(input,&mut doc)?;
    backtrack::configure(input, &mut doc, true)?;
    if let Some(scaling) = scaling(input, None)? { doc["ServerlessV2ScalingConfiguration"] = scaling; }
    if input.get("DatabaseName").is_none() && origin.is_none_or(|doc| doc["Local"]["DatabaseName"].is_null()&&doc["DatabaseName"].is_null()) && global_catalog.as_ref().is_none_or(|doc|doc.get("DatabaseName").is_none()) {
        doc.as_object_mut().unwrap().remove("DatabaseName");
    }
    if let Some(snapshot) = snapshot {
        doc["Local"]["RestoreSnapshotId"] = snapshot["Local"]["Id"].clone();
        if let Some(time) = snapshot["Local"].get("RestoreTime") { doc["Local"]["RestoreTime"] = time.clone(); }
        doc["Local"]["RestoreSnapshotEncrypted"] = snapshot["StorageEncrypted"].clone();
    }
    for (source, target) in [
        ("DeletionProtection", "DeletionProtection"),
        ("CopyTagsToSnapshot", "CopyTagsToSnapshot"),
        ("EnableHttpEndpoint", "HttpEndpointEnabled"),
    ] {
        doc[target] = json!(boolean(input, source, false)?);
    }
    if let Some(v) = input.get("EngineLifecycleSupport") {
        doc["EngineLifecycleSupport"] = v.clone();
    }
    let requested_zones = members(input, "AvailabilityZones")?
        .into_values()
        .map(|v| Ok(required(&v, "Value")?.to_owned()))
        .collect::<Result<Vec<_>, Error>>()?;
    if let Some(group) = text(input, "DBSubnetGroupName") {
        let group = load(db, ctx, "subgrp", &group.to_ascii_lowercase())?;
        if group["Local"]["NetworkSource"] == "ec2" && prepared.is_none() {
            return Err(Error::new(
                "ServiceDisabled",
                "The subnet group requires EC2 discovery",
            ));
        }
        let mut fields = json!({});
        for (i, subnet) in group["Subnets"]
            .as_array()
            .ok_or_else(|| runtime_error("Invalid subnet group"))?
            .iter()
            .enumerate()
        {
            fields[format!("SubnetIds.SubnetIdentifier.{}", i + 1)] =
                subnet["SubnetIdentifier"].clone();
        }
        subnets(db, ctx, &fields, prepared)?;
        let zones = group["Subnets"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|s| s["SubnetAvailabilityZone"]["Name"].as_str())
            .collect::<BTreeSet<_>>();
        if requested_zones.iter().any(|z| !zones.contains(z.as_str())) {
            return Err(invalid("AvailabilityZones must belong to the subnet group"));
        }
        doc["AvailabilityZones"] = if requested_zones.is_empty() {
            json!(zones)
        } else {
            json!(requested_zones)
        };
        doc["DBSubnetGroup"] = group["DBSubnetGroupName"].clone();
        doc["Local"]["SubnetGroup"] = group.clone();
        for id in members(input, "VpcSecurityGroupIds")?.into_values() {
            let id = required(&id, "Value")?;
            let resource = network::resource(db, ctx, "security-group", id, prepared)?;
            if resource["vpcId"] != group["VpcId"] {
                return Err(invalid("Security group must belong to the cluster VPC"));
            }
            doc["VpcSecurityGroups"]
                .as_array_mut()
                .unwrap()
                .push(json!({"VpcSecurityGroupId":id,"Status":"active"}));
        }
    } else {
        if !members(input, "VpcSecurityGroupIds")?.is_empty() {
            return Err(invalid("VpcSecurityGroupIds require a DBSubnetGroupName"));
        }
        if requested_zones.iter().any(|z| !z.starts_with(&ctx.region)) {
            return Err(invalid(
                "AvailabilityZones must belong to the cluster region",
            ));
        }
        doc["AvailabilityZones"] = if requested_zones.is_empty() {
            json!([
                format!("{}a", ctx.region),
                format!("{}b", ctx.region),
                format!("{}c", ctx.region)
            ])
        } else {
            json!(requested_zones)
        };
    }
    if let Some(token) = prepared.and_then(|p| p.token.as_ref()) {
        doc["Local"]["NetworkToken"] = json!(token);
    }
    Ok(doc)
}

async fn password(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    doc: &mut Value,
) -> Result<(), Error> {
    let path = runtime.directory(doc)?.join("password.sql");
    if doc["Local"]["PasswordPending"] == true {
        let sql = fs::read_to_string(&path).map_err(runtime_error)?;
        runtime
            .admin_sql(doc, &sql)
            .await?;
        readers::catch_up(runtime, doc).await?;
        doc["Local"]
            .as_object_mut()
            .unwrap()
            .remove("PasswordPending");
        persist(store, ctx, doc)?;
    }
    match fs::remove_file(path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(runtime_error(e)),
    }
    Ok(())
}
async fn finish_failover(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    live: &mut HashMap<String, Child>,
    doc: &mut Value,
) -> Result<(), Error> {
    let target = required(&doc["Local"]["Failover"], "Target")?.to_owned();
    let target_member = load(&*store.lock()?, ctx, "db", &target)?;
    if doc["Local"].get("Reader").is_none() {
        doc["Local"]["Reader"] = readers::selected(doc, &target_member)
            .ok_or_else(|| runtime_error("Promotion target has no native standby"))?.clone();
        persist(store, ctx, doc)?;
    }
    if doc["Local"]["Failover"]["Stage"] == "synchronize" {
        // On recovery the old primary may need crash recovery before its last
        // durable commits can reach the reader. Keep its data until promotion.
        let reader = readers::document(doc);
        for native in [&*doc, &reader] {
            if !live.contains_key(required(&native["Local"], "Id")?) {
                multi_az::fence(runtime, live, native).await?;
            }
        }
        runtime.start_native(live, doc).await?;
        readers::prune(runtime, store, ctx, live, doc).await?;
        runtime.reload(doc).await?;
        readers::start_native(runtime, live, doc).await?;
        readers::catch_up_reader(runtime, doc, &reader).await?;
        doc["Local"]["Failover"]["Stage"] = json!("promote");
        persist(store, ctx, doc)?;
    }
    // Close every public route to the reader before it becomes writable.
    members::stop(runtime, &format!("{}:endpoint", required(&doc["Local"], "Id")?)).await?;
    readers::stop_endpoint(runtime, doc).await?;
    custom_endpoints::stop(runtime, doc).await?;
    proxies::stop_target(runtime, doc).await?;
    for entry in doc["DBClusterMembers"].as_array().unwrap() {
        let member = load(&*store.lock()?, ctx, "db", required(entry, "DBInstanceIdentifier")?)?;
        members::stop(runtime, required(&member["Local"], "Id")?).await?;
    }
    // Keep the selected standby receiving WAL until the primary is fenced.
    for reader in readers::documents(doc, true) {
        if reader["Local"]["Id"] != doc["Local"]["Reader"]["Id"] {
            multi_az::fence(runtime, live, &reader).await?;
        }
    }
    multi_az::promote(runtime, store, ctx, live, doc).await?;
    if doc["Local"]["Readers"].is_object() {
        let previous = doc["DBClusterMembers"].as_array().unwrap().iter().find(|entry| entry["IsClusterWriter"] == true)
            .ok_or_else(|| runtime_error("Cluster has no previous writer"))?;
        let previous = load(&*store.lock()?, ctx, "db", required(previous, "DBInstanceIdentifier")?)?;
        let mut reader = doc["Local"]["Reader"].clone();
        reader["Member"] = previous["DBInstanceIdentifier"].clone();
        doc["Local"]["Readers"].as_object_mut().unwrap().remove(required(&target_member["Local"], "Id")?);
        doc["Local"]["Readers"][required(&previous["Local"], "Id")?] = reader;
        doc["Local"].as_object_mut().unwrap().remove("Reader");
    }
    for entry in doc["DBClusterMembers"].as_array_mut().unwrap() {
        entry["IsClusterWriter"] = json!(entry["DBInstanceIdentifier"] == target);
    }
    doc["Local"].as_object_mut().unwrap().remove("Failover");
    doc["Local"]["Initialized"] = json!(true);
    doc["Status"] = json!("available");
    runtime.reload(doc).await?;
    runtime.start(live, doc).await?;
    persist(store, ctx, doc)?;
    for entry in doc["DBClusterMembers"].as_array().unwrap() {
        let mut member = load(&*store.lock()?, ctx, "db", required(entry, "DBInstanceIdentifier")?)?;
        if matches!(text(&member, "DBInstanceStatus"), Some("available" | "failed")) {
            if let Err(error) = members::finish(runtime, store, ctx, live, &mut member).await {
                if member["DBInstanceIdentifier"] == target { return Err(error); }
                tracing::warn!(%error,"Aurora member will recover after promotion");
            }
        }
    }
    let current = load(&*store.lock()?, ctx, "cluster", required(doc, "DBClusterIdentifier")?)?;
    readers::endpoint(runtime, &current).await?;
    custom_endpoints::reconcile_cluster(store, runtime, ctx, &current).await?;
    proxies::reconcile(store, runtime).await
}

pub(super) async fn finish(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    live: &mut HashMap<String, Child>,
    doc: &mut Value,
) -> Result<(), Error> {
    if doc["Local"]["RegionalPromotion"] == true { return regional::finish(runtime,store,ctx,live,doc).await; }
    if doc["Local"].get("BlueGreenSource").is_some() && matches!(text(doc,"Status"),Some("available"|"creating"|"starting"|"rebooting"|"failed")) {
        return blue_green::start_green(runtime,store,ctx,live,doc).await;
    }
    if doc["Local"].get("GlobalTransition").is_some(){return Err(crate::rds::global::state("Global topology change is still in progress"));}
    if global::secondary(doc)&&matches!(text(doc,"Status"),Some("creating"|"starting"|"available"|"failed"|"rebooting")) {
        return global::finish_secondary(runtime,store,ctx,live,doc).await;
    }
    if doc["Local"].get("Failover").is_some() {
        return finish_failover(runtime, store, ctx, live, doc).await;
    }
    backtrack::resume(runtime, store, ctx, live, doc).await?;
    let status = required(doc, "Status")?.to_owned();
    let id = required(&doc["Local"], "Id")?.to_owned();
    if status == "deleting" {
        snapshots::finish_final(store, runtime, ctx, live, doc).await?;
        backups::finish(store, runtime, ctx, live, doc).await?;
    }
    if matches!(
        status.as_str(),
        "stopped" | "stopping" | "rebooting" | "deleting"
    ) {
        members::stop(runtime, &format!("{id}:endpoint")).await?;
        custom_endpoints::stop(runtime, doc).await?;
        readers::stop_endpoint(runtime, doc).await?;
        members::stop_cluster(
            runtime,
            store,
            ctx,
            doc,
            if status == "rebooting" {
                "rebooting"
            } else {
                "stopped"
            },
        )
        .await?;
    }
    if matches!(status.as_str(), "deleting" | "stopping" | "rebooting") {
        readers::stop(live, doc).await;
    }
    if matches!(status.as_str(), "deleting" | "stopping" | "rebooting")
        && let Some(mut child) = live.remove(&id)
    {
        stop_child(&mut child).await;
    }
    if status == "deleting" {
        for source in std::iter::once(doc.clone()).chain(readers::documents(doc, true)) {
            logging::archive(runtime, store, ctx, doc, &source)?;
        }
        backtrack::remove(runtime, store, ctx, doc).await?;
        runtime.remove(doc).await?;
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        regional::unlink(&tx, ctx, doc)?;
        tx.execute("DELETE FROM rds_resources WHERE account=?1 AND region=?2 AND kind='data-group' AND json_extract(document,'$.DBClusterIdentifier')=?3",params![ctx.account,ctx.region,required(doc,"DBClusterIdentifier")?])?;
        delete_managed_secret(&tx, ctx, doc)?;
        tx.execute("DELETE FROM rds_resources WHERE account=?1 AND region=?2 AND kind='cluster-endpoint' AND json_extract(document,'$.Local.ClusterId')=?3",params![ctx.account,ctx.region,required(&doc["Local"],"Id")?])?;
        tx.execute("DELETE FROM rds_resources WHERE account=?1 AND region=?2 AND kind='cluster' AND name=?3",params![ctx.account,ctx.region,required(doc,"DBClusterIdentifier")?])?;
        tx.commit()?;
        return Ok(());
    }
    if status == "stopping" {
        doc["Status"] = json!("stopped");
        return persist(store, ctx, doc);
    }
    if status == "stopped" {
        return Ok(());
    }
    if doc["Local"].get("NativePort").is_none()
        && let Some(address) = readers::endpoint_address(runtime) {
        doc["ReaderEndpoint"] = json!(address.to_string());
    }
    if let Err(error) = runtime.start(live, doc).await {
        doc["Status"] = json!("failed");
        persist(store, ctx, doc)?;
        return Err(error);
    }
    readers::prune(runtime, store, ctx, live, doc).await?;
    if doc["Local"]["ReloadPending"] == true {
        if let Err(error) = runtime.reload(doc).await {
            parameters::set_status(doc, "failed-to-apply");
            persist(store, ctx, doc)?;
            return Err(error);
        }
    }
    history::resume(doc);
    parameters::applied(doc);
    doc["Local"]["Initialized"] = json!(true);
    doc["Local"].as_object_mut().unwrap().remove("RestoreSnapshotId");
    if doc["Local"].get("SecretToken").is_none() && doc["Local"].get("PendingSecretVersion").is_some() {
        persist(store, ctx, doc)?;
        #[cfg(all(feature = "secretsmanager", feature = "kms"))]
        runtime.rotate_credentials(store, ctx, doc).await?;
        #[cfg(not(all(feature = "secretsmanager", feature = "kms")))]
        return Err(Error::unsupported("Pending local credentials require Secrets Manager and KMS"));
    }
    if doc.get("MasterUserSecret").is_some() && doc["Local"].get("PendingSecretVersion").is_none() && doc["Local"]["DisableManagedSecret"] != true {
        doc["MasterUserSecret"]["SecretStatus"] = json!("active");
    }
    doc["Status"] = json!(if status == "creating" && doc["Local"].get("SecretToken").is_some() && doc["Local"].get("PendingSecretVersion").is_some() { "creating" } else { "available" });
    persist(store, ctx, doc)?;
    password(runtime, store, ctx, doc).await?;
    if doc["Status"] == "available" {
        history::maintain(runtime, store, ctx, doc).await?;
        members::start_cluster(runtime, store, ctx, live, doc).await?;
        let current = load(&*store.lock()?, ctx, "cluster", required(doc, "DBClusterIdentifier")?)?;
        readers::endpoint(runtime, &current).await?;
        custom_endpoints::reconcile_cluster(store, runtime, ctx, &current).await?;
        global::endpoint(runtime,store,ctx,&current).await?;
        backtrack::complete(runtime, store, ctx, doc).await?;
    }
    Ok(())
}
pub(super) async fn recover(
    runtime: &Databases,
    store: &Store,
    live: &mut HashMap<String, Child>,
) -> Result<(), Error> {
    let rows = {
        let db = store.lock()?;
        let mut q =
            db.prepare("SELECT account,region,document FROM rds_resources WHERE kind='cluster' ORDER BY json_extract(document,'$.Local.GlobalSource') IS NOT NULL")?;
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
        if doc["Local"].get("BlueGreenSource").is_some() || doc["Local"]["BlueGreenFrozen"]==true {continue;}
        if doc["Local"]["DisableManagedSecret"] != true {
            match fs::remove_file(runtime.directory(&doc)?.join("unmanaged-password.sql")) {
                Ok(()) => {}, Err(error) if error.kind() == std::io::ErrorKind::NotFound => {},
                Err(error) => return Err(runtime_error(error)),
            }
        }
        #[cfg(all(feature = "secretsmanager", feature = "kms"))]
        if doc["Local"].get("SecretToken").is_none() && let Some(arn) = doc["MasterUserSecret"]["SecretArn"].as_str() {
            crate::secretsmanager::schedule_rds_rotation(&*store.lock()?, &ctx, arn)?;
        }
        if let Err(error) = finish(runtime, store, &ctx, live, &mut doc).await {
            tracing::warn!(%error,"Native cluster recovery failed; data and endpoint are retained");
        }
    }
    Ok(())
}
pub(super) async fn delete_pending(
    runtime: &Databases,
    store: &Store,
    live: &mut HashMap<String, Child>,
) -> Result<(), Error> {
    let rows = {
        let db = store.lock()?;
        let mut q=db.prepare("SELECT account,region,document FROM rds_resources WHERE kind='cluster' AND (json_extract(document,'$.Status') IN ('creating','starting','stopping','rebooting','deleting','failing-over','promoting') OR json_extract(document,'$.Local.PasswordPending')=1 OR (json_extract(document,'$.Status')='available' AND json_extract(document,'$.Local.ReloadPending')=1) OR (json_extract(document,'$.Local.GlobalSource') IS NOT NULL AND json_extract(document,'$.Status') IN ('available','failed')) OR (json_extract(document,'$.Status') IN ('available','failed') AND (json_extract(document,'$.Local.Reader') IS NOT NULL OR json_extract(document,'$.Local.Readers') IS NOT NULL)))")?;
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
        let result = async {
            if matches!(text(&doc, "Status"), Some("available" | "failed"))
                && (doc["Local"].get("Reader").is_some() || doc["Local"].get("Readers").is_some())
            {
                let running = match live.get_mut(required(&doc["Local"], "Id")?) {
                    Some(child) => child.try_wait().map_err(runtime_error)?.is_none(), None => false,
                };
                if !running {
                    let mut candidates = doc["DBClusterMembers"].as_array().unwrap().iter()
                        .filter(|member| member["IsClusterWriter"] == false).collect::<Vec<_>>();
                    candidates.sort_by_key(|member| member["PromotionTier"].as_u64().unwrap_or(1));
                    let mut target = None;
                    for entry in candidates {
                        let member = load(&*store.lock()?, &ctx, "db", required(entry, "DBInstanceIdentifier")?)?;
                        if matches!(text(&member, "DBInstanceStatus"), Some("available" | "failed"))
                            && members::running(runtime, &member)? && readers::running(live, &doc, &member)?
                        {
                            target = Some(member["DBInstanceIdentifier"].clone());
                            break;
                        }
                    }
                    let Some(target) = target else { return Ok(()); };
                    snapshots::guard_source(&*store.lock()?, &ctx, &doc)?;
                    doc["Local"]["Failover"] = json!({"Stage":"synchronize","Target":target});
                    doc["Status"] = json!("failing-over");
                    persist(store, &ctx, &doc)?;
                } else if doc["Local"]["PasswordPending"] != true && doc["Local"]["ReloadPending"] != true {
                    return readers::prune(runtime, store, &ctx, live, &mut doc).await;
                }
            }
            finish(runtime, store, &ctx, live, &mut doc).await
        }.await;
        if let Err(error) = result {
            tracing::warn!(%error,"Native cluster operation will retry");
        }
    }
    Ok(())
}
fn describe(
    store: &Store,
    ctx: &Context,
    input: &Value,
    mut live: Option<&mut HashMap<String, Child>>,
) -> Result<Value, Error> {
    let db = store.lock()?;
    let mut docs = if let Some(id) = text(input, "DBClusterIdentifier") {
        vec![load(&db, ctx, "cluster", &cluster_name(ctx, id)?)?]
    } else {
        list(&db, ctx, "cluster")?
    };
    for filter in members(input, "Filters")?.into_values() {
        let filter_name = required(&filter, "Name")?;
        if !matches!(
            filter_name,
            "db-cluster-id" | "db-cluster-resource-id" | "engine" | "clone-group-id" | "domain"
        ) {
            return Err(invalid("Unsupported DB cluster filter"));
        }
        let values = members(&filter, "Values")?
            .into_values()
            .map(|v| Ok(required(&v, "Value")?.to_owned()))
            .collect::<Result<Vec<_>, Error>>()?;
        if values.is_empty() {
            return Err(invalid("Filter Values cannot be empty"));
        }
        docs.retain(|d| {
            values.iter().any(|v| match filter_name {
                "db-cluster-id" => {
                    d["DBClusterIdentifier"] == v.to_ascii_lowercase() || d["DBClusterArn"] == *v
                }
                "db-cluster-resource-id" => d["DbClusterResourceId"] == *v,
                "clone-group-id" => d["CloneGroupId"] == *v,
                "domain" => d["DomainMemberships"].as_array().is_some_and(|memberships| {
                    memberships.iter().any(|membership| membership["Domain"] == *v)
                }),
                _ => d["Engine"] == *v,
            })
        });
    }
    for doc in &mut docs {
        if doc["Status"] == "available"
            && let Some(live) = live.as_mut()
        {
            let running = match live.get_mut(required(&doc["Local"], "Id")?) {
                Some(child) => child.try_wait().map_err(runtime_error)?.is_none(),
                None => false,
            };
            if !running {
                doc["Status"] = json!("failed");
                save(
                    &db,
                    ctx,
                    "cluster",
                    required(doc, "DBClusterIdentifier")?,
                    doc,
                )?;
            }
        }
    }
    page(
        ctx,
        "DescribeDBClusters",
        input,
        "DBClusters",
        docs.into_iter().map(public).collect(),
    )
}
pub(super) async fn dispatch(
    store: &Store,
    runtime: &Databases,
    ctx: &Context,
    action: &str,
    input: &Value,
    import: Option<&mysql::import::Import>,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    if action == "DescribeDBClusterBacktracks" { return backtrack::describe(store, ctx, input); }
    if action == "DescribeDBClusters" {
        let mut live = runtime.children.try_lock().ok();
        return describe(store, ctx, input, live.as_deref_mut());
    }
    if runtime.pglite.is_some() {
        return Err(Error::unsupported("Native clusters require PostgreSQL"));
    }
    let mut live = runtime.children.lock().await;
    blue_green::guarded(store,ctx,action,input)?;
    let result = async {
        if matches!(action, "CreateDBCluster" | "RestoreDBClusterFromSnapshot" | "RestoreDBClusterToPointInTime") {
            let global_source = if action == "CreateDBCluster" {
                let db = store.lock()?;
                if input.get("ReplicationSourceIdentifier").is_some() {
                    regional::prepare(&db, ctx, input)?
                } else {
                    crate::rds::global::prepare(&db, ctx, input)?
                }
            } else { None };
            let version = runtime.version_for(text(input,"Engine").unwrap_or("aurora-postgresql")).await?;
            let selection=data_groups::selection(input)?;
            let point_restore = if action == "RestoreDBClusterToPointInTime" { Some(backups::restore_source(store,runtime,ctx,input,true).await?) } else { None };
            let input = point_restore.as_ref().map(|(_,fields)|fields).unwrap_or(input);
            let snapshot = if action == "RestoreDBClusterFromSnapshot" {
                let db = store.lock()?;
                let (owner,snapshot) = crate::rds::snapshots::readable(&db,ctx,required(input,"SnapshotIdentifier")?,"cluster-snapshot")?;
                snapshots::reject_encrypted_shared(ctx,&owner,&snapshot)?;
                if snapshot["Status"] != "available" {
                    return Err(Error::new("InvalidDBClusterSnapshotStateFault", "Snapshot must be available"));
                }
                if snapshot["Engine"] != required(input, "Engine")? {
                    return Err(invalid("Engine must match the cluster snapshot"));
                }
                if !mysql::engine(&snapshot) && !text(&snapshot, "EngineVersion").is_some_and(|v| v.starts_with("16.") || v.starts_with("17.") || v.starts_with("18.")) {
                    return Err(Error::unsupported("Only native PostgreSQL 16, 17 or 18 snapshots can be restored"));
                }
                Some(snapshot)
            } else { point_restore.as_ref().map(|(backup,_)|backup.clone()) };
            #[cfg(feature = "discovery")]
            let prepared = network::prepare(store, ctx, action, input, services).await?;
            #[cfg(not(feature = "discovery"))]
            let prepared: Option<network::Prepared> = None;
            #[cfg(feature = "discovery")]
            let remote = text(input, "ManageMasterUserPassword") == Some("true") && remote_credentials::selected(&*store.lock()?, services)?;
            #[cfg(not(feature = "discovery"))]
            let remote = false;
            #[cfg(feature = "discovery")]
            let remote_role = role::selected(&*store.lock()?, services)?;
            let mut doc = {
                let mut db = store.lock()?;
                let tx = db.transaction()?;
                #[cfg_attr(not(feature = "discovery"), allow(unused_mut))]
                let mut doc = create(&tx, runtime, ctx, input, &version, prepared.as_ref(), snapshot.as_ref(), global_source.as_ref())?;
                #[cfg(feature = "discovery")]
                if remote_role {
                    role::prepare(&tx, ctx, &mut doc)?;
                }
                if remote {
                    doc["Local"]["SecretToken"] = json!(uuid::Uuid::new_v4().to_string());
                    doc["Local"]["PendingSecretVersion"] = json!(uuid::Uuid::new_v4().to_string());
                    tx.execute("INSERT INTO rds_credentials(token,account,region) VALUES(?1,?2,?3)", params![required(&doc["Local"], "SecretToken")?,ctx.account,ctx.region])?;
                }
                tx.commit()?;
                doc
            };
            #[cfg(feature = "discovery")]
            if remote_role {
                role::acquire(ctx, &mut doc, services).await?;
            }
            #[cfg_attr(not(feature = "discovery"), allow(unused_mut))]
            let mut sql = String::new();
            #[cfg(feature = "discovery")]
            if remote {
                let password = remote_credentials::acquire(ctx, &mut doc, text(input, "MasterUserSecretKmsKeyId"), services).await?;
                if snapshot.is_none() {
                    sql = engine_bootstrap(&doc, required(&doc,"MasterUsername")?, text(&doc,"DatabaseName").unwrap_or("postgres"), &password);
                }
            }
            let directory = runtime.directory(&doc)?;
            if let Some(backup) = import { backup.install(&directory)?; }
            private_directory(&directory).map_err(runtime_error)?;
            let admission = (|| -> Result<(), Error> {
                let mut db = store.lock()?;
                let tx = db.transaction()?;
                network::recheck(&tx, ctx, prepared.as_ref())?;
                if let Some(previous) = snapshot.as_ref() {
                    if action == "RestoreDBClusterToPointInTime" {
                        backups::recheck(&tx,ctx,previous)?;
                    } else {
                        let (_,current) = crate::rds::snapshots::readable(&tx,ctx,required(previous,"DBClusterSnapshotArn")?,"cluster-snapshot")?;
                        if current["Status"] != "available" || current["Local"]["Id"] != previous["Local"]["Id"] {
                            return Err(Error::new("InvalidDBClusterSnapshotStateFault", "Original restore snapshot is no longer available"));
                        }
                    }
                }
                let group = load(&tx, ctx, "cluster-pg", required(&doc, "DBClusterParameterGroup")?)?;
                doc["Local"]["Parameters"] = json!(parameters::settings(&group)?);
                absent(&tx, ctx, "cluster", required(&doc, "DBClusterIdentifier")?)?;
                if let Some(previous) = doc["Local"].get("SubnetGroup") {
                    let current = load(&tx, ctx, "subgrp", required(previous, "DBSubnetGroupName")?)?;
                    if current["Local"]["Id"] != previous["Local"]["Id"]
                        || current["Subnets"] != previous["Subnets"]
                        || current["VpcId"] != previous["VpcId"]
                    {
                        return Err(Error::new("InvalidDBSubnetGroupStateFault", "Subnet group changed during cluster creation; retry the request"));
                    }
                    if doc["Local"].get("NetworkToken").is_none() {
                        // IAM acquisition releases SQLite; local EC2 resources can be
                        // deleted while it is in flight, before this cluster owns them.
                        for subnet in previous["Subnets"].as_array().unwrap() {
                            let subnet = network::resource(&tx, ctx, "subnet", required(subnet, "SubnetIdentifier")?, None)?;
                            if subnet["vpcId"] != previous["VpcId"] { return Err(invalid("Subnet VPC changed during cluster creation")); }
                        }
                        for group in doc["VpcSecurityGroups"].as_array().unwrap() {
                            let group = network::resource(&tx, ctx, "security-group", required(group, "VpcSecurityGroupId")?, None)?;
                            if group["vpcId"] != previous["VpcId"] { return Err(invalid("Security group VPC changed during cluster creation")); }
                        }
                    }
                }
                #[cfg(feature = "iam")]
                if doc["Local"].get("ServiceRoleToken").is_none() {
                    crate::iam::ensure_service_linked_role(&tx, ctx, "rds.amazonaws.com", None)?;
                }
                crate::rds::global::attach(&tx,ctx,input,&mut doc)?;
                regional::attach(&tx,ctx,input,&mut doc)?;
                let mut sql = if global::secondary(&doc) {String::new()} else if remote { sql.clone() } else { bootstrap(&tx, runtime, ctx, input, &mut doc)? };
                if let Some(backup)=snapshot.as_ref(){
                    sql.push_str(&data_groups::restore(&tx,ctx,&mut doc,backup,selection)?);
                }
                if !sql.is_empty() { private_write(&directory.join("bootstrap.sql"), sql.as_bytes())?; }
                save(
                    &tx,
                    ctx,
                    "cluster",
                    required(&doc, "DBClusterIdentifier")?,
                    &doc,
                )?;
                tx.commit()?;
                Ok(())
            })();
            if let Err(error) = admission {
                fs::remove_dir_all(directory).map_err(runtime_error)?;
                return Err(error);
            }
            if snapshot.is_none() {
                finish(runtime, store, ctx, &mut live, &mut doc).await?;
                #[cfg(feature = "discovery")]
                if remote { runtime.rotate_remote_credentials(store, ctx, &mut doc, services).await?; }
            }
            return Ok(json!({"DBCluster":public(doc)}));
        }
        if matches!(action,"DeleteDBCluster"|"StopDBCluster"|"StartDBCluster"|"FailoverDBCluster"|"ModifyDBCluster"|"RebootDBCluster") {
            let current=load(&*store.lock()?,ctx,"cluster",&cluster_name(ctx,required(input,"DBClusterIdentifier")?)?)?;
            regional::guard(&current, action)?;
            if matches!(action,"DeleteDBCluster"|"StopDBCluster") && list(&*store.lock()?,ctx,"data-group")?.iter().any(|group|
                group["Local"].get("Move").is_some() && (group["Local"]["Move"]["SourceId"]==current["Local"]["Id"] || group["Local"]["TargetId"]==current["Local"]["Id"])) {
                return Err(state_error("Data group move is still in progress"));
            }
            if action == "DeleteDBCluster" && current.get("DBClusterGroupIdentifier").is_some() {
                return Err(state_error("Remove the cluster from its group first"));
            }
            if action == "DeleteDBCluster" {
                if list(&*store.lock()?,ctx,"branch")?.iter().any(|doc| doc["RootArn"] == current["DBClusterArn"]) {
                    return Err(Error::new("InvalidDBClusterStateFault", "Delete the cluster's branches first"));
                }
                guard_integration_source(&*store.lock()?, ctx, required(&current,"DBClusterArn")?, "InvalidDBClusterStateFault")?;
            }
            if matches!(action,"DeleteDBCluster"|"StopDBCluster") {
                crate::rds::shard_groups::guard(&*store.lock()?,ctx,required(&current,"DBClusterIdentifier")?)?;
            }
            if current.get("GlobalClusterIdentifier").is_some() {
                if action=="DeleteDBCluster"||matches!(action,"StopDBCluster"|"StartDBCluster"|"FailoverDBCluster") {return Err(crate::rds::global::state("Detach the regional cluster or use the global topology operation"));}
                if action=="ModifyDBCluster"||action=="RebootDBCluster" {return Err(Error::unsupported("Regional modification or reboot while attached to a global cluster"));}
            }
        }
        if action != "ModifyDBCluster" {
            for key in input
                .as_object()
                .ok_or_else(|| invalid("Expected Query fields"))?
                .keys()
            {
                match (action, key.as_str()) {
                    (_, "Action" | "Version") => {}
                    ("EnableHttpEndpoint" | "DisableHttpEndpoint", "ResourceArn") => {}
                    (
                        "DeleteDBCluster" | "StopDBCluster" | "StartDBCluster" | "RebootDBCluster" | "FailoverDBCluster",
                        "DBClusterIdentifier",
                    ) => {}
                    ("BacktrackDBCluster", "DBClusterIdentifier" | "BacktrackTo" | "Force" | "UseEarliestTimeOnPointInTimeUnavailable") => {},
                    ("ModifyCurrentDBClusterCapacity", "DBClusterIdentifier" | "Capacity" | "SecondsBeforeTimeout" | "TimeoutAction") => {},
                    ("FailoverDBCluster", "TargetDBInstanceIdentifier") => {}
                    ("DeleteDBCluster", "SkipFinalSnapshot" | "FinalDBSnapshotIdentifier") => {}
                    ("DeleteDBCluster", "DeleteAutomatedBackups") => {
                        boolean(input, key, true)?;
                    }
                    _ => return Err(Error::unsupported(&format!("RDS {action} {key}"))),
                }
            }
        }
        let http = matches!(action, "EnableHttpEndpoint" | "DisableHttpEndpoint");
        let name = cluster_name(
            ctx,
            required(
                input,
                if http {
                    "ResourceArn"
                } else {
                    "DBClusterIdentifier"
                },
            )?,
        )?;
        let mut doc = load(&*store.lock()?, ctx, "cluster", &name).map_err(|mut e| {
            if http && e.code == "DBClusterNotFoundFault" {
                e.code = "ResourceNotFoundFault".into();
            }
            e
        })?;
        if action == "BacktrackDBCluster" {
            let id = backtrack::prepare(runtime, store, ctx, input, &mut doc).await?;
            finish(runtime, store, ctx, &mut live, &mut doc).await?;
            return Ok(public(load(&*store.lock()?, ctx, "cluster-backtrack", &id)?));
        }
        if action=="ModifyCurrentDBClusterCapacity" {
            let result=capacity::modify(input,&mut doc)?;
            persist(store,ctx,&doc)?;
            return Ok(result);
        }
        if http {
            if doc["Status"] != "available" {
                return Err(Error::new(
                    "InvalidResourceStateFault",
                    "Cluster must be available",
                ));
            }
            doc["HttpEndpointEnabled"] = json!(action == "EnableHttpEndpoint");
            persist(store, ctx, &doc)?;
            return Ok(
                json!({"ResourceArn":doc["DBClusterArn"],"HttpEndpointEnabled":doc["HttpEndpointEnabled"]}),
            );
        }
        if action == "FailoverDBCluster" {
            if doc["Status"] != "available"
                || !match live.get_mut(required(&doc["Local"], "Id")?) {
                    Some(child) => child.try_wait().map_err(runtime_error)?.is_none(),
                    None => false,
                }
            {
                return Err(state_error("Cluster must be available to fail over"));
            }
            let values = doc["DBClusterMembers"]
                .as_array()
                .ok_or_else(|| runtime_error("Invalid cluster membership"))?;
            let mut candidates = values.iter().filter(|member| member["IsClusterWriter"] == false).collect::<Vec<_>>();
            if candidates.is_empty() { return Err(state_error("Cluster has no reader instance to fail over to")); }
            candidates.sort_by_key(|member| member["PromotionTier"].as_u64().unwrap_or(1));
            let target = match text(input, "TargetDBInstanceIdentifier").filter(|value| !value.trim().is_empty()) {
                Some(value) => instance_name(ctx, value)?,
                None => {
                    let mut selected = None;
                    for candidate in candidates {
                        let name = required(candidate, "DBInstanceIdentifier")?;
                        let member = load(&*store.lock()?, ctx, "db", name)?;
                        if member["DBInstanceStatus"] == "available" && members::running(runtime, &member)?
                            && readers::running(&mut live, &doc, &member)? {
                            selected = Some(name.to_owned());
                            break;
                        }
                    }
                    selected.ok_or_else(|| Error::new("InvalidDBInstanceState", "No reader member is available"))?
                }
            };
            if !values.iter().any(|member| member["DBInstanceIdentifier"] == target && member["IsClusterWriter"] == false) {
                return Err(Error::new("InvalidDBInstanceState", "Target must be a reader in this cluster"));
            }
            let member = load(&*store.lock()?, ctx, "db", &target)?;
            if member["Local"]["ClusterId"] != doc["Local"]["Id"]
                || member["DBInstanceStatus"] != "available"
                || !members::running(runtime, &member)?
                || !readers::running(&mut live, &doc, &member)?
            {
                return Err(Error::new("InvalidDBInstanceState", "Target member must be available"));
            }
            snapshots::guard_source(&*store.lock()?, ctx, &doc)?;
            doc["Local"]["Failover"] = json!({"Stage":"synchronize","Target":target});
            doc["Status"] = json!("failing-over");
            persist(store, ctx, &doc)?;
            finish_failover(runtime, store, ctx, &mut live, &mut doc).await?;
            return Ok(json!({"DBCluster":public(doc)}));
        }
        if action == "ModifyDBCluster" {
            maintenance::windows::validate(
                text(input, "PreferredBackupWindow").unwrap_or(required(&doc, "PreferredBackupWindow")?),
                text(input, "PreferredMaintenanceWindow").unwrap_or(required(&doc, "PreferredMaintenanceWindow")?),
            )?;
            if !matches!(text(&doc, "Status"), Some("available" | "stopped")) {
                return Err(state_error("Cluster must be available or stopped"));
            }
            #[cfg(feature = "discovery")]
            let prepared = network::prepare_update(store, ctx, input, &doc, services).await?;
            #[cfg(not(feature = "discovery"))]
            let prepared: Option<network::Prepared> = None;
            network::security_groups(&*store.lock()?, ctx, input, &doc, prepared.as_ref())?;
            for (key, value) in input
                .as_object()
                .ok_or_else(|| invalid("Expected Query fields"))?
            {
                match key.as_str() {
                    "Action" | "Version" | "DBClusterIdentifier" | "MasterUserPassword" => {}
                    key if key == "VpcSecurityGroupIds" || key.starts_with("VpcSecurityGroupIds.") => {}
                    key if key.starts_with("ServerlessV2ScalingConfiguration.") || key.starts_with("ScalingConfiguration.") => {}
                    "ApplyImmediately" | "AllowMajorVersionUpgrade" => {
                        boolean(input, key, false)?;
                    }
                    "DeletionProtection" | "CopyTagsToSnapshot" => {
                        doc[key] = json!(boolean(input, key, false)?)
                    }
                    "EnableHttpEndpoint" => {
                        doc["HttpEndpointEnabled"] = json!(boolean(input, key, false)?)
                    }
                    "PreferredBackupWindow" | "PreferredMaintenanceWindow" => {
                        doc[key] = json!(required(input, key)?)
                    }
                    "DBClusterGroupUpgradeWave" => {
                        if doc.get("DBClusterGroupIdentifier").is_none() {
                            return Err(state_error("Upgrade waves require a cluster group"));
                        }
                        doc[key] = json!(cluster_groups::wave(input)?);
                    }
                    "BacktrackWindow" => { backtrack::configure(input, &mut doc, false)?; }
                    "BackupRetentionPeriod" => { doc[key] = json!(crate::rds::backups::retention(input,1)?); }
                    "EngineVersion"
                        if *value == doc["EngineVersion"]
                            || value.as_str().is_some_and(|v| mysql::engine(&doc) && doc["EngineVersion"].as_str().is_some_and(|current|current.starts_with(&format!("{v}."))))
                            || value.as_str()
                                == doc["EngineVersion"]
                                    .as_str()
                                    .and_then(|v| v.split('.').next()) => {}
                    "EngineLifecycleSupport"
                        if value == "open-source-rds-extended-support-disabled" =>
                    {
                        doc[key] = value.clone()
                    }
                    "DBClusterParameterGroupName" => {
                        let name = required(input, key)?.to_lowercase();
                        let group = load(&*store.lock()?, ctx, "cluster-pg", &name)?;
                        if doc["DBClusterParameterGroup"] != name {
                            doc["DBClusterParameterGroup"] = json!(name);
                            doc["Local"]["PendingParameters"] = json!(parameters::settings(&group)?
                                .into_iter().filter(|(key, value)| doc["Local"]["Parameters"][key]["ParameterValue"] != value["ParameterValue"])
                                .collect::<BTreeMap<_,_>>());
                            parameters::status(&mut doc);
                        }
                    }
                    "ManageMasterUserPassword" | "RotateMasterUserPassword" => { boolean(input, key, false)?; }
                    "MasterUserSecretKmsKeyId" => {}
                    "EnableIAMDatabaseAuthentication"
                    | "EnableGlobalWriteForwarding"
                    | "EnableLocalWriteForwarding"
                        if value == "false" => {}
                    _ => return Err(Error::unsupported(&format!("RDS ModifyDBCluster {key}"))),
                }
            }
            capacity::configure(input,&mut doc)?;
            if let Some(scaling) = scaling(input, doc.get("ServerlessV2ScalingConfiguration"))? {
                doc["ServerlessV2ScalingConfiguration"] = scaling;
            }
            if let Some(group) = text(&doc, "DBClusterGroupIdentifier") {
                cluster_groups::validate_member(&load(&*store.lock()?, ctx, "cluster-group", group)?, &doc)?;
            }
            let credentials_changed = modify_credentials(store, runtime, ctx, input, &mut doc, #[cfg(feature = "discovery")] services).await?;
            if !credentials_changed && input.get("MasterUserPassword").is_some() {
                if doc.get("MasterUserSecret").is_some() { return Err(invalid("The master password is managed by RDS")); }
                if doc["Status"] != "available" {
                    return Err(state_error("Password changes require an available cluster"));
                }
                if doc["Local"]["PasswordPending"] == true {
                    return Err(state_error("A password update is still pending"));
                }
                let sql = password_sql(&doc,required(&doc,"MasterUsername")?,master_password(input)?);
                let path = runtime.directory(&doc)?.join("password.sql");
                private_write(&path, sql.as_bytes())?;
                doc["Local"]["PasswordPending"] = json!(true);
                if let Err(error) = persist(store, ctx, &doc) {
                    let _ = fs::remove_file(path);
                    return Err(error);
                }
                password(runtime, store, ctx, &mut doc).await?;
            } else if !network::changing_groups(input) {
                persist(store, ctx, &doc)?;
            }
            network::modify_groups(store, ctx, input, &mut doc, prepared.as_ref())?;
            if input.get("BackupRetentionPeriod").is_some() || input.get("BacktrackWindow").is_some() {
                if doc["Status"] == "available" {
                    runtime.reload(&doc).await?;
                    readers::reload(runtime, &doc).await?;
                    history::maintain(runtime, store, ctx, &mut doc).await?;
                } else if doc["BackupRetentionPeriod"] == 0 && doc["BacktrackWindow"].as_u64().unwrap_or(0) == 0 {
                    history::maintain(runtime, store, ctx, &mut doc).await?;
                } else if input.get("BacktrackWindow").is_some() {
                    backtrack::prune(runtime, store, ctx, &doc).await?;
                }
            }
            return Ok(json!({"DBCluster":public(doc)}));
        }
        if matches!(action, "DeleteDBCluster" | "StopDBCluster" | "RebootDBCluster") {
            snapshots::guard_source(&*store.lock()?, ctx, &doc)?;
        }
        if action == "DeleteDBCluster" {
            if doc["Local"].get("Backtrack").is_some() { return Err(state_error("Cluster backtrack is still in progress")); }
            if doc["Local"].get("Failover").is_some() {
                return Err(state_error("Cluster failover is still in progress"));
            }
            if doc["DeletionProtection"] == true {
                return Err(Error::new(
                    "InvalidParameterCombination",
                    "Disable deletion protection before deleting the cluster",
                ));
            }
            let skip = boolean(input, "SkipFinalSnapshot", false)?;
            if skip == input.get("FinalDBSnapshotIdentifier").is_some() {
                return Err(Error::new("InvalidParameterCombination",
                    "Specify a FinalDBSnapshotIdentifier or enable SkipFinalSnapshot"));
            }
            if doc["Status"] == "deleting" {
                return Err(state_error("Cluster is already being deleted"));
            }
            if !doc["DBClusterMembers"]
                .as_array()
                .is_some_and(Vec::is_empty)
            {
                return Err(state_error("Delete the cluster instances first"));
            }
            {
                let mut db = store.lock()?;
                let tx = db.transaction()?;
                let retain = backups::prepare(&tx, ctx, &mut doc, input)?;
                if !skip {
                    let snapshot = super::name(input, "FinalDBSnapshotIdentifier")?;
                    snapshots::prepare_final(&tx, ctx, &mut doc, &snapshot)?;
                } else {
                    doc["Status"] = json!("deleting");
                    save(&tx,ctx,"cluster",&name,&doc)?;
                }
                tx.commit()?;
                if !skip || retain { return Ok(json!({"DBCluster":public(doc)})); }
            }
        } else {
            let valid = match action {
                "StopDBCluster" | "RebootDBCluster" => doc["Status"] == "available",
                "StartDBCluster" => matches!(text(&doc, "Status"), Some("stopped" | "failed")),
                _ => false,
            };
            if !valid {
                return Err(state_error(
                    "Cluster is not in a valid state for this operation",
                ));
            }
            if matches!(action, "StartDBCluster" | "RebootDBCluster") {
                parameters::reboot(&mut doc)?;
            }
            if action == "StopDBCluster" {
                history::maintain(runtime, store, ctx, &mut doc).await?;
                history::checkpoint(runtime, store, ctx, &mut doc).await?;
                history::pause(&mut doc);
            }
            doc["Status"] = json!(match action {
                "StopDBCluster" => "stopping",
                "StartDBCluster" => "starting",
                _ => "rebooting",
            });
        }
        persist(store, ctx, &doc)?;
        finish(runtime, store, ctx, &mut live, &mut doc).await?;
        Ok(json!({"DBCluster":public(doc)}))
    }.await;
    #[cfg(feature = "discovery")]
    if matches!(action, "CreateDBCluster" | "RestoreDBClusterFromSnapshot" | "RestoreDBClusterToPointInTime" | "ModifyDBCluster" | "DeleteDBCluster")
        && let Err(error) = network::cleanup(store, services).await
    {
        tracing::warn!(%error,"Cluster network cleanup will retry");
    }
    result
}
