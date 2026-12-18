//! Serverless API resources backed by a private native cluster and replica.
use super::{runtime::*, *};

async fn engine<'a>(
    caches: &'a Caches,
    input: &Value,
    engine: &str,
) -> Result<&'a super::engine::Runtime, Error> {
    let Some(major) = text(input, "MajorEngineVersion") else {
        return caches.engine(&json!({"Engine":engine})).await;
    };
    if major.is_empty() || !major.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid("MajorEngineVersion must be a major version number"));
    }
    caches
        .catalog()
        .await?
        .iter()
        .rev()
        .find(|runtime| {
            runtime.engine == engine && runtime.version.split('.').next() == Some(major)
        })
        .ok_or_else(|| {
            invalid(format!(
                "No installed native {engine} runtime matches major version {major}"
            ))
        })
}

fn limits(input: &Value, previous: &Value) -> Result<Value, Error> {
    let mut result = previous.clone();
    for kind in ["DataStorage", "ECPUPerSecond"] {
        for bound in ["Minimum", "Maximum"] {
            let key = format!("CacheUsageLimits.{kind}.{bound}");
            if let Some(value) = text(input, &key) {
                let value = value
                    .parse::<u64>()
                    .ok()
                    .filter(|v| *v > 0 && *v <= 1_000_000)
                    .ok_or_else(|| {
                        invalid("Cache usage limits must be positive integers up to 1000000")
                    })?;
                result[kind][bound] = json!(value);
            }
        }
        if result[kind]["Minimum"].as_u64().unwrap_or(0)
            > result[kind]["Maximum"].as_u64().unwrap_or(u64::MAX)
        {
            return Err(invalid("Minimum cache usage cannot exceed Maximum"));
        }
    }
    if text(input, "CacheUsageLimits.DataStorage.Unit").is_some_and(|v| v != "GB") {
        return Err(invalid("DataStorage Unit must be GB"));
    }
    if result.get("DataStorage").is_some() {
        result["DataStorage"]["Unit"] = json!("GB");
    }
    Ok(result)
}
fn snapshot_window(time: &str) -> Result<String, Error> {
    if time.len() != 5 || time.as_bytes()[2] != b':' {
        return Err(invalid("DailySnapshotTime must use UTC HH:MM"));
    }
    let parsed = chrono::NaiveTime::parse_from_str(time, "%H:%M")
        .map_err(|_| invalid("DailySnapshotTime must use UTC HH:MM"))?;
    Ok(format!(
        "{time}-{}",
        (parsed + chrono::Duration::hours(1)).format("%H:%M")
    ))
}

fn validate(input: &Value, action: &str) -> Result<(), Error> {
    for key in input
        .as_object()
        .ok_or_else(|| invalid("Expected Query fields"))?
        .keys()
    {
        match key.as_str() {
            "Action" | "Version" | "ServerlessCacheName" => {}
            "Description" | "Engine" | "MajorEngineVersion" | "UserGroupId"
                if action != "DeleteServerlessCache" => {}
            "SnapshotRetentionLimit" | "DailySnapshotTime" if action != "DeleteServerlessCache" => {}
            "FinalSnapshotName" if action == "DeleteServerlessCache" => {}
            _ if key.starts_with("SnapshotArnsToRestore.SnapshotArn.") && action == "CreateServerlessCache" => {}
            _ if key.starts_with("Tags.Tag.") && action == "CreateServerlessCache" => {}
            _ if key.starts_with("SubnetIds.SubnetId.") && action == "CreateServerlessCache" => {}
            _ if key.starts_with("SecurityGroupIds.SecurityGroupId.")
                && action == "CreateServerlessCache" => {}
            _ if [
                "DataStorage.Minimum",
                "DataStorage.Maximum",
                "DataStorage.Unit",
                "ECPUPerSecond.Minimum",
                "ECPUPerSecond.Maximum",
            ]
            .iter()
            .any(|s| key == &format!("CacheUsageLimits.{s}"))
                && action != "DeleteServerlessCache" => {}
            _ => return Err(Error::unsupported(&format!("{action} {key}"))),
        }
    }
    Ok(())
}
fn strings(input: &Value, key: &str) -> Result<Vec<String>, Error> {
    members(input, key)?
        .values()
        .map(|v| required(v, "Value").map(str::to_owned))
        .collect()
}
fn capacity(nodes: &mut [Value], usage: &Value) {
    for node in nodes {
        if let Some(gb) = usage["DataStorage"]["Maximum"]
            .as_u64()
            .or_else(|| usage["DataStorage"]["Minimum"].as_u64())
        {
            node["Local"]["MaxMemory"] = json!(gb * 1024 * 1024 * 1024);
        }
        node["Local"]["ECPUPerSecond"] = usage["ECPUPerSecond"]["Maximum"].clone();
    }
}
pub(super) fn project(db: &Connection, ctx: &Context, mut doc: Value) -> Result<Value, Error> {
    let group = load(
        db,
        ctx,
        "replicationgroup",
        required(&doc["Local"], "Group")?,
    )?;
    doc["Status"] = group["Status"].clone();
    if super::serverless_migration::active(&group) {
        let migration=&group["Local"]["ServerlessMigration"];
        doc["Status"]=json!("migrating");
        doc["Migration"]=json!({"Status":if migration["Phase"]=="restoring" {"cutting-over"}else{required(migration,"Phase")?},"MigrationEndpoint":group["ConfigurationEndpoint"],"CutoverMode":if migration["AutoCutover"]==true {"automatic"}else{"manual"}});
    }
    doc["Endpoint"] = group["ConfigurationEndpoint"].clone();
    doc["ReaderEndpoint"] = group["NodeGroups"][0]["ReaderEndpoint"].clone();
    doc["Engine"] = group["Engine"].clone();
    doc["FullEngineVersion"] = group["EngineVersion"].clone();
    doc["MajorEngineVersion"] = json!(
        required(&group, "EngineVersion")?
            .split('.')
            .next()
            .unwrap()
    );
    // An empty Query element becomes a non-null SDK structure. Omit absent
    // limits so Terraform does not observe an unconfigured nested block.
    if doc["CacheUsageLimits"].as_object().is_some_and(|limits| limits.is_empty()) {
        doc.as_object_mut().expect("cache").remove("CacheUsageLimits");
    }
    Ok(public(doc))
}

pub(super) fn describe(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let docs = if let Some(id) = text(input, "ServerlessCacheName") {
        vec![load(db, ctx, "serverlesscache", &id.to_lowercase())?]
    } else {
        list(db, ctx, "serverlesscache")?
    };
    let mut query = input.clone();
    for (from, to) in [("NextToken", "Marker"), ("MaxResults", "MaxRecords")] {
        if let Some(value) = query.as_object_mut().unwrap().remove(from) {
            query[to] = value;
        }
    }
    let mut result = page(
        ctx,
        "DescribeServerlessCaches",
        &query,
        "ServerlessCaches",
        docs.into_iter()
            .map(|doc| project(db, ctx, doc))
            .collect::<Result<_, _>>()?,
    )?;
    if let Some(token) = result.as_object_mut().unwrap().remove("Marker") {
        result["NextToken"] = token;
    }
    Ok(result)
}

pub(super) async fn dispatch(
    store: &Store,
    caches: &Caches,
    ctx: &Context,
    action: &str,
    input: &Value,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    let mut live = caches.children.lock().await;
    validate(input, action)?;
    if text(input, "Description").is_some_and(|value| value.chars().count() > 255) {
        return Err(invalid("Description must not exceed 255 characters"));
    }
    let name = name(input, "ServerlessCacheName")?;
    if name.len() > 40 {
        return Err(invalid("ServerlessCacheName must not exceed 40 characters"));
    }
    if action == "CreateServerlessCache" {
        let engine = engine(caches, input, required(input, "Engine")?).await?;
        let usage = limits(input, &json!({}))?;
        let retention = super::automatic::retention(input, &json!({}))?;
        let daily = text(input,"DailySnapshotTime").unwrap_or("00:00");
        let window = snapshot_window(daily)?;
        let subnets = strings(input, "SubnetIds")?;
        let groups = strings(input, "SecurityGroupIds")?;
        // Serverless always encrypts data on disk, just as it always requires TLS.
        caches.encrypted.ensure().await.map_err(runtime_error)?;
        #[cfg(feature = "discovery")]
        let prepared = network::prepare(store, ctx, action, input, services).await?;
        #[cfg(not(feature = "discovery"))]
        let prepared: Option<network::Prepared> = None;
        let group_id = format!("sl-{}", uuid::Uuid::new_v4().simple());
        let mut base = json!({"ReplicationGroupId":group_id,"ReplicationGroupDescription":text(input,"Description").unwrap_or("Serverless cache"),"Engine":engine.engine,"EngineVersion":engine.version,"CacheNodeType":"cache.t3.micro","NumNodeGroups":"1","ReplicasPerNodeGroup":"1","AutomaticFailoverEnabled":"true","SnapshotRetentionLimit":retention.to_string(),"SnapshotWindow":window,"TransitEncryptionEnabled":"true","AtRestEncryptionEnabled":"true"});
        if let Some(users) = text(input, "UserGroupId") {
            base["UserGroupIds.member.1"] = json!(users);
        }
        let doc = {
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            absent(&tx, ctx, "serverlesscache", &name)?;
            let snapshots = strings(input,"SnapshotArnsToRestore")?;
            if snapshots.len() > 1 { return Err(invalid("Restore requires exactly one serverless cache snapshot ARN")); }
            if let Some(snapshot) = snapshots.first() {
                let (kind,name) = resource(ctx,snapshot)?;
                if kind != "serverlesscachesnapshot" { return Err(invalid("Expected a serverless cache snapshot ARN")); }
                let snapshot = super::snapshots::serverless_snapshot(&tx,ctx,name)?;
                base["SnapshotName"] = snapshot["SnapshotName"].clone();
            }
            if !subnets.is_empty() {
                let mut vpc = None;
                let mut records = vec![];
                let mut seen = BTreeSet::new();
                for id in &subnets {
                    if !seen.insert(id) {
                        return Err(invalid("Duplicate subnet"));
                    }
                    let subnet = network::resource(&tx, ctx, "subnet", id, prepared.as_ref())?;
                    let current = required(&subnet, "vpcId")?.to_owned();
                    if vpc.as_ref().is_some_and(|v| v != &current) {
                        return Err(invalid("Subnets must share a VPC"));
                    }
                    vpc = Some(current);
                    records.push(json!({"SubnetIdentifier":id,"SubnetAvailabilityZone":{"Name":subnet["availabilityZone"]},"SupportedNetworkTypes":["ipv4"]}));
                }
                save(
                    &tx,
                    ctx,
                    "subnetgroup",
                    &group_id,
                    &json!({"CacheSubnetGroupName":group_id,"CacheSubnetGroupDescription":"Serverless cache","ARN":arn(ctx,"subnetgroup",&group_id),"VpcId":vpc,"Subnets":records,"Tags":{},"Local":{"Serverless":name,"NetworkSource":if prepared.is_some() {"ec2"} else {"local"}}}),
                )?;
                base["CacheSubnetGroupName"] = json!(group_id);
            }
            for (i, id) in groups.iter().enumerate() {
                base[format!("SecurityGroupIds.SecurityGroupId.{}", i + 1)] = json!(id);
            }
            let (mut group, mut nodes) = super::replication::create(&tx, ctx, &base, prepared.as_ref())?;
            super::rbac::create(&tx, ctx, &mut group, &mut nodes, &base)?;
            // Private identities protect the managed topology even without a custom user group.
            super::rbac::prepare_nodes(&mut group, &mut nodes);
            group["Status"] = json!("creating");
            group["Local"]["Serverless"] = json!(name);
            capacity(&mut nodes, &usage);
            for node in &mut nodes {
                node["Local"]["Serverless"] = json!(name);
                save(&tx, ctx, "cluster", required(node, "CacheClusterId")?, node)?;
            }
            #[cfg(feature = "iam")]
            crate::iam::ensure_service_linked_role(&tx, ctx, "elasticache.amazonaws.com", None)?;
            save(&tx, ctx, "replicationgroup", &group_id, &group)?;
            let doc = json!({"ServerlessCacheName":name,"Description":text(input,"Description").unwrap_or("Serverless cache"),"ARN":arn(ctx,"serverlesscache",&name),"Status":"creating","CreateTime":chrono::Utc::now().to_rfc3339(),"Engine":engine.engine,"MajorEngineVersion":engine.version.split('.').next(),"FullEngineVersion":engine.version,"CacheUsageLimits":usage,"SubnetIds":subnets,"SecurityGroupIds":groups,"UserGroupId":text(input,"UserGroupId"),"SnapshotRetentionLimit":retention,"DailySnapshotTime":daily,"Tags":tags(input)?,"Local":{"Group":group_id}});
            save(&tx, ctx, "serverlesscache", &name, &doc)?;
            tx.commit()?;
            doc
        };
        let group = load(&*store.lock()?, ctx, "replicationgroup", required(&doc["Local"], "Group")?)?;
        super::replication::reconcile_one(store, caches, &mut live, group).await?;
        return Ok(json!({"ServerlessCache":project(&*store.lock()?,ctx,doc)?}));
    }
    let mut doc = load(&*store.lock()?, ctx, "serverlesscache", &name)?;
    let id = required(&doc["Local"], "Group")?.to_owned();
    if super::serverless_migration::active(&load(&*store.lock()?,ctx,"replicationgroup",&id)?) {
        return Err(Error::new("InvalidServerlessCacheStateFault","Complete migration before modifying or deleting this cache"));
    }
    if action == "DeleteServerlessCache" {
        doc["Status"] = json!("deleting");
        {
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            let mut group = load(&tx, ctx, "replicationgroup", &id)?;
            if group["Status"] != "deleting" {
                for name in super::replication::cluster_names(&group)? {
                    super::snapshots::guard_source(&tx,ctx,&load(&tx,ctx,"cluster",&name)?)?;
                }
            }
            if let Some(final_snapshot) = group["Local"].get("FinalSnapshot") {
                if let Some(requested) = text(input,"FinalSnapshotName") {
                    let snapshot = super::snapshots::serverless_snapshot(&tx,ctx,requested)?;
                    if snapshot["Local"]["Id"] != final_snapshot["Id"] {
                        return Err(invalid("The final snapshot of a pending deletion cannot be changed"));
                    }
                }
            } else if let Some(name) = text(input,"FinalSnapshotName") {
                let snapshot = super::snapshots::create_serverless(&tx,ctx,&doc,name,&json!({}),false)?;
                group["Local"]["FinalSnapshot"] = json!({"Name":snapshot["SnapshotName"],"Id":snapshot["Local"]["Id"]});
            }
            group["Status"] = json!("deleting");
            for name in super::replication::cluster_names(&group)? {
                let mut node = load(&tx, ctx, "cluster", &name)?;
                node["CacheClusterStatus"] = json!("deleting");
                save(&tx, ctx, "cluster", &name, &node)?;
            }
            save(&tx, ctx, "replicationgroup", &id, &group)?;
            save(&tx, ctx, "serverlesscache", &name, &doc)?;
            tx.commit()?;
        }
        let group = load(&*store.lock()?, ctx, "replicationgroup", required(&doc["Local"], "Group")?)?;
        super::replication::reconcile_one(store, caches, &mut live, group).await?;
        return Ok(json!({"ServerlessCache":public(doc)}));
    }
    if action != "ModifyServerlessCache" {
        return Err(Error::unsupported(action));
    }
    let usage = limits(input, &doc["CacheUsageLimits"])?;
    let retention = if input.get("SnapshotRetentionLimit").is_some() {
        super::automatic::retention(input,&doc)?
    } else { doc["SnapshotRetentionLimit"].as_u64().unwrap_or(0) };
    let daily = text(input,"DailySnapshotTime").or_else(|| text(&doc,"DailySnapshotTime")).unwrap_or("00:00").to_owned();
    let window = snapshot_window(&daily)?;
    let mut group = load(&*store.lock()?, ctx, "replicationgroup", &id)?;
    if group["Status"] != "available" {
        return Err(Error::new(
            "InvalidServerlessCacheStateFault",
            "Cache must be available",
        ));
    }
    let mut update = json!({"ApplyImmediately":"true"});
    if input.get("Engine").is_some() || input.get("MajorEngineVersion").is_some() {
        let engine = engine(
            caches,
            input,
            text(input, "Engine").unwrap_or(required(&group, "Engine")?),
        )
        .await?;
        update["Engine"] = json!(engine.engine);
        update["EngineVersion"] = json!(engine.version);
    }
    let nodes = {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let mut nodes = super::replication::cluster_names(&group)?
            .iter()
            .map(|id| load(&tx, ctx, "cluster", id))
            .collect::<Result<Vec<_>, _>>()?;
        if let Some(users) = text(input, "UserGroupId") {
            let previous = text(&doc, "UserGroupId");
            if previous != Some(users) {
                if let Some(old) = previous {
                    update["UserGroupIdsToRemove.member.1"] = json!(old);
                }
                if !users.is_empty() {
                    update["UserGroupIdsToAdd.member.1"] = json!(users);
                }
                super::rbac::modify(&tx, ctx, &mut group, &mut nodes, &update)?;
                doc["UserGroupId"] = if users.is_empty() {
                    Value::Null
                } else {
                    json!(users)
                };
            }
        }
        capacity(&mut nodes, &usage);
        for node in &mut nodes {
            super::engine::modify(&tx, ctx, node, &update)?;
            node["Local"]["MemoryUpdating"] = json!(true);
            node["SnapshotRetentionLimit"] = json!(retention);
            node["SnapshotWindow"] = json!(window);
            save(&tx, ctx, "cluster", required(node, "CacheClusterId")?, node)?;
        }
        group["Engine"] = nodes[0]["Engine"].clone();
        group["EngineVersion"] = nodes[0]["EngineVersion"].clone();
        group["Status"] = json!("modifying");
        if let Some(description) = text(input, "Description") {
            doc["Description"] = json!(description);
        }
        doc["CacheUsageLimits"] = usage;
        doc["SnapshotRetentionLimit"] = json!(retention);
        doc["DailySnapshotTime"] = json!(daily);
        group["SnapshotRetentionLimit"] = json!(retention);
        group["SnapshotWindow"] = json!(window);
        save(&tx, ctx, "replicationgroup", &id, &group)?;
        save(&tx, ctx, "serverlesscache", &name, &doc)?;
        tx.commit()?;
        nodes
    };
    caches.refresh(store, &mut live, nodes).await?;
    super::replication::reconcile_one(store, caches, &mut live, group).await?;
    Ok(json!({"ServerlessCache":project(&*store.lock()?,ctx,doc)?}))
}

// A shared schedule limits all connections and both native nodes together. One
// local ECPU is a command or KiB of request data, whichever is larger. This is
// deliberately a local throughput model, not AWS CPU billing simulation.
pub(super) struct Rate {
    maximum: std::sync::atomic::AtomicU64,
    next: std::sync::Mutex<std::time::Instant>,
}
impl Rate {
    pub(super) async fn acquire(&self, bytes: usize) {
        use std::{
            sync::atomic::Ordering,
            time::{Duration, Instant},
        };
        let maximum = self.maximum.load(Ordering::Relaxed);
        if maximum == 0 {
            return;
        }
        let units = bytes.div_ceil(1024).max(1) as f64;
        let until = {
            let mut next = self.next.lock().unwrap_or_else(|e| e.into_inner());
            let now = Instant::now();
            *next = (*next).max(now - Duration::from_secs(1))
                + Duration::from_secs_f64(units / maximum as f64);
            *next
        };
        tokio::time::sleep_until(until.into()).await;
    }
}
pub(super) fn rate(caches: &Caches, doc: &Value) -> Result<Option<std::sync::Arc<Rate>>, Error> {
    if doc["Local"].get("Serverless").is_none() {
        return Ok(None);
    }
    let ctx = context(doc)?;
    let key = arn(
        &ctx,
        "replicationgroup",
        required(doc, "ReplicationGroupId")?,
    );
    let mut rates = caches.serverless_limits.lock().map_err(runtime_error)?;
    let rate = rates
        .entry(key)
        .or_insert_with(|| {
            std::sync::Arc::new(Rate {
                maximum: std::sync::atomic::AtomicU64::new(0),
                next: std::sync::Mutex::new(
                    std::time::Instant::now() - std::time::Duration::from_secs(1),
                ),
            })
        })
        .clone();
    rate.maximum.store(
        doc["Local"]["ECPUPerSecond"].as_u64().unwrap_or(0),
        std::sync::atomic::Ordering::Relaxed,
    );
    Ok(Some(rate))
}
