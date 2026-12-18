//! Native Redis/Valkey hash slots and sharded Pub/Sub; the engine routes data.
use super::{runtime::*, *};
use std::collections::HashMap;
use tokio::process::Child;

pub(super) fn requested(db: &Connection, ctx: &Context, input: &Value) -> Result<bool, Error> {
    if let Some(mode) = text(input, "ClusterMode") {
        return match mode {
            "enabled" | "compatible" => Ok(true),
            "disabled" => Ok(false),
            _ => Err(invalid("Invalid ClusterMode")),
        };
    }
    if input.get("NumNodeGroups").is_some()
        || input.get("ReplicasPerNodeGroup").is_some()
        || !members(input, "NodeGroupConfiguration")?.is_empty()
    {
        return Ok(true);
    }
    if let Some(snapshot) = text(input, "SnapshotName")
        && load(db, ctx, "snapshot", &snapshot.to_lowercase())?["Local"].get("Sources").is_some()
    {
        return Ok(true);
    }
    if let Some(name) = text(input, "CacheParameterGroupName") {
        return Ok(
            load(db, ctx, "parametergroup", name)?["Parameters"]["cluster-enabled"]["ParameterValue"]
                == "yes",
        );
    }
    Ok(false)
}

pub(super) fn create(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    prepared: Option<&network::Prepared>,
) -> Result<(Value, Vec<Value>), Error> {
    let snapshot = text(input, "SnapshotName")
        .map(|name| load(db, ctx, "snapshot", &name.to_lowercase())).transpose()?;
    let saved = snapshot.as_ref().and_then(|snapshot| snapshot["NodeSnapshots"].as_array());
    if input.get("NumCacheClusters").is_some() {
        return Err(invalid(
            "Use NumNodeGroups and ReplicasPerNodeGroup for cluster mode",
        ));
    }
    let configs = members(input, "NodeGroupConfiguration")?;
    let count = text(input, "NumNodeGroups")
        .map(str::parse::<usize>)
        .transpose()
        .map_err(|_| invalid("Invalid NumNodeGroups"))?
        .unwrap_or_else(|| if configs.is_empty() {saved.map_or(1, Vec::len)} else {configs.len()});
    if !(1..=90).contains(&count) || !configs.is_empty() && configs.len() != count {
        return Err(invalid(
            "Supply 1 to 90 node groups and matching configuration",
        ));
    }
    if !members(input, "SnapshotArns")?.is_empty()
        && (configs.len() != count || configs.values().any(|c| text(c, "Slots").is_none()))
    {
        return Err(invalid("S3 restore requires explicit Slots for each node group"));
    }
    if text(input, "ClusterMode") == Some("compatible") && count != 1 {
        return Err(invalid("Compatible mode requires one shard"));
    }
    if saved.is_some_and(|nodes| nodes.len() != count) {
        return Err(invalid("Snapshot restore must retain the original shard count and slot ranges"));
    }
    let id = required(input, "ReplicationGroupId")?;
    let mut result = None;
    let mut nodes = vec![];
    let mut shards = vec![];
    let mut state = json!({});
    for index in 0..count {
        let config = configs.get(&(index + 1)).cloned().unwrap_or(json!({}));
        for key in config.as_object().unwrap().keys() {
            if !matches!(
                key.as_str(),
                "NodeGroupId" | "Slots" | "ReplicaCount" | "PrimaryAvailabilityZone"
            ) && !key.starts_with("ReplicaAvailabilityZones.")
            {
                return Err(Error::unsupported(&format!(
                    "Node group configuration {key}"
                )));
            }
        }
        let shard = text(&config, "NodeGroupId")
            .map(str::to_owned)
            .or_else(|| saved.and_then(|nodes| text(&nodes[index], "NodeGroupId")).map(str::to_owned))
            .unwrap_or_else(|| format!("{:04}", index + 1));
        if shard.len() != 4
            || !shard.bytes().all(|b| b.is_ascii_digit())
            || state.get(&shard).is_some()
        {
            return Err(invalid(
                "NodeGroupId must be a unique four-digit identifier",
            ));
        }
        let replicas = text(&config, "ReplicaCount")
            .or_else(|| text(input, "ReplicasPerNodeGroup"))
            .unwrap_or("0")
            .parse::<usize>()
            .ok()
            .filter(|n| *n <= 5)
            .ok_or_else(|| invalid("ReplicaCount must be 0 to 5"))?;
        let mut base = input.clone();
        base.as_object_mut().unwrap().retain(|k, _| {
            !matches!(k.as_str(), "NumNodeGroups" | "ReplicasPerNodeGroup" | "SnapshotName")
                && !k.starts_with("NodeGroupConfiguration.")
        });
        base["ClusterMode"] = json!("disabled");
        if snapshot.as_ref().is_some_and(|snapshot| snapshot["AtRestEncryptionEnabled"] == true) {
            base["AtRestEncryptionEnabled"] = json!("true");
        }
        base["NumCacheClusters"] = json!((replicas + 1).to_string());
        base["AutomaticFailoverEnabled"] = json!(if replicas > 0
            && boolean(input, "AutomaticFailoverEnabled", true)?
        {
            "true"
        } else {
            "false"
        });
        if replicas == 0 {
            base["MultiAZEnabled"] = json!("false");
        }
        if input.get("CacheParameterGroupName").is_none() {
            base["CacheParameterGroupName"] = json!(format!(
                "default.{}.cluster.on",
                super::engine::family(
                    required(input, "Engine")?,
                    required(input, "EngineVersion")?
                )?
            ));
        }
        let zones = members(&config, "ReplicaAvailabilityZones")?;
        if let Some(zone) = text(&config, "PrimaryAvailabilityZone") {
            if zones.len() != replicas {
                return Err(invalid(
                    "Supply a zone for each replica with PrimaryAvailabilityZone",
                ));
            }
            base["PreferredCacheClusterAZs.AvailabilityZone.1"] = json!(zone);
            for (i, zone) in zones.values().enumerate() {
                base[format!("PreferredCacheClusterAZs.AvailabilityZone.{}", i + 2)] =
                    zone["Value"].clone();
            }
        }
        let (mut group, mut members) = super::replication::create(db, ctx, &base, prepared)?;
        let mut member_names = vec![];
        for doc in &mut members {
            let name = format!("{id}-{:03}", nodes.len() + member_names.len() + 1);
            absent(db, ctx, "cluster", &name)?;
            doc["CacheClusterId"] = json!(name);
            doc["ARN"] = json!(arn(ctx, "cluster", &name));
            doc["Local"]["Shard"] = json!(shard);
            if member_names.is_empty() && let Some(snapshot) = text(input, "SnapshotName") {
                super::snapshots::restore(db, ctx, doc, snapshot)?;
            }
            let address = super::endpoints::address(&doc["CacheNodes"][0]["Endpoint"])?;
            let bus = std::net::TcpListener::bind((address.ip(), 0)).map_err(runtime_error)?;
            doc["Local"]["ClusterBusPort"] = json!(bus.local_addr().map_err(runtime_error)?.port());
            member_names.push(name);
        }
        let primary = &member_names[0];
        let node_group = &mut group["NodeGroups"][0];
        node_group["NodeGroupId"] = json!(shard);
        let start = index * 16384 / count;
        let end = (index + 1) * 16384 / count - 1;
        let slots = text(&config, "Slots")
            .map(str::to_owned)
            .or_else(|| saved.and_then(|nodes| nodes.iter().find(|node| node["NodeGroupId"] == shard))
                .and_then(|node| text(&node["NodeGroupConfiguration"], "Slots")).map(str::to_owned))
            .unwrap_or_else(|| format!("{start}-{end}"));
        if let Some(saved) = saved {
            let original = saved.iter().find(|node| node["NodeGroupId"] == shard)
                .ok_or_else(|| invalid("Snapshot has no matching node group"))?;
            if text(&original["NodeGroupConfiguration"], "Slots").is_some_and(|range| range != slots) {
                return Err(invalid("Snapshot restore must retain the original shard count and slot ranges"));
            }
        }
        node_group["Slots"] = json!(slots);
        for (i, member) in node_group["NodeGroupMembers"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .enumerate()
        {
            member["CacheClusterId"] = json!(member_names[i]);
        }
        state[&shard] = json!({"Primary":primary});
        shards.push(node_group.clone());
        nodes.extend(members);
        if result.is_none() {
            result = Some(group);
        }
    }
    let mut coverage = vec![false; 16384];
    for shard in &shards {
        let (start, end) = slots(shard)?;
        for used in &mut coverage[start..=end] {
            if *used {
                return Err(invalid("Shard slot ranges overlap"));
            }
            *used = true;
        }
    }
    if coverage.contains(&false) {
        return Err(invalid("Shards must cover every hash slot"));
    }
    let mut group = result.unwrap();
    group["MemberClusters"] = json!(
        nodes
            .iter()
            .map(|d| d["CacheClusterId"].clone())
            .collect::<Vec<_>>()
    );
    group["NodeGroups"] = json!(shards);
    group["ClusterEnabled"] = json!(true);
    group["ClusterMode"] = json!(text(input, "ClusterMode").unwrap_or("enabled"));
    group["AutomaticFailover"] = json!(if boolean(input, "AutomaticFailoverEnabled", true)? {
        "enabled"
    } else {
        "disabled"
    });
    group["ConfigurationEndpoint"] = group["NodeGroups"][0]["PrimaryEndpoint"].clone();
    group["Local"]["Shards"] = state;
    group["Local"]["Primary"] = nodes[0]["CacheClusterId"].clone();
    group["SnapshottingClusterId"] = nodes[0]["CacheClusterId"].clone();
    Ok((group, nodes))
}

pub(super) fn slots(shard: &Value) -> Result<(usize, usize), Error> {
    let (start, end) = required(shard, "Slots")?
        .split_once('-')
        .ok_or_else(|| invalid("Slots must be start-end"))?;
    let start = start.parse().map_err(|_| invalid("Invalid slot range"))?;
    let end = end.parse().map_err(|_| invalid("Invalid slot range"))?;
    if start > end || end >= 16384 {
        return Err(invalid("Slot range must be within 0-16383"));
    }
    Ok((start, end))
}

pub(super) fn configuration(doc: &Value) -> Result<String, Error> {
    if doc["Local"].get("Shard").is_none() {
        return Ok(String::new());
    }
    let endpoint = &doc["CacheNodes"][0]["Endpoint"];
    let mut config = format!(
        "cluster-enabled yes\ncluster-config-file nodes.conf\ncluster-node-timeout 3000\ncluster-replica-no-failover yes\ncluster-allow-replica-migration no\ncluster-port {}\ncluster-announce-bus-port {}\ncluster-announce-ip {}\n",
        doc["Local"]["ClusterBusPort"],
        doc["Local"]["ClusterBusPort"],
        required(endpoint, "Address")?,
    );
    for (key, value) in transport_settings(doc) {
        config.push_str(&format!("{key} {value}\n"));
    }
    Ok(config)
}

pub(super) fn transport_settings(doc: &Value) -> Vec<(&'static str, String)> {
    if doc["Local"].get("Shard").is_none() { return vec![]; }
    let encrypted = doc["TransitEncryptionEnabled"] == true;
    let port = doc["CacheNodes"][0]["Endpoint"]["Port"].to_string();
    vec![
        ("cluster-announce-port", if !encrypted || doc["TransitEncryptionMode"] == "preferred" { port.clone() } else { "0".into() }),
        ("cluster-announce-tls-port", if encrypted { port } else { "0".into() }),
        ("tls-cluster", if encrypted { "yes" } else { "no" }.into()),
    ]
}

pub(super) async fn reconcile(
    store: &Store,
    caches: &Caches,
    live: &mut HashMap<String, Child>,
    mut group: Value,
) -> Result<(), Error> {
    let ctx = context(&group)?;
    let id = required(&group, "ReplicationGroupId")?.to_owned();
    super::serverless_migration::advance(store,caches,live,&mut group).await?;
    super::transport::reconcile(store, caches, live, &mut group).await?;
    if group["Local"].get("Resharding").is_none() {
        promote(store, caches, live, &mut group).await?;
    }
    let mut nodes = vec![];
    for name in super::replication::cluster_names(&group)? {
        let mut doc = load(&*store.lock()?, &ctx, "cluster", &name)?;
        if caches.start(store, live, &doc).await? {
            available(&mut doc);
            save_cluster(store, &doc)?;
        }
        if doc["Local"].get("ClusterNodeId").is_none() {
            doc["Local"]["ClusterNodeId"] = json!(
                String::from_utf8(command(caches, &doc, &["CLUSTER".into(), "MYID".into()]).await?)
                    .map_err(runtime_error)?
            );
            save_cluster(store, &doc)?;
        }
        nodes.push(doc);
    }
    // Stop every removed replica before forgetting it, so its gossip cannot
    // reintroduce a node that another member has already forgotten. Keep its
    // metadata until all survivors have persisted the updated native topology.
    let mut removed = vec![];
    for name in group["Local"]["RemovingClusters"].as_array().into_iter().flatten() {
        let doc = match load(&*store.lock()?, &ctx, "cluster", name.as_str().expect("member name")) {
            Ok(doc) => doc,
            Err(error) if error.status == StatusCode::NOT_FOUND => continue,
            Err(error) => return Err(error),
        };
        let id = required(&doc["Local"], "Id")?;
        caches.transports.lock().await.remove(id);
        if let Some(mut child) = live.remove(id) {
            stop_child(&mut child).await;
        }
        wait_previous(&caches.directory(&doc)?).await?;
        removed.push(doc);
    }
    for doc in removed {
        if let Some(id) = text(&doc["Local"], "ClusterNodeId") {
            for node in &nodes {
                let topology = String::from_utf8(command(caches, node, &["CLUSTER".into(), "NODES".into()]).await?)
                    .map_err(runtime_error)?;
                if topology.lines().any(|line| line.split_whitespace().next() == Some(id)) {
                    command(caches, node, &["CLUSTER".into(), "FORGET".into(), id.into()]).await?;
                }
            }
        }
        caches.delete_cluster(store, live, &doc).await?;
    }
    group["Local"].as_object_mut().expect("local state").remove("RemovingClusters");
    // Native gossip exchanges topology; no Rust proxy handles keys or Pub/Sub.
    let seed = &nodes[0];
    let known =
        String::from_utf8(command(caches, seed, &["CLUSTER".into(), "NODES".into()]).await?)
            .map_err(runtime_error)?;
    for node in &nodes[1..] {
        if !known.contains(required(&node["Local"], "ClusterNodeId")?) {
            command(
                caches,
                seed,
                &[
                    "CLUSTER".into(),
                    "MEET".into(),
                    required(&node["CacheNodes"][0]["Endpoint"], "Address")?.into(),
                    node["CacheNodes"][0]["Endpoint"]["Port"].to_string(),
                    node["Local"]["ClusterBusPort"].to_string(),
                ],
            )
            .await?;
        }
    }
    let mut ready = true;
    for shard in group["NodeGroups"].as_array().unwrap().clone() {
        let shard_id = required(&shard, "NodeGroupId")?;
        let primary_name = required(&group["Local"]["Shards"][shard_id], "Primary")?;
        let primary = nodes
            .iter()
            .find(|n| n["CacheClusterId"] == primary_name)
            .ok_or_else(|| Error::internal("Missing shard primary"))?;
        let topology =
            String::from_utf8(command(caches, primary, &["CLUSTER".into(), "NODES".into()]).await?)
                .map_err(runtime_error)?;
        let mine = topology
            .lines()
            .find(|line| {
                line.split_whitespace()
                    .nth(2)
                    .is_some_and(|f| f.split(',').any(|v| v == "myself"))
            })
            .ok_or_else(|| runtime_error("Native cluster has no local node"))?;
        if group["Local"].get("Resharding").is_none() {
            let (start, end) = slots(&shard)?;
            // Loading an RDB can assign only the slots containing restored keys.
            // Fill the remaining configured ranges before advertising readiness.
            let mut assigned = vec![false; 16384];
            for range in mine.split_whitespace().skip(8) {
                let (low, high) = range.split_once('-').unwrap_or((range, range));
                let low = low.parse::<usize>().map_err(runtime_error)?;
                let high = high.parse::<usize>().map_err(runtime_error)?;
                if low < start || high > end || low > high {
                    return Err(runtime_error("Native shard owns slots outside its configured range"));
                }
                assigned[low..=high].fill(true);
            }
            let mut add = vec!["CLUSTER".into(), "ADDSLOTSRANGE".into()];
            let mut slot = start;
            while slot <= end {
                if assigned[slot] { slot += 1; continue; }
                let low = slot;
                while slot <= end && !assigned[slot] { slot += 1; }
                add.extend([low.to_string(), (slot-1).to_string()]);
            }
            if add.len() > 2 {
                command(caches, primary, &add).await?;
            }
        }
        let primary_id = required(&primary["Local"], "ClusterNodeId")?;
        let mut readers = vec![];
        for replica in nodes
            .iter()
            .filter(|n| n["Local"]["Shard"] == shard_id && n["CacheClusterId"] != primary_name)
        {
            let topology = String::from_utf8(
                command(caches, replica, &["CLUSTER".into(), "NODES".into()]).await?,
            )
            .map_err(runtime_error)?;
            let mine = topology
                .lines()
                .find(|line| {
                    line.starts_with(
                        required(&replica["Local"], "ClusterNodeId").unwrap_or_default(),
                    )
                })
                .unwrap_or("");
            if mine.split_whitespace().nth(3) != Some(primary_id) {
                if !topology.contains(primary_id) {
                    ready = false;
                    continue;
                }
                command(
                    caches,
                    replica,
                    &["CLUSTER".into(), "REPLICATE".into(), primary_id.into()],
                )
                .await?;
            }
            let info = replication_info(caches, replica).await?;
            let status = String::from_utf8(
                command(caches, replica, &["CLUSTER".into(), "INFO".into()]).await?,
            ).map_err(runtime_error)?;
            if super::replication::synced(&info)
                && super::replication::persisted(caches, replica).await?
                && status.lines().any(|line| line == "cluster_state:ok")
            {
                readers.push(super::endpoints::address(
                    &replica["CacheNodes"][0]["Endpoint"],
                )?);
            } else {
                ready = false;
            }
        }
        let writer = super::endpoints::address(&primary["CacheNodes"][0]["Endpoint"])?;
        if readers.is_empty() && shard["NodeGroupMembers"].as_array().unwrap().len() == 1 {
            readers.push(writer);
        }
        let key = if shard["PrimaryEndpoint"] == group["ConfigurationEndpoint"] {
            required(&group, "ARN")?.to_owned()
        } else {
            format!("{}:{shard_id}", required(&group, "ARN")?)
        };
        let mut endpoints = caches.endpoints.lock().await;
        if !endpoints.contains_key(&key) {
            endpoints.insert(
                key.clone(),
                super::endpoints::Endpoints::bind(&json!({"NodeGroups":[shard]})).await?,
            );
        }
        if let Some(route)=super::serverless_migration::route(caches,&group,primary).await? {
            endpoints.get(&key).unwrap().update(route,vec![]);
        } else {
            endpoints.get(&key).unwrap().update(vec![writer], readers);
        }
        drop(endpoints);
        let status =
            String::from_utf8(command(caches, primary, &["CLUSTER".into(), "INFO".into()]).await?)
                .map_err(runtime_error)?;
        ready &= status.lines().any(|line| line == "cluster_state:ok");
    }
    // The configuration address survives removal of its original first shard.
    if group["NodeGroups"][0]["PrimaryEndpoint"] != group["ConfigurationEndpoint"] {
        let first = &group["NodeGroups"][0];
        let primary = required(&group["Local"]["Shards"][required(first,"NodeGroupId")?],"Primary")?;
        let node = nodes.iter().find(|node|node["CacheClusterId"]==primary).ok_or_else(||runtime_error("Missing configuration target"))?;
        let writer = super::endpoints::address(&node["CacheNodes"][0]["Endpoint"])?;
        let key = required(&group,"ARN")?.to_owned();
        let mut endpoints = caches.endpoints.lock().await;
        if !endpoints.contains_key(&key) {
            endpoints.insert(key.clone(),super::endpoints::Endpoints::bind(&json!({"NodeGroups":[{
                "PrimaryEndpoint":group["ConfigurationEndpoint"],"ReaderEndpoint":group["Local"]["ConfigurationReaderEndpoint"]}]})).await?);
        }
        let mut readers = nodes.iter().filter(|node|node["Local"]["Shard"]==first["NodeGroupId"] && node["CacheClusterId"]!=primary)
            .map(|node|super::endpoints::address(&node["CacheNodes"][0]["Endpoint"])).collect::<Result<Vec<_>,_>>()?;
        if readers.is_empty() { readers.push(writer); }
        endpoints.get(&key).expect("configuration endpoint").update(vec![writer],readers);
    }
    let prefix = format!("{}:",required(&group,"ARN")?);
    caches.endpoints.lock().await.retain(|key,_|!key.starts_with(&prefix)
        || group["NodeGroups"].as_array().expect("shards").iter().any(|shard|key==&format!("{prefix}{}",shard["NodeGroupId"].as_str().expect("id"))));
    super::auth::reconcile(store, caches, live, &mut group).await?;
    if ready {
        super::rbac::reconcile(store, caches, live, &mut group).await?;
    }
    if ready {
        ready = super::resharding::advance(store,caches,&mut group,&nodes).await?;
    }
    super::serverless_migration::finish(store,caches,live,&mut group,ready).await?;
    group["Status"] = json!(if super::serverless_migration::active(&group) {
        "migrating"
    } else if ready {
        "available"
    } else if group["Status"] == "creating" {
        "creating"
    } else {
        "modifying"
    });
    if group["Status"] == "available" {
        let local = group["Local"].as_object_mut().unwrap();
        local.remove("FailoverPending");
        local.remove("TestFailover");
    }
    let status = group["Status"].clone();
    for shard in group["NodeGroups"].as_array_mut().unwrap() {
        shard["Status"] = status.clone();
    }
    let db = store.lock()?;
    group["Tags"] = load(&db,&ctx,"replicationgroup",&id)?["Tags"].clone();
    save(&db, &ctx, "replicationgroup", &id, &group)
}

pub(super) async fn replication_info(
    caches: &Caches,
    node: &Value,
) -> Result<BTreeMap<String, String>, Error> {
    Ok(
        String::from_utf8(command(caches, node, &["INFO".into(), "replication".into()]).await?)
            .map_err(runtime_error)?
            .lines()
            .filter_map(|line| line.split_once(':').map(|(k, v)| (k.into(), v.into())))
            .collect(),
    )
}

async fn promote(
    store: &Store,
    caches: &Caches,
    live: &mut HashMap<String, Child>,
    group: &mut Value,
) -> Result<(), Error> {
    let ctx = context(group)?;
    for index in 0..group["NodeGroups"].as_array().unwrap().len() {
        let shard = required(&group["NodeGroups"][index], "NodeGroupId")?.to_owned();
        let previous = required(&group["Local"]["Shards"][&shard], "Primary")?.to_owned();
        let source = load(&*store.lock()?, &ctx, "cluster", &previous)?;
        let planned = group["Local"]["FailoverShard"] == shard;
        let failed =
            source["CacheClusterStatus"] == "failed" && group["AutomaticFailover"] == "enabled";
        if !planned && !failed {
            continue;
        }
        let members = group["NodeGroups"][index]["NodeGroupMembers"]
            .as_array()
            .unwrap();
        if members.len() < 2 {
            continue;
        }
        let required_offset = if planned && source["CacheClusterStatus"] != "failed" {
            command(
                caches,
                &source,
                &[
                    "CLIENT".into(),
                    "PAUSE".into(),
                    "5000".into(),
                    "WRITE".into(),
                ],
            )
            .await?;
            replication_info(caches, &source)
                .await?
                .get("master_repl_offset")
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0)
        } else {
            0
        };
        let mut candidates = vec![];
        for member in members {
            if member["CacheClusterId"] == previous {
                continue;
            }
            let node = load(
                &*store.lock()?,
                &ctx,
                "cluster",
                required(member, "CacheClusterId")?,
            )?;
            let Ok(info) = replication_info(caches, &node).await else {
                continue;
            };
            let role = info.get("role").map(String::as_str);
            let offset = info
                .get(if role == Some("master") {
                    "master_repl_offset"
                } else {
                    "slave_repl_offset"
                })
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0);
            if offset < required_offset
                || info
                    .get("master_sync_in_progress")
                    .is_some_and(|v| v != "0")
            {
                continue;
            }
            if role == Some("master") {
                // Adopt a native promotion whose metadata commit was interrupted.
                let topology = String::from_utf8(
                    command(caches, &node, &["CLUSTER".into(), "NODES".into()]).await?,
                )
                .map_err(runtime_error)?;
                if !topology.lines().any(|line| {
                    line.split_whitespace()
                        .nth(2)
                        .is_some_and(|v| v.contains("myself"))
                        && line.split_whitespace().count() > 8
                }) {
                    continue;
                }
            } else if role != Some("slave") {
                continue;
            }
            candidates.push((role == Some("master"), offset, node));
        }
        candidates.sort_by_key(|(promoted, offset, _)| (*promoted, *offset));
        let Some((promoted, _, node)) = candidates.pop() else {
            return Err(runtime_error(
                "Shard failover is waiting for a synchronized replica",
            ));
        };
        if !promoted {
            command(
                caches,
                &node,
                &["CLUSTER".into(), "FAILOVER".into(), "TAKEOVER".into()],
            )
            .await?;
        }
        let selected = required(&node, "CacheClusterId")?.to_owned();
        if planned && let Some(test) = group["Local"].get_mut("TestFailover") {
            test["Promoted"] = json!(selected);
        }
        group["Local"]["Shards"][&shard]["Primary"] = json!(selected);
        group["Local"]["FailoverPending"] = json!(true);
        group["Local"]
            .as_object_mut()
            .unwrap()
            .remove("FailoverShard");
        for member in group["NodeGroups"][index]["NodeGroupMembers"]
            .as_array_mut()
            .unwrap()
        {
            member["CurrentRole"] = json!(if member["CacheClusterId"] == selected {
                "primary"
            } else {
                "replica"
            });
        }
        if index == 0 {
            group["Local"]["Primary"] = json!(selected);
            group["SnapshottingClusterId"] = json!(selected);
        }
        group["Status"] = json!("modifying");
        save(
            &*store.lock()?,
            &ctx,
            "replicationgroup",
            required(group, "ReplicationGroupId")?,
            group,
        )?;
        if let Some(mut child) = live.remove(required(&source["Local"], "Id")?) {
            stop_child(&mut child).await;
        }
    }
    Ok(())
}

pub(super) async fn test_failover(
    store: &Store,
    caches: &Caches,
    live: &mut HashMap<String, Child>,
    ctx: &Context,
    input: &Value,
) -> Result<Value, Error> {
    let id = required(input, "ReplicationGroupId")?;
    let mut group = load(&*store.lock()?, ctx, "replicationgroup", id)?;
    let shard = required(input, "NodeGroupId")?;
    let node = group["NodeGroups"]
        .as_array()
        .unwrap()
        .iter()
        .find(|n| n["NodeGroupId"] == shard)
        .ok_or_else(|| Error::new("NodeGroupNotFoundFault", "Node group does not exist"))?;
    if node["NodeGroupMembers"].as_array().unwrap().len() < 2 {
        return Err(invalid("Failover requires a replica"));
    }
    if group["Status"] != "available" {
        return Err(Error::new(
            "InvalidReplicationGroupState",
            "Group must be available",
        ));
    }
    group["Local"]["TestFailover"] = json!({
        "Shard": shard, "Primary": group["Local"]["Shards"][shard]["Primary"]
    });
    group["Local"]["FailoverShard"] = json!(shard);
    group["Status"] = json!("modifying");
    save(&*store.lock()?, ctx, "replicationgroup", id, &group)?;
    if let Err(error) = reconcile(store, caches, live, group).await {
        if error.code != "CacheRuntimeError" {
            return Err(error);
        }
        tracing::warn!(%error,"Native shard failover will retry");
    }
    Ok(json!({"ReplicationGroup":public(load(&*store.lock()?,ctx,"replicationgroup",id)?)}))
}

pub(super) fn is_primary(group: &Value, doc: &Value) -> bool {
    if let Some(shard) = text(&doc["Local"], "Shard") {
        doc["CacheClusterId"] == group["Local"]["Shards"][shard]["Primary"]
    } else {
        doc["CacheClusterId"] == group["Local"]["Primary"]
    }
}
