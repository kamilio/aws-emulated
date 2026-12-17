//! Online shard changes use native MIGRATE and durable slot ownership checkpoints.
use super::{runtime::*, *};
use std::time::{Duration, Instant};

fn strings(input: &Value, key: &str) -> Result<Vec<String>, Error> {
    members(input, key)?
        .into_values()
        .map(|value| required(&value, "Value").map(str::to_owned))
        .collect()
}
pub(super) fn change(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    plan(db,ctx,input,false)
}
pub(super) fn rebalance(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    plan(db,ctx,input,true)
}
fn plan(db: &Connection, ctx: &Context, input: &Value, rebalance: bool) -> Result<Value, Error> {
    let id = required(input, "ReplicationGroupId")?.to_lowercase();
    let mut group = load(db, ctx, "replicationgroup", &id)?;
    if group["Status"] != "available"
        || group["ClusterEnabled"] != true
        || group["ClusterMode"] != "enabled"
    {
        return Err(Error::new(
            "InvalidReplicationGroupState",
            "Resharding requires an available cluster-mode-enabled group",
        ));
    }
    if !boolean(input, "ApplyImmediately", false)? {
        return Err(invalid("Resharding requires ApplyImmediately=true"));
    }
    for key in input.as_object().expect("query").keys() {
        if !matches!(
            key.as_str(),
            "Action" | "Version" | "ReplicationGroupId" | "NodeGroupCount" | "ApplyImmediately"
        ) && !key.starts_with("ReshardingConfiguration.ReshardingConfiguration.")
            && !key.starts_with("NodeGroupsToRemove.NodeGroupToRemove.")
            && !key.starts_with("NodeGroupsToRetain.NodeGroupToRetain.")
        {
            return Err(Error::unsupported(&format!("ElastiCache resharding {key}")));
        }
    }
    let count = required(input, "NodeGroupCount")?
        .parse::<usize>()
        .ok()
        .filter(|n| (1..=90).contains(n))
        .ok_or_else(|| invalid("NodeGroupCount must be 1 to 90"))?;
    let original = group["NodeGroups"].as_array().expect("shards").clone();
    if count == original.len() && !rebalance {
        return Err(invalid("NodeGroupCount must change"));
    }
    let removing = strings(input, "NodeGroupsToRemove")?;
    let retaining = strings(input, "NodeGroupsToRetain")?;
    for selected in [&removing, &retaining] {
        if selected.iter().collect::<BTreeSet<_>>().len() != selected.len() {
            return Err(invalid("Node group identifiers must be distinct"));
        }
        if selected
            .iter()
            .any(|id| !original.iter().any(|shard| shard["NodeGroupId"] == *id))
        {
            return Err(Error::new(
                "NodeGroupNotFoundFault",
                "Node group does not belong to this replication group",
            ));
        }
    }
    let configs = members(input, "ReshardingConfiguration")?;
    for node in super::replication::cluster_names(&group)? {
        super::snapshots::guard_source(db, ctx, &load(db, ctx, "cluster", &node)?)?;
    }
    let mut target = original.clone();
    if count < original.len() {
        if !configs.is_empty() || removing.is_empty() == retaining.is_empty() {
            return Err(invalid(
                "Scale-in requires either NodeGroupsToRemove or NodeGroupsToRetain",
            ));
        }
        target.retain(|shard| {
            if !removing.is_empty() {
                !removing.iter().any(|id| shard["NodeGroupId"] == *id)
            } else {
                retaining.iter().any(|id| shard["NodeGroupId"] == *id)
            }
        });
        if target.len() != count {
            return Err(invalid("Selected node groups must match NodeGroupCount"));
        }
    } else {
        if !removing.is_empty()
            || !retaining.is_empty()
            || !configs.is_empty() && configs.len() != count - original.len()
        {
            return Err(invalid(
                "Scale-out configuration must describe each added shard",
            ));
        }
        let base = load(db, ctx, "cluster", required(&group["Local"], "Primary")?)?;
        let template = &original[0];
        let template_members = template["NodeGroupMembers"].as_array().expect("members");
        let choices = if let Some(subnet) = text(&base, "CacheSubnetGroupName") {
            load(db, ctx, "subnetgroup", subnet)?["Subnets"]
                .as_array()
                .expect("subnets")
                .iter()
                .map(|subnet| {
                    required(&subnet["SubnetAvailabilityZone"], "Name").map(str::to_owned)
                })
                .collect::<Result<Vec<_>, _>>()?
        } else {
            vec![
                format!("{}a", ctx.region),
                format!("{}b", ctx.region),
                format!("{}c", ctx.region),
            ]
        };
        let mut number = super::replication::cluster_names(&group)?
            .iter()
            .filter_map(|name| name.rsplit_once('-')?.1.parse::<u32>().ok())
            .max()
            .unwrap_or(0);
        for addition in 0..count - original.len() {
            let config = configs.values().nth(addition).cloned().unwrap_or(json!({}));
            for key in config.as_object().expect("configuration").keys() {
                if key != "NodeGroupId"
                    && !key.starts_with("PreferredAvailabilityZones.AvailabilityZone.")
                {
                    return Err(Error::unsupported(&format!(
                        "Resharding configuration {key}"
                    )));
                }
            }
            let shard = if let Some(id) = text(&config, "NodeGroupId") {
                id.to_owned()
            } else {
                (1..=9999)
                    .map(|n| format!("{n:04}"))
                    .find(|id| !target.iter().any(|s| s["NodeGroupId"] == *id))
                    .ok_or_else(|| invalid("No free node group identifier"))?
            };
            if shard.len() != 4
                || !shard.bytes().all(|b| b.is_ascii_digit())
                || target.iter().any(|s| s["NodeGroupId"] == shard)
            {
                return Err(invalid(
                    "NodeGroupId must be a unique four-digit identifier",
                ));
            }
            let zones = strings(&config, "PreferredAvailabilityZones")?;
            if !zones.is_empty()
                && (zones.len() != template_members.len()
                    || zones.iter().any(|zone| !choices.contains(zone)))
            {
                return Err(invalid(
                    "PreferredAvailabilityZones must place every node in this region and subnet group",
                ));
            }
            if group["MultiAZ"] == "enabled"
                && !zones.is_empty()
                && zones.iter().collect::<BTreeSet<_>>().len() < 2
            {
                return Err(invalid("Multi-AZ requires at least two availability zones"));
            }
            let mut shard_doc = template.clone();
            shard_doc["NodeGroupId"] = json!(shard);
            shard_doc["Slots"] = json!("");
            shard_doc["Status"] = json!("creating");
            shard_doc["NodeGroupMembers"] = json!([]);
            let port = base["CacheNodes"][0]["Endpoint"]["Port"]
                .as_u64()
                .expect("port") as u16;
            for key in ["PrimaryEndpoint", "ReaderEndpoint"] {
                shard_doc[key] = json!({"Address":allocate_address(port)?,"Port":port});
            }
            for index in 0..template_members.len() {
                number += 1;
                let name = format!("{id}-{number:03}");
                absent(db, ctx, "cluster", &name)?;
                let zone = zones.get(index).map(String::as_str).unwrap_or(required(
                    &template_members[index],
                    "PreferredAvailabilityZone",
                )?);
                let mut node = super::scaling::new_member(ctx, &base, &name, zone)?;
                node["Local"]["Shard"] = json!(shard);
                node["Tags"] = group["Tags"].clone();
                save(db, ctx, "cluster", &name, &node)?;
                if index == 0 {
                    group["Local"]["Shards"][&shard] = json!({"Primary":name});
                }
                shard_doc["NodeGroupMembers"].as_array_mut().expect("members").push(json!({"CacheClusterId":name,"CacheNodeId":"0001",
                    "ReadEndpoint":node["CacheNodes"][0]["Endpoint"],"PreferredAvailabilityZone":zone,"CurrentRole":if index==0 {"primary"} else {"replica"}}));
            }
            group["NodeGroups"]
                .as_array_mut()
                .expect("shards")
                .push(shard_doc.clone());
            target.push(shard_doc);
        }
    }
    for (index, shard) in target.iter_mut().enumerate() {
        shard["Slots"] = json!(format!(
            "{}-{}",
            index * 16384 / count,
            (index + 1) * 16384 / count - 1
        ));
    }
    if group["Local"].get("ConfigurationReaderEndpoint").is_none() {
        group["Local"]["ConfigurationReaderEndpoint"] = original[0]["ReaderEndpoint"].clone();
    }
    group["MemberClusters"] = json!(
        group["NodeGroups"]
            .as_array()
            .expect("shards")
            .iter()
            .flat_map(|shard| shard["NodeGroupMembers"].as_array().expect("members"))
            .map(|m| m["CacheClusterId"].clone())
            .collect::<Vec<_>>()
    );
    group["Local"]["Resharding"] = json!({"Original":original,"Target":target,"Cursor":0});
    group["PendingModifiedValues"]["Resharding"] =
        json!({"SlotMigration":{"ProgressPercentage":0.0}});
    group["Status"] = json!("modifying");
    save(db, ctx, "replicationgroup", &id, &group)?;
    Ok(group)
}

fn owner(shards: &[Value], slot: usize) -> Result<&str, Error> {
    for shard in shards {
        let (low, high) = super::cluster::slots(shard)?;
        if (low..=high).contains(&slot) {
            return required(shard, "NodeGroupId");
        }
    }
    Err(runtime_error("Resharding plan does not cover this slot"))
}
fn owned(topology: &[u8]) -> Result<Vec<bool>, Error> {
    let topology = std::str::from_utf8(topology).map_err(runtime_error)?;
    let mine = topology
        .lines()
        .find(|line| {
            line.split_whitespace()
                .nth(2)
                .is_some_and(|flags| flags.split(',').any(|f| f == "myself"))
        })
        .ok_or_else(|| runtime_error("Native cluster has no local node"))?;
    let mut slots = vec![false; 16384];
    for range in mine
        .split_whitespace()
        .skip(8)
        .filter(|range| !range.starts_with('['))
    {
        let (low, high) = range.split_once('-').unwrap_or((range, range));
        let low = low.parse::<usize>().map_err(runtime_error)?;
        let high = high.parse::<usize>().map_err(runtime_error)?;
        if low > high || high >= 16384 {
            return Err(runtime_error("Invalid native slot range"));
        }
        slots[low..=high].fill(true);
    }
    Ok(slots)
}

pub(super) async fn advance(
    store: &Store,
    caches: &Caches,
    group: &mut Value,
    nodes: &[Value],
) -> Result<bool, Error> {
    let Some(plan) = group["Local"].get("Resharding").cloned() else {
        return Ok(true);
    };
    let ctx = context(group)?;
    let mut primaries = vec![];
    let mut connections = vec![];
    let mut ownership = vec![];
    for shard in group["NodeGroups"].as_array().expect("shards") {
        let id = required(shard, "NodeGroupId")?;
        let name = required(&group["Local"]["Shards"][id], "Primary")?;
        let node = nodes
            .iter()
            .find(|node| node["CacheClusterId"] == name)
            .ok_or_else(|| runtime_error("Missing resharding primary"))?;
        let mut connection = Native::open(caches, node).await?;
        ownership.push(owned(&connection.command(&["CLUSTER", "NODES"]).await?)?);
        primaries.push((id.to_owned(), node));
        connections.push(connection);
    }
    let original = plan["Original"].as_array().expect("original shards");
    let target = plan["Target"].as_array().expect("target shards");
    let mut cursor = plan["Cursor"].as_u64().expect("slot cursor") as usize;
    let mut planned = vec![];
    let mut end = cursor;
    while end < 16384 && planned.len() < 512 {
        let from = owner(original, end)?;
        let to = owner(target, end)?;
        if from != to {
            let source = primaries
                .iter()
                .position(|(id, _)| *id == from)
                .expect("source shard");
            let destination = primaries
                .iter()
                .position(|(id, _)| *id == to)
                .expect("target shard");
            planned.push((end, source, destination));
        }
        end += 1;
    }
    // Pipelining lets the native engine persist many slot changes in one fsync.
    for phase in ["IMPORTING", "MIGRATING"] {
        for index in 0..connections.len() {
            let mut commands = vec![];
            for &(slot, source, destination) in &planned {
                if !ownership[source][slot] {
                    continue;
                }
                let (selected, peer) = if phase == "IMPORTING" {
                    (destination, source)
                } else {
                    (source, destination)
                };
                if selected != index || phase == "IMPORTING" && ownership[destination][slot] {
                    continue;
                }
                commands.push(vec![
                    "CLUSTER".into(),
                    "SETSLOT".into(),
                    slot.to_string(),
                    phase.into(),
                    required(&primaries[peer].1["Local"], "ClusterNodeId")?.into(),
                ]);
            }
            connections[index].batch(&commands).await?;
        }
    }
    let deadline = Instant::now() + Duration::from_millis(150);
    let mut completed = vec![];
    for &(slot, source, destination) in &planned {
        cursor = slot;
        if ownership[source][slot] {
            loop {
                let keys = connections[source].keys(slot).await?;
                if keys.is_empty() {
                    break;
                }
                let target_node = primaries[destination].1;
                let endpoint = &target_node["CacheNodes"][0]["Endpoint"];
                let mut request = vec![
                    b"MIGRATE".to_vec(),
                    required(endpoint, "Address")?.as_bytes().to_vec(),
                    endpoint["Port"].to_string().into_bytes(),
                    vec![],
                    b"0".to_vec(),
                    b"1000".to_vec(),
                    b"REPLACE".to_vec(),
                ];
                if let Some(password) = text(&target_node["Local"]["Rbac"], "ControlPassword") {
                    request.extend([
                        b"AUTH2".to_vec(),
                        super::rbac::CONTROL.as_bytes().to_vec(),
                        password.as_bytes().to_vec(),
                    ]);
                } else if let Some(password) = super::auth::tokens(target_node).first() {
                    request.extend([b"AUTH".to_vec(), password.as_bytes().to_vec()]);
                }
                request.push(b"KEYS".to_vec());
                request.extend(keys);
                connections[source].command(&request).await?;
                if Instant::now() >= deadline {
                    break;
                }
            }
            if !connections[source].keys(slot).await?.is_empty() {
                break;
            }
        } else if !connections[source].keys(slot).await?.is_empty() {
            return Err(runtime_error(
                "A former slot owner still has keys; refusing to discard them",
            ));
        }
        completed.push((slot, destination));
        cursor = slot + 1;
        if Instant::now() >= deadline {
            break;
        }
    }
    // Publish on each destination before the other nodes. A partial batch can
    // be replayed from native ownership after an interrupted metadata commit.
    for destinations in [true, false] {
        for index in 0..connections.len() {
            let commands = completed
                .iter()
                .filter(|(_, destination)| (*destination == index) == destinations)
                .map(|(slot, destination)| {
                    Ok(vec![
                        "CLUSTER".into(),
                        "SETSLOT".into(),
                        slot.to_string(),
                        "NODE".into(),
                        required(&primaries[*destination].1["Local"], "ClusterNodeId")?.into(),
                    ])
                })
                .collect::<Result<Vec<_>, Error>>()?;
            connections[index].batch(&commands).await?;
        }
    }
    if completed.len() == planned.len() {
        cursor = end;
    }
    for connection in &mut connections {
        connection.command(&["CLUSTER", "SAVECONFIG"]).await?;
    }
    group["Local"]["Resharding"]["Cursor"] = json!(cursor);
    group["PendingModifiedValues"]["Resharding"]["SlotMigration"]["ProgressPercentage"] =
        json!(cursor as f64 * 100.0 / 16384.0);
    if cursor < 16384 {
        return Ok(false);
    }
    // Destination replicas must contain the migrated writes before old nodes disappear.
    for shard in target {
        let id = required(shard, "NodeGroupId")?;
        let primary = primaries
            .iter()
            .find(|(shard, _)| *shard == id)
            .expect("primary")
            .1;
        let info = super::cluster::replication_info(caches, primary).await?;
        let offset = info
            .get("master_repl_offset")
            .and_then(|v| v.parse::<u64>().ok())
            .ok_or_else(|| runtime_error("Missing primary replication offset"))?;
        for node in nodes.iter().filter(|node| {
            node["Local"]["Shard"] == id && node["CacheClusterId"] != primary["CacheClusterId"]
        }) {
            let info = super::cluster::replication_info(caches, node).await?;
            if !super::replication::synced(&info)
                || info
                    .get("slave_repl_offset")
                    .and_then(|v| v.parse::<u64>().ok())
                    .is_none_or(|v| v < offset)
                || !super::replication::persisted(caches, node).await?
            {
                return Ok(false);
            }
        }
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let removed: Vec<_> = nodes
        .iter()
        .filter(|node| {
            !target
                .iter()
                .any(|shard| shard["NodeGroupId"] == node["Local"]["Shard"])
        })
        .collect();
    for node in &removed {
        let mut node = (*node).clone();
        node["CacheClusterStatus"] = json!("deleting");
        save(
            &tx,
            &ctx,
            "cluster",
            required(&node, "CacheClusterId")?,
            &node,
        )?;
    }
    group["Local"]["RemovingClusters"] = json!(
        removed
            .iter()
            .map(|node| node["CacheClusterId"].clone())
            .collect::<Vec<_>>()
    );
    group["NodeGroups"] = json!(target);
    group["MemberClusters"] = json!(
        target
            .iter()
            .flat_map(|shard| shard["NodeGroupMembers"].as_array().expect("members"))
            .map(|member| member["CacheClusterId"].clone())
            .collect::<Vec<_>>()
    );
    let first = required(&target[0], "NodeGroupId")?;
    group["Local"]["Primary"] = group["Local"]["Shards"][first]["Primary"].clone();
    group["SnapshottingClusterId"] = group["Local"]["Primary"].clone();
    group["Local"]["Shards"]
        .as_object_mut()
        .expect("shards")
        .retain(|id, _| target.iter().any(|s| s["NodeGroupId"] == *id));
    group["Local"]
        .as_object_mut()
        .expect("local")
        .remove("Resharding");
    group["PendingModifiedValues"]
        .as_object_mut()
        .expect("pending")
        .remove("Resharding");
    group["Tags"] = load(
        &tx,
        &ctx,
        "replicationgroup",
        required(group, "ReplicationGroupId")?,
    )?["Tags"]
        .clone();
    save(
        &tx,
        &ctx,
        "replicationgroup",
        required(group, "ReplicationGroupId")?,
        group,
    )?;
    tx.commit()?;
    Ok(false)
}
