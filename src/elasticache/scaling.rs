//! Durable membership changes for native Redis replication groups.
use super::{replication::cluster_names, runtime::*, *};

pub(super) fn change(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let id = required(input, "ReplicationGroupId")?.to_lowercase();
    let mut group = load(db, ctx, "replicationgroup", &id)?;
    if group["Status"] != "available" {
        return Err(Error::new(
            "InvalidReplicationGroupState",
            "Group must be available",
        ));
    }
    if !boolean(input, "ApplyImmediately", false)? {
        return Err(invalid("Replica changes require ApplyImmediately=true"));
    }
    let increase = action == "IncreaseReplicaCount";
    for key in input.as_object().expect("query").keys() {
        if !matches!(
            key.as_str(),
            "Action" | "Version" | "ReplicationGroupId" | "ApplyImmediately" | "NewReplicaCount"
        ) && !key.starts_with("ReplicaConfiguration.ConfigureShard.")
            && !(key.starts_with("ReplicasToRemove.member.") && !increase)
        {
            return Err(Error::unsupported(&format!("ElastiCache {action} {key}")));
        }
    }
    let configs = members(input, "ReplicaConfiguration")?;
    if !configs.is_empty() && input.get("NewReplicaCount").is_some() {
        return Err(invalid("Supply NewReplicaCount or ReplicaConfiguration"));
    }
    let removed = members(input, "ReplicasToRemove")?
        .into_values()
        .map(|v| required(&v, "Value").map(str::to_owned))
        .collect::<Result<Vec<_>, _>>()?;
    let names = cluster_names(&group)?;
    if removed.iter().collect::<BTreeSet<_>>().len() != removed.len()
        || removed.iter().any(|name| !names.contains(name))
    {
        return Err(invalid("Only distinct replica members of this group can be removed"));
    }
    let mut requested = BTreeMap::new();
    for config in configs.into_values() {
        let shard = required(&config, "NodeGroupId")?.to_owned();
        if requested.insert(shard, config).is_some() {
            return Err(invalid("Duplicate replica configuration for node group"));
        }
    }
    let shards = group["NodeGroups"].as_array().expect("shards").clone();
    if requested.keys().any(|id| !shards.iter().any(|shard| shard["NodeGroupId"] == *id)) {
        return Err(Error::new("NodeGroupNotFoundFault", "Node group does not belong to this replication group"));
    }
    for (index, shard) in shards.iter().enumerate() {
        let id = required(shard, "NodeGroupId")?;
        let removals = removed.iter().filter(|name| shard["NodeGroupMembers"].as_array().expect("members")
            .iter().any(|member| member["CacheClusterId"] == **name)).cloned().collect::<Vec<_>>();
        if !requested.is_empty() && !requested.contains_key(id) {
            if !removals.is_empty() {
                return Err(invalid("ReplicasToRemove must belong to configured node groups"));
            }
            continue;
        }
        if requested.is_empty() && input.get("NewReplicaCount").is_none() && removals.is_empty() && !removed.is_empty() {
            continue;
        }
        let config = requested.get(id).cloned().unwrap_or_else(|| json!({"NewReplicaCount":input["NewReplicaCount"]}));
        change_shard(db, ctx, &mut group, index, increase, &config, removals)?;
    }
    group["Status"] = json!("modifying");
    save(db, ctx, "replicationgroup", &id, &group)?;
    Ok(group)
}

fn change_shard(
    db: &Connection,
    ctx: &Context,
    group: &mut Value,
    index: usize,
    increase: bool,
    config: &Value,
    mut removed: Vec<String>,
) -> Result<(), Error> {
    let id = required(group, "ReplicationGroupId")?.to_owned();
    let shard = required(&group["NodeGroups"][index], "NodeGroupId")?.to_owned();
    for key in config.as_object().expect("configuration").keys() {
        if !matches!(key.as_str(), "NodeGroupId" | "NewReplicaCount")
            && !key.starts_with("PreferredAvailabilityZones.PreferredAvailabilityZone.")
        {
            return Err(Error::unsupported(&format!("Replica configuration {key}")));
        }
    }
    let mut zones = members(config, "PreferredAvailabilityZones")?
        .into_values()
        .map(|v| required(&v, "Value").map(str::to_owned))
        .collect::<Result<Vec<_>, _>>()?;
    let count = text(config, "NewReplicaCount");
    let names = group["NodeGroups"][index]["NodeGroupMembers"].as_array().expect("members")
        .iter().map(|member| required(member, "CacheClusterId").map(str::to_owned)).collect::<Result<Vec<_>, _>>()?;
    let primary = if group["ClusterEnabled"] == true {
        required(&group["Local"]["Shards"][&shard], "Primary")?
    } else {
        required(&group["Local"], "Primary")?
    }.to_owned();
    let current = names.len() - 1;
    if removed.iter().collect::<BTreeSet<_>>().len() != removed.len()
        || removed
            .iter()
            .any(|name| name == &primary || !names.contains(name))
    {
        return Err(invalid(
            "Only distinct replica members of this group can be removed",
        ));
    }
    let target = match count {
        Some(value) => value
            .parse::<usize>()
            .ok()
            .filter(|n| *n <= 5)
            .ok_or_else(|| invalid("NewReplicaCount must be 0 to 5"))?,
        None if !increase && !removed.is_empty() => current - removed.len(),
        None => return Err(invalid("Supply NewReplicaCount or replicas to remove")),
    };
    if (increase && target <= current) || (!increase && target >= current) {
        return Err(invalid(
            "Replica count must change in the requested direction",
        ));
    }
    if target == 0 && group["MultiAZ"] == "enabled" {
        return Err(invalid("Multi-AZ requires at least one replica"));
    }
    if !removed.is_empty() && current - removed.len() < target {
        return Err(invalid(
            "Too many replicas named for the requested replica count",
        ));
    }
    if !zones.is_empty() && zones.len() != target + 1 {
        return Err(invalid(
            "PreferredAvailabilityZones must include the primary and every requested replica",
        ));
    }
    if increase {
        let base = load(db, ctx, "cluster", &primary)?;
        let choices = if let Some(subnet) = text(&base, "CacheSubnetGroupName") {
            let subnet = load(db, ctx, "subnetgroup", subnet)?;
            subnet["Subnets"]
                .as_array()
                .expect("subnets")
                .iter()
                .map(|s| required(&s["SubnetAvailabilityZone"], "Name").map(str::to_owned))
                .collect::<Result<BTreeSet<_>, _>>()?
                .into_iter()
                .collect::<Vec<_>>()
        } else {
            vec![
                format!("{}a", ctx.region),
                format!("{}b", ctx.region),
                format!("{}c", ctx.region),
            ]
        };
        if zones.iter().any(|zone| !choices.contains(zone)) {
            return Err(invalid(
                "Availability zone must belong to this cache's region and subnet group",
            ));
        }
        let mut number = cluster_names(group)?
            .iter()
            .filter_map(|name| name.rsplit_once('-')?.1.parse::<u32>().ok())
            .max()
            .unwrap_or(0);
        let mut used = group["NodeGroups"][index]["NodeGroupMembers"]
            .as_array()
            .expect("members")
            .iter()
            .map(|n| required(n, "PreferredAvailabilityZone").map(str::to_owned))
            .collect::<Result<Vec<_>, _>>()?;
        if !zones.is_empty() {
            for zone in &used {
                let index = zones
                    .iter()
                    .position(|requested| requested == zone)
                    .ok_or_else(|| {
                        invalid("Requested zones must retain the existing nodes' placement")
                    })?;
                zones.remove(index);
            }
        }
        for addition in 0..target - current {
            number = number
                .checked_add(1)
                .ok_or_else(|| invalid("Cache member number overflow"))?;
            let name = format!("{id}-{number:03}");
            absent(db, ctx, "cluster", &name)?;
            let zone = zones.get(addition).cloned().unwrap_or_else(|| {
                choices
                    .iter()
                    .min_by_key(|choice| used.iter().filter(|z| z == choice).count())
                    .expect("zones")
                    .clone()
            });
            used.push(zone.clone());
            let mut doc = new_member(ctx, &base, &name, &zone)?;
            doc["Tags"] = group["Tags"].clone();
            save(db, ctx, "cluster", &name, &doc)?;
            group["NodeGroups"][index]["NodeGroupMembers"].as_array_mut().expect("members").push(json!({
                "CacheClusterId":name,"CacheNodeId":"0001","ReadEndpoint":doc["CacheNodes"][0]["Endpoint"],
                "PreferredAvailabilityZone":zone,"CurrentRole":"replica"
            }));
        }
    } else {
        let members = group["NodeGroups"][index]["NodeGroupMembers"]
            .as_array()
            .expect("members");
        let keeps_multi = |removed: &[String]| {
            let remaining = members
                .iter()
                .filter(|m| !removed.iter().any(|name| m["CacheClusterId"] == *name))
                .filter_map(|m| m["PreferredAvailabilityZone"].as_str())
                .collect::<Vec<_>>();
            if zones.iter().any(|zone| {
                remaining.iter().filter(|z| **z == zone).count()
                    < zones.iter().filter(|wanted| *wanted == zone).count()
            }) {
                return false;
            }
            group["MultiAZ"] != "enabled"
                || members
                    .iter()
                    .filter(|m| !removed.iter().any(|name| m["CacheClusterId"] == *name))
                    .filter_map(|m| m["PreferredAvailabilityZone"].as_str())
                    .collect::<BTreeSet<_>>()
                    .len()
                    >= 2
        };
        if removed.len() < current - target {
            for name in names.iter().rev().filter(|name| **name != primary) {
                if removed.contains(name) {
                    continue;
                }
                removed.push(name.clone());
                if !keeps_multi(&removed) {
                    removed.pop();
                }
                if removed.len() == current - target {
                    break;
                }
            }
        }
        if removed.len() != current - target || !keeps_multi(&removed) {
            return Err(invalid(
                "Removal must retain requested availability zones and Multi-AZ coverage",
            ));
        }
        for name in &removed {
            let mut doc = load(db, ctx, "cluster", name)?;
            super::snapshots::guard_source(db, ctx, &doc)?;
            doc["CacheClusterStatus"] = json!("deleting");
            save(db, ctx, "cluster", name, &doc)?;
        }
        group["NodeGroups"][index]["NodeGroupMembers"]
            .as_array_mut()
            .expect("members")
            .retain(|m| !removed.iter().any(|name| m["CacheClusterId"] == *name));
        if !group["Local"]["RemovingClusters"].is_array() {
            group["Local"]["RemovingClusters"] = json!([]);
        }
        group["Local"]["RemovingClusters"].as_array_mut().expect("removed members").extend(removed.into_iter().map(Value::String));
    }
    group["MemberClusters"] = json!(group["NodeGroups"].as_array().expect("shards").iter()
        .flat_map(|shard| shard["NodeGroupMembers"].as_array().expect("members"))
        .map(|member| member["CacheClusterId"].clone()).collect::<Vec<_>>());
    group["NodeGroups"][index]["Status"] = json!("modifying");
    Ok(())
}

pub(super) fn new_member(
    ctx: &Context,
    base: &Value,
    name: &str,
    zone: &str,
) -> Result<Value, Error> {
    let mut doc = base.clone();
    doc["CacheClusterId"] = json!(name);
    doc["ARN"] = json!(arn(ctx, "cluster", &name));
    doc["CacheClusterStatus"] = json!("creating");
    doc["CacheClusterCreateTime"] = json!(chrono::Utc::now().to_rfc3339());
    doc["PreferredAvailabilityZone"] = json!(zone);
    doc["Local"]["Id"] = json!(uuid::Uuid::new_v4().to_string());
    doc["Local"]["Initialized"] = json!(false);
    doc["Local"]
        .as_object_mut()
        .expect("local state")
        .remove("ClusterNodeId");
    doc["CacheNodes"][0]["CacheNodeStatus"] = json!("creating");
    doc["CacheNodes"][0]["CacheNodeCreateTime"] = doc["CacheClusterCreateTime"].clone();
    doc["CacheNodes"][0]["CustomerAvailabilityZone"] = json!(zone);
    let port = doc["CacheNodes"][0]["Endpoint"]["Port"]
        .as_u64()
        .expect("port") as u16;
    doc["CacheNodes"][0]["Endpoint"]["Address"] = json!(allocate_address(port)?);
    if doc["Local"].get("Shard").is_some() {
        let address = super::endpoints::address(&doc["CacheNodes"][0]["Endpoint"])?;
        let bus = std::net::TcpListener::bind((address.ip(), 0)).map_err(runtime_error)?;
        doc["Local"]["ClusterBusPort"] = json!(bus.local_addr().map_err(runtime_error)?.port());
    }
    if doc["Local"].get("Transport").is_some() {
        doc["Local"]
            .as_object_mut()
            .expect("local state")
            .remove("Transport");
        super::transport::prepare(&mut doc)?;
    }
    Ok(doc)
}
