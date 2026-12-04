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
    if group["ClusterEnabled"] == true { return Err(Error::unsupported("Cluster-mode replica-count updates")); }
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
    if configs.len() > 1 || (!configs.is_empty() && input.get("NewReplicaCount").is_some()) {
        return Err(invalid(
            "Supply one replica count or the configuration for node group 0001",
        ));
    }
    let mut zones = vec![];
    let count = if let Some(config) = configs.into_values().next() {
        if required(&config, "NodeGroupId")? != "0001" {
            return Err(Error::new(
                "NodeGroupNotFoundFault",
                "Node group 0001 is required",
            ));
        }
        for key in config.as_object().expect("configuration").keys() {
            if !matches!(key.as_str(), "NodeGroupId" | "NewReplicaCount")
                && !key.starts_with("PreferredAvailabilityZones.PreferredAvailabilityZone.")
            {
                return Err(Error::unsupported(&format!("Replica configuration {key}")));
            }
        }
        zones = members(&config, "PreferredAvailabilityZones")?
            .into_values()
            .map(|v| required(&v, "Value").map(str::to_owned))
            .collect::<Result<_, _>>()?;
        Some(required(&config, "NewReplicaCount")?.to_owned())
    } else {
        text(input, "NewReplicaCount").map(str::to_owned)
    };
    let mut names = cluster_names(&group)?;
    let primary = required(&group["Local"], "Primary")?.to_owned();
    let current = names.len() - 1;
    let mut removed = members(input, "ReplicasToRemove")?
        .into_values()
        .map(|v| required(&v, "Value").map(str::to_owned))
        .collect::<Result<Vec<_>, _>>()?;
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
        let mut number = names
            .iter()
            .filter_map(|name| name.rsplit_once('-')?.1.parse::<u32>().ok())
            .max()
            .unwrap_or(0);
        let mut used = group["NodeGroups"][0]["NodeGroupMembers"]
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
        for index in 0..target - current {
            number = number
                .checked_add(1)
                .ok_or_else(|| invalid("Cache member number overflow"))?;
            let name = format!("{id}-{number:03}");
            absent(db, ctx, "cluster", &name)?;
            let zone = zones.get(index).cloned().unwrap_or_else(|| {
                choices
                    .iter()
                    .min_by_key(|choice| used.iter().filter(|z| z == choice).count())
                    .expect("zones")
                    .clone()
            });
            used.push(zone.clone());
            let mut doc = base.clone();
            doc["CacheClusterId"] = json!(name);
            doc["ARN"] = json!(arn(ctx, "cluster", &name));
            doc["CacheClusterStatus"] = json!("creating");
            doc["CacheClusterCreateTime"] = json!(chrono::Utc::now().to_rfc3339());
            doc["PreferredAvailabilityZone"] = json!(zone);
            doc["Tags"] = group["Tags"].clone();
            doc["Local"]["Id"] = json!(uuid::Uuid::new_v4().to_string());
            doc["Local"]["Initialized"] = json!(false);
            doc["CacheNodes"][0]["CacheNodeStatus"] = json!("creating");
            doc["CacheNodes"][0]["CacheNodeCreateTime"] = doc["CacheClusterCreateTime"].clone();
            doc["CacheNodes"][0]["CustomerAvailabilityZone"] = json!(zone);
            let port = doc["CacheNodes"][0]["Endpoint"]["Port"]
                .as_u64()
                .expect("port") as u16;
            doc["CacheNodes"][0]["Endpoint"]["Address"] = json!(allocate_address(port)?);
            if doc["Local"].get("Transport").is_some() {
                doc["Local"]
                    .as_object_mut()
                    .expect("local state")
                    .remove("Transport");
                super::transport::prepare(&mut doc)?;
            }
            save(db, ctx, "cluster", &name, &doc)?;
            group["NodeGroups"][0]["NodeGroupMembers"].as_array_mut().expect("members").push(json!({
                "CacheClusterId":name,"CacheNodeId":"0001","ReadEndpoint":doc["CacheNodes"][0]["Endpoint"],
                "PreferredAvailabilityZone":zone,"CurrentRole":"replica"
            }));
            names.push(name);
        }
    } else {
        let members = group["NodeGroups"][0]["NodeGroupMembers"]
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
        names.retain(|name| !removed.contains(name));
        group["NodeGroups"][0]["NodeGroupMembers"]
            .as_array_mut()
            .expect("members")
            .retain(|m| !removed.iter().any(|name| m["CacheClusterId"] == *name));
        group["Local"]["RemovingClusters"] = json!(removed);
    }
    group["MemberClusters"] = json!(names);
    group["Status"] = json!("modifying");
    group["NodeGroups"][0]["Status"] = json!("modifying");
    save(db, ctx, "replicationgroup", &id, &group)?;
    Ok(group)
}
