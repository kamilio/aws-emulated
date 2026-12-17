//! Global requests reuse the regional migration journal and native slot transfer.
use super::*;

pub(super) fn change(
    db: &Connection,
    ctx: &Context,
    global: &Value,
    action: &str,
    input: &Value,
) -> Result<(), Error> {
    let id = required(global, "GlobalReplicationGroupId")?;
    let groups = members(db, ctx, id)?;
    if global["ClusterEnabled"] != true || groups.iter().any(|group| group["Status"] != "available")
    {
        return Err(state(
            "Global resharding requires available cluster-mode-enabled members",
        ));
    }
    if groups.len() != 1 {
        return Err(Error::unsupported(
            "Cross-region native cluster-mode replication is not supported",
        ));
    }
    if !boolean(input, "ApplyImmediately", false)? {
        return Err(invalid("Global resharding requires ApplyImmediately=true"));
    }
    let (owner, group) = primary(db, global, ctx)?;
    let current = group["NodeGroups"].as_array().expect("shards").len();
    let rebalance = action == "RebalanceSlotsInGlobalReplicationGroup";
    let count = if rebalance {
        current
    } else {
        required(input, "NodeGroupCount")?
            .parse::<usize>()
            .ok()
            .filter(|n| (1..=90).contains(n))
            .ok_or_else(|| invalid("NodeGroupCount must be 1 to 90"))?
    };
    if action == "IncreaseNodeGroupsInGlobalReplicationGroup" && count <= current
        || action == "DecreaseNodeGroupsInGlobalReplicationGroup" && count >= current
    {
        return Err(invalid(
            "NodeGroupCount must match the requested scaling direction",
        ));
    }
    let mut request = json!({"ReplicationGroupId":group["ReplicationGroupId"],"NodeGroupCount":count.to_string(),"ApplyImmediately":"true"});
    for field in input.as_object().expect("query").keys() {
        let allowed = matches!(
            field.as_str(),
            "Action" | "Version" | "GlobalReplicationGroupId" | "ApplyImmediately"
        ) || !rebalance && field == "NodeGroupCount"
            || action == "IncreaseNodeGroupsInGlobalReplicationGroup"
                && field.starts_with("RegionalConfigurations.RegionalConfiguration.")
            || action == "DecreaseNodeGroupsInGlobalReplicationGroup"
                && (field.starts_with("GlobalNodeGroupsToRemove.GlobalNodeGroupId.")
                    || field.starts_with("GlobalNodeGroupsToRetain.GlobalNodeGroupId."));
        if !allowed {
            return Err(invalid(format!(
                "Unexpected global resharding field {field}"
            )));
        }
    }
    let configs = super::super::members(input, "RegionalConfigurations")?;
    let mut seen = BTreeSet::new();
    for config in configs.values() {
        let region = required(config, "ReplicationGroupRegion")?;
        let member = required(config, "ReplicationGroupId")?;
        if region != owner.region || group["ReplicationGroupId"] != member {
            return Err(invalid(
                "Regional configuration must identify a member of this global datastore",
            ));
        }
        if !seen.insert((region, member)) {
            return Err(invalid("Regional configurations must be distinct"));
        }
        let shards = super::super::members(config, "ReshardingConfiguration")?;
        if shards.len() != count - current {
            return Err(invalid(
                "Regional configuration must describe every added shard",
            ));
        }
        for (key, value) in config.as_object().expect("configuration") {
            if key.starts_with("ReshardingConfiguration.ReshardingConfiguration.") {
                request[key] = value.clone();
            } else if !matches!(
                key.as_str(),
                "ReplicationGroupId" | "ReplicationGroupRegion"
            ) {
                return Err(invalid(format!(
                    "Unexpected regional configuration field {key}"
                )));
            }
        }
    }
    for (global, regional, member) in [
        (
            "GlobalNodeGroupsToRemove",
            "NodeGroupsToRemove",
            "NodeGroupToRemove",
        ),
        (
            "GlobalNodeGroupsToRetain",
            "NodeGroupsToRetain",
            "NodeGroupToRetain",
        ),
    ] {
        for (index, value) in super::super::members(input, global)? {
            request[format!("{regional}.{member}.{index}")] = json!(required(&value, "Value")?);
        }
    }
    if rebalance {
        super::super::resharding::rebalance(db, &owner, &request)?;
    } else {
        super::super::resharding::change(db, &owner, &request)?;
    }
    Ok(())
}
