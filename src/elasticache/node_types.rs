//! Native resize targets from AWS node capacities, not regional availability.
//! https://docs.aws.amazon.com/AmazonElastiCache/latest/dg/CacheNodes.SupportedTypes.html
use super::*;

// Node type, usable RAM in hundredths of GiB, minimum Redis / Valkey version.
// Data tiering and distributed KV nodes require different storage semantics.
const TYPES: &[(&str, u32, &str, &str)] = &[
    ("cache.c7gn.12xlarge", 7856, "6.2", "7.2"),
    ("cache.c7gn.16xlarge", 10581, "6.2", "7.2"),
    ("cache.c7gn.2xlarge", 1294, "6.2", "7.2"),
    ("cache.c7gn.4xlarge", 2605, "6.2", "7.2"),
    ("cache.c7gn.8xlarge", 5226, "6.2", "7.2"),
    ("cache.c7gn.large", 309, "6.2", "7.2"),
    ("cache.c7gn.xlarge", 638, "6.2", "7.2"),
    ("cache.c8gn.12xlarge", 9299, "", "7.2"),
    ("cache.c8gn.16xlarge", 12465, "", "7.2"),
    ("cache.c8gn.2xlarge", 1418, "", "7.2"),
    ("cache.c8gn.4xlarge", 2968, "", "7.2"),
    ("cache.c8gn.8xlarge", 6133, "", "7.2"),
    ("cache.c8gn.large", 310, "", "7.2"),
    ("cache.c8gn.xlarge", 679, "", "7.2"),
    ("cache.m4.10xlarge", 15464, "4.0.10", "7.2"),
    ("cache.m4.2xlarge", 2970, "4.0.10", "7.2"),
    ("cache.m4.4xlarge", 6078, "4.0.10", "7.2"),
    ("cache.m4.large", 642, "4.0.10", "7.2"),
    ("cache.m4.xlarge", 1428, "4.0.10", "7.2"),
    ("cache.m5.12xlarge", 15712, "4.0.10", "7.2"),
    ("cache.m5.24xlarge", 31432, "4.0.10", "7.2"),
    ("cache.m5.2xlarge", 2604, "4.0.10", "7.2"),
    ("cache.m5.4xlarge", 5226, "4.0.10", "7.2"),
    ("cache.m5.large", 638, "4.0.10", "7.2"),
    ("cache.m5.xlarge", 1293, "4.0.10", "7.2"),
    ("cache.m6g.12xlarge", 15712, "5.0.6", "7.2"),
    ("cache.m6g.16xlarge", 20955, "5.0.6", "7.2"),
    ("cache.m6g.2xlarge", 2604, "5.0.6", "7.2"),
    ("cache.m6g.4xlarge", 5226, "5.0.6", "7.2"),
    ("cache.m6g.8xlarge", 10368, "5.0.6", "7.2"),
    ("cache.m6g.large", 638, "5.0.6", "7.2"),
    ("cache.m6g.xlarge", 1293, "5.0.6", "7.2"),
    ("cache.m7g.12xlarge", 15712, "6.2", "7.2"),
    ("cache.m7g.16xlarge", 20955, "6.2", "7.2"),
    ("cache.m7g.2xlarge", 2604, "6.2", "7.2"),
    ("cache.m7g.4xlarge", 5226, "6.2", "7.2"),
    ("cache.m7g.8xlarge", 10368, "6.2", "7.2"),
    ("cache.m7g.large", 638, "6.2", "7.2"),
    ("cache.m7g.xlarge", 1293, "6.2", "7.2"),
    ("cache.m8g.12xlarge", 18796, "", "7.2"),
    ("cache.m8g.16xlarge", 25127, "", "7.2"),
    ("cache.m8g.2xlarge", 2968, "", "7.2"),
    ("cache.m8g.4xlarge", 6133, "", "7.2"),
    ("cache.m8g.8xlarge", 12465, "", "7.2"),
    ("cache.m8g.large", 679, "", "7.2"),
    ("cache.m8g.xlarge", 1418, "", "7.2"),
    ("cache.r4.16xlarge", 40700, "4.0.10", "7.2"),
    ("cache.r4.2xlarge", 5047, "4.0.10", "7.2"),
    ("cache.r4.4xlarge", 10138, "4.0.10", "7.2"),
    ("cache.r4.8xlarge", 20326, "4.0.10", "7.2"),
    ("cache.r4.large", 1230, "4.0.10", "7.2"),
    ("cache.r4.xlarge", 2505, "4.0.10", "7.2"),
    ("cache.r5.12xlarge", 31777, "4.0.10", "7.2"),
    ("cache.r5.24xlarge", 63561, "4.0.10", "7.2"),
    ("cache.r5.2xlarge", 5282, "4.0.10", "7.2"),
    ("cache.r5.4xlarge", 10581, "4.0.10", "7.2"),
    ("cache.r5.large", 1307, "4.0.10", "7.2"),
    ("cache.r5.xlarge", 2632, "4.0.10", "7.2"),
    ("cache.r6g.12xlarge", 31777, "5.0.6", "7.2"),
    ("cache.r6g.16xlarge", 41909, "5.0.6", "7.2"),
    ("cache.r6g.2xlarge", 5282, "5.0.6", "7.2"),
    ("cache.r6g.4xlarge", 10581, "5.0.6", "7.2"),
    ("cache.r6g.8xlarge", 20955, "5.0.6", "7.2"),
    ("cache.r6g.large", 1307, "5.0.6", "7.2"),
    ("cache.r6g.xlarge", 2632, "5.0.6", "7.2"),
    ("cache.r7g.12xlarge", 31777, "6.2", "7.2"),
    ("cache.r7g.16xlarge", 41909, "6.2", "7.2"),
    ("cache.r7g.2xlarge", 5282, "6.2", "7.2"),
    ("cache.r7g.4xlarge", 10581, "6.2", "7.2"),
    ("cache.r7g.8xlarge", 20955, "6.2", "7.2"),
    ("cache.r7g.large", 1307, "6.2", "7.2"),
    ("cache.r7g.xlarge", 2632, "6.2", "7.2"),
    ("cache.r8g.12xlarge", 37790, "", "7.2"),
    ("cache.r8g.16xlarge", 50452, "", "7.2"),
    ("cache.r8g.2xlarge", 6133, "", "7.2"),
    ("cache.r8g.4xlarge", 12465, "", "7.2"),
    ("cache.r8g.8xlarge", 25127, "", "7.2"),
    ("cache.r8g.large", 1418, "", "7.2"),
    ("cache.r8g.xlarge", 2968, "", "7.2"),
    ("cache.t3.medium", 309, "4.0.10", "7.2"),
    ("cache.t3.micro", 50, "4.0.10", "7.2"),
    ("cache.t3.small", 137, "4.0.10", "7.2"),
    ("cache.t4g.medium", 309, "5.0.6", "7.2"),
    ("cache.t4g.micro", 50, "5.0.6", "7.2"),
    ("cache.t4g.small", 137, "5.0.6", "7.2"),
];

fn supported(node: &(&str, u32, &str, &str), doc: &Value) -> Result<bool, Error> {
    let minimum = match required(doc, "Engine")? {
        "redis" => node.2,
        "valkey" => node.3,
        _ => return Ok(false),
    };
    Ok(!minimum.is_empty()
        && engine::version(required(doc, "EngineVersion")?)? >= engine::version(minimum)?)
}

fn direction(
    source: &(&str, u32, &str, &str),
    target: &(&str, u32, &str, &str),
) -> Result<Option<bool>, Error> {
    let before = engine::memory_units(source.0)?;
    let after = engine::memory_units(target.0)?;
    // Existing local memory budgets deliberately differ from AWS RAM. Do not
    // advertise an AWS upsize that shrinks local capacity, or the reverse.
    Ok(if target.1 >= source.1 && after >= before {
        Some(true)
    } else if target.1 <= source.1 && after <= before {
        Some(false)
    } else {
        None
    })
}

pub(super) fn describe(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let (kind, key) = match (input.get("CacheClusterId"), input.get("ReplicationGroupId")) {
        (Some(_), None) => ("cluster", "CacheClusterId"),
        (None, Some(_)) => ("replicationgroup", "ReplicationGroupId"),
        _ => {
            return Err(Error::new(
                "InvalidParameterCombination",
                "Supply exactly one of CacheClusterId or ReplicationGroupId",
            ));
        }
    };
    let doc = load(db, ctx, kind, &name(input, key)?)?;
    let class = required(&doc, "CacheNodeType")?;
    let source = TYPES
        .iter()
        .find(|node| node.0 == class)
        .ok_or_else(|| invalid("No native resize catalog is available for this cache node type"))?;
    let mut up = Vec::new();
    let mut down = Vec::new();
    for target in TYPES {
        if target.0 != class && supported(target, &doc)? {
            match direction(source, target)? {
                Some(true) => up.push(target.0),
                Some(false) => down.push(target.0),
                None => (),
            }
        }
    }
    Ok(json!({"ScaleUpModifications":up,"ScaleDownModifications":down}))
}

pub(super) fn validate(source: &Value, target: &Value) -> Result<(), Error> {
    let Some(to) = TYPES.iter().find(|node| target["CacheNodeType"] == node.0) else {
        // Keep legacy/custom node types usable with the existing local budget.
        return Ok(());
    };
    if !supported(to, target)? {
        return Err(invalid(
            "Cache node type does not support the target engine version",
        ));
    }
    if let Some(from) = TYPES.iter().find(|node| source["CacheNodeType"] == node.0) {
        if direction(from, to)?.is_none() {
            return Err(invalid(
                "Cache node transition conflicts with native memory budgets",
            ));
        }
    }
    Ok(())
}
