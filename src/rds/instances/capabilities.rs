//! Native modification capabilities and AWS default quota metadata.
use super::*;

pub(super) fn modifications(store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let identifier = instance_name(ctx, required(input, "DBInstanceIdentifier")?)?;
    let instance = load(&*store.lock()?, ctx, "db", &identifier)?;
    let mut storage = Vec::new();
    if !instance["Engine"]
        .as_str()
        .unwrap_or_default()
        .starts_with("aurora-")
    {
        let kind = required(&instance, "StorageType")?;
        let allocated = instance["AllocatedStorage"].as_u64().unwrap_or(20);
        // ModifyDBInstance currently preserves storage type and doesn't provision IOPS.
        storage.push(json!({"StorageType":kind,"StorageSize":[{"From":allocated,"To":storage_max(kind),"Step":1}],
            "ProvisionedIops":[],"IopsToStorageRatio":[],"ProvisionedStorageThroughput":[],
            "StorageThroughputToIopsRatio":[],"SupportsStorageAutoscaling":kind!="standard"}));
    }
    Ok(
        json!({"ValidDBInstanceModificationsMessage":{"Storage":storage,"ValidProcessorFeatures":[],
        "SupportsDedicatedLogVolume":false,"AdditionalStorage":{"SupportsAdditionalStorageVolumes":false,"Volumes":[]}}}),
    )
}

pub(super) fn storage_max(kind: &str) -> u64 {
    if kind == "standard" { 3072 } else { 65536 }
}
pub(super) fn validate_storage(kind: &str, allocated: u64, maximum: u64) -> Result<(), Error> {
    if allocated > storage_max(kind) || maximum > storage_max(kind) {
        return Err(invalid(format!(
            "{kind} storage cannot exceed {} GiB",
            storage_max(kind)
        )));
    }
    Ok(())
}

pub(super) fn account(store: &Store, ctx: &Context) -> Result<Value, Error> {
    let db = store.lock()?;
    let mut quotas = Vec::new();
    // https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/CHAP_Limits.html
    // Only some defaults, including the regional proxy quota, are enforced locally.
    let mumbai = ctx.region == "ap-south-1";
    for (name, kind, maximum) in [
        ("DBInstances", "db", if mumbai { 20 } else { 40 }),
        ("DBClusters", "cluster", 40),
        ("DBParameterGroups", "pg", if mumbai { 20 } else { 50 }),
        ("DBClusterParameterGroups", "cluster-pg", 50),
        ("DBSubnetGroups", "subgrp", if mumbai { 20 } else { 50 }),
        ("OptionGroups", "og", 20),
        ("ManualSnapshots", "snapshot", 100),
        ("ManualClusterSnapshots", "cluster-snapshot", 100),
        ("DBProxies", "db-proxy", proxies::MAX_PROXIES),
    ] {
        let mut resources = list(&db, ctx, kind)?;
        if matches!(kind, "pg" | "cluster-pg" | "og") {
            let field = match kind {
                "pg" => "DBParameterGroupName",
                "cluster-pg" => "DBClusterParameterGroupName",
                _ => "OptionGroupName",
            };
            resources.retain(|v| !v[field].as_str().is_some_and(|n| n.starts_with("default.")));
        }
        if matches!(kind, "snapshot" | "cluster-snapshot") {
            resources.retain(|v| v["SnapshotType"] == "manual");
        }
        quotas.push(json!({"AccountQuotaName":name,"Used":resources.len(),"Max":maximum}));
    }
    Ok(json!({"AccountQuotas":quotas}))
}

pub(super) fn sources(ctx: &Context, input: &Value) -> Result<Value, Error> {
    no_filters(input)?;
    let (regions, suffix) = ctx.regions();
    let sources = regions.into_iter()
        .filter(|region| *region != ctx.region && text(input, "RegionName").is_none_or(|wanted| wanted == *region))
        .map(|region| json!({"RegionName":region,"Endpoint":format!("rds.{region}.{suffix}"),"Status":"available",
            "SupportsDBInstanceAutomatedBackupsReplication":false}))
        .collect();
    page(
        ctx,
        "DescribeSourceRegions",
        input,
        "SourceRegions",
        sources,
    )
}
