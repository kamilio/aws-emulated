//! Representative native offerings, not AWS regional hardware availability.
use super::*;

pub(super) async fn describe(
    runtime: &Databases,
    ctx: &Context,
    input: &Value,
) -> Result<Value, Error> {
    let engine = required(input, "Engine")?;
    no_filters(input)?;
    let vpc = clusters::boolean(input, "Vpc", true)?;
    let mut options = Vec::new();
    for version in engines::catalog(runtime, Some(engine), text(input, "EngineVersion")).await? {
        if text(input, "EngineVersion").is_some_and(|wanted| version["EngineVersion"] != wanted) {
            continue;
        }
        let aurora = engine.starts_with("aurora-");
        let native = runtime.pglite.is_none();
        let license = if engine.contains("mysql") {
            "general-public-license"
        } else {
            "postgresql-license"
        };
        if !vpc
            || input.get("AvailabilityZoneGroup").is_some()
            || text(input, "LicenseModel").is_some_and(|wanted| wanted != license)
        {
            continue;
        }
        // Classes are metadata locally; resource enforcement remains best effort.
        let classes = if aurora {
            &[
                "db.r5.large",
                "db.r5.xlarge",
                "db.r6g.large",
                "db.r6g.xlarge",
                "db.r7g.large",
                "db.r7g.xlarge",
                "db.serverless",
            ][..]
        } else {
            &[
                "db.t3.micro",
                "db.t3.small",
                "db.t3.medium",
                "db.t4g.micro",
                "db.t4g.small",
                "db.t4g.medium",
                "db.m5.large",
                "db.m6g.large",
                "db.r5.large",
                "db.r6g.large",
            ][..]
        };
        for class in classes {
            if text(input, "DBInstanceClass").is_some_and(|wanted| wanted != *class) {
                continue;
            }
            for storage in if aurora {
                &["aurora"][..]
            } else {
                &["gp2", "gp3", "standard"][..]
            } {
                let mut option = json!({"Engine":engine,"EngineVersion":version["EngineVersion"],"DBInstanceClass":class,
                    "LicenseModel":license,"AvailabilityZones":[{"Name":format!("{}a",ctx.region)},{"Name":format!("{}b",ctx.region)},{"Name":format!("{}c",ctx.region)}],
                    "MultiAZCapable":native,"ReadReplicaCapable":version["SupportsReadReplica"],"Vpc":true,
                    "SupportsStorageEncryption":native,"StorageType":storage,"SupportsIops":false,"SupportsStorageThroughput":false,
                    "SupportsEnhancedMonitoring":false,"SupportsIAMDatabaseAuthentication":false,"SupportsPerformanceInsights":false,
                    "AvailableProcessorFeatures":[],"SupportedEngineModes":["provisioned"],"SupportsStorageAutoscaling":!aurora && *storage != "standard",
                    "SupportsKerberosAuthentication":false,"OutpostCapable":false,"SupportedActivityStreamModes":[],
                    "SupportsGlobalDatabases":false,"SupportedNetworkTypes":["IPV4"],"SupportsClusters":aurora,
                    "SupportsDedicatedLogVolume":false,"SupportsAdditionalStorageVolumes":false,"SupportsHttpEndpoint":aurora});
                if !aurora {
                    option["MinStorageSize"] = json!(20);
                    option["MaxStorageSize"] = json!(capabilities::storage_max(storage));
                }
                options.push(option);
            }
        }
    }
    page(
        ctx,
        "DescribeOrderableDBInstanceOptions",
        input,
        "OrderableDBInstanceOptions",
        options,
    )
}
