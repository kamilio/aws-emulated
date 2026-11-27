use super::{App, Context, Error, bad, cluster, required, save_cluster, timestamp};
use rusqlite::params;
use serde_json::{Value, json};

fn size(value: &Value) -> Result<u64, Error> {
    value
        .as_u64()
        .filter(|size| (1..=16384).contains(size))
        .ok_or_else(|| bad("Storage volume size must be between 1 and 16384 GiB"))
}

fn throughput(value: &Value) -> Result<(), Error> {
    let fields = value
        .as_object()
        .ok_or_else(|| bad("provisionedThroughput must be an object"))?;
    if fields
        .keys()
        .any(|key| !["enabled", "volumeThroughput"].contains(&key.as_str()))
    {
        return Err(bad("Invalid provisionedThroughput field"));
    }
    match value["enabled"].as_bool() {
        Some(false) if value.get("volumeThroughput").is_none() => Ok(()),
        Some(true) => Err(Error::unsupported("MSK provisioned EBS throughput")),
        _ => Err(bad(
            "Disabled provisioned throughput cannot specify volumeThroughput",
        )),
    }
}

pub(super) fn initialize(info: &mut Value) -> Result<(), Error> {
    if let Some(mode) = info.get("storageMode")
        && mode != "LOCAL"
    {
        return Err(Error::unsupported("MSK tiered storage"));
    }
    let group = info["brokerNodeGroupInfo"]
        .as_object_mut()
        .ok_or_else(|| bad("brokerNodeGroupInfo is required"))?;
    let storage = group.entry("storageInfo").or_insert(json!({}));
    let fields = storage
        .as_object_mut()
        .ok_or_else(|| bad("storageInfo must be an object"))?;
    if fields.keys().any(|key| key != "ebsStorageInfo") {
        return Err(bad("Invalid storageInfo field"));
    }
    let ebs = fields.entry("ebsStorageInfo").or_insert(json!({}));
    let fields = ebs
        .as_object_mut()
        .ok_or_else(|| bad("ebsStorageInfo must be an object"))?;
    if fields
        .keys()
        .any(|key| !["volumeSize", "provisionedThroughput"].contains(&key.as_str()))
    {
        return Err(bad("Invalid ebsStorageInfo field"));
    }
    size(fields.entry("volumeSize").or_insert(json!(1000)))?;
    if let Some(value) = ebs.get("provisionedThroughput") {
        throughput(value)?;
    }
    Ok(())
}

pub(super) fn update(
    app: &App,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let arn = required(input, "clusterArn")?;
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    let mut info = cluster(&tx, ctx, arn)?;
    super::serverless::provisioned(&info)?;
    if info["state"] != "ACTIVE" {
        return Err(bad("The cluster must be ACTIVE before updating storage"));
    }
    if info["currentVersion"] != required(input, "currentVersion")? {
        return Err(bad(
            "The supplied currentVersion does not match the cluster",
        ));
    }
    let requested = if action == "UpdateBrokerStorage" {
        let volumes = input["targetBrokerEBSVolumeInfo"]
            .as_array()
            .filter(|values| values.len() == 1)
            .ok_or_else(|| bad("Supply one targetBrokerEBSVolumeInfo entry for All brokers"))?;
        if required(&volumes[0], "kafkaBrokerNodeId")? != "All" {
            return Err(Error::unsupported(
                "MSK storage updates for individual brokers",
            ));
        }
        &volumes[0]
    } else {
        if input.get("storageMode").is_some_and(|mode| mode != "LOCAL") {
            return Err(Error::unsupported("MSK tiered storage"));
        }
        input
    };
    // Older databases can omit storageInfo; AWS's default is 1000 GiB per broker.
    let current = info["brokerNodeGroupInfo"]["storageInfo"]["ebsStorageInfo"]
        .get("volumeSize")
        .map_or(Ok(1000), size)?;
    let next = requested.get("volumeSizeGB").map_or(Ok(current), size)?;
    if next < current {
        return Err(bad("MSK storage volume size cannot decrease"));
    }
    let mut source = json!({"kafkaBrokerNodeId":"All","volumeSizeGB":current});
    if let Some(value) =
        info["brokerNodeGroupInfo"]["storageInfo"]["ebsStorageInfo"].get("provisionedThroughput")
    {
        source["provisionedThroughput"] = value.clone();
    }
    let mut target = source.clone();
    target["volumeSizeGB"] = json!(next);
    if let Some(value) = requested.get("provisionedThroughput") {
        throughput(value)?;
        target["provisionedThroughput"] = value.clone();
    }
    if source == target {
        return Err(bad("The requested storage settings are unchanged"));
    }
    let mut ebs = json!({"volumeSize":next});
    if let Some(value) = target.get("provisionedThroughput") {
        ebs["provisionedThroughput"] = value.clone();
    }
    info["brokerNodeGroupInfo"]["storageInfo"] = json!({"ebsStorageInfo":ebs});
    let mut source = json!({"brokerEBSVolumeInfo":[source]});
    let mut target = json!({"brokerEBSVolumeInfo":[target]});
    if action == "UpdateStorage" {
        source["storageMode"] = info.get("storageMode").cloned().unwrap_or(json!("LOCAL"));
        target["storageMode"] = source["storageMode"].clone();
    }
    let operation = format!(
        "{}/{}",
        arn.replacen(":cluster/", ":cluster-operation/", 1),
        uuid::Uuid::new_v4()
    );
    let document = json!({"operationArn":operation,"clusterArn":arn,
        "creationTime":timestamp(),"endTime":timestamp(),"operationState":"UPDATE_COMPLETE",
        "operationType":if action == "UpdateBrokerStorage" { "UPDATE_BROKER_STORAGE" } else { "UPDATE_STORAGE" },
        "sourceClusterInfo":source,"targetClusterInfo":target});
    tx.execute(
        "INSERT INTO msk_operations(account,region,arn,cluster_arn,info) VALUES(?1,?2,?3,?4,?5)",
        params![
            ctx.account,
            ctx.region,
            operation,
            arn,
            document.to_string()
        ],
    )?;
    info["currentVersion"] = json!(uuid::Uuid::new_v4().simple().to_string());
    save_cluster(&tx, arn, &info)?;
    tx.commit()?;
    Ok(json!({"clusterArn":arn,"clusterOperationArn":operation}))
}
