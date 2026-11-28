//! Persistent MSK storage settings shared by the API and Application Auto Scaling.
use crate::{Context, Error};
use axum::http::StatusCode;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

fn bad(message: impl Into<String>) -> Error {
    Error::new("BadRequestException", message)
}
fn required<'a>(input: &'a Value, key: &str) -> Result<&'a str, Error> {
    input[key]
        .as_str()
        .filter(|value| !value.is_empty())
        .ok_or_else(|| bad(format!("{key} is required")))
}
fn timestamp() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}
pub(crate) fn cluster(db: &Connection, ctx: &Context, arn: &str) -> Result<Value, Error> {
    let saved: Option<String> = db
        .query_row(
            "SELECT info FROM msk_clusters WHERE account=?1 AND region=?2 AND arn=?3",
            params![ctx.account, ctx.region, arn],
            |row| row.get(0),
        )
        .optional()?;
    let saved = saved.ok_or_else(|| Error {
        code: "NotFoundException".into(),
        message: "The specified resource does not exist".into(),
        status: StatusCode::NOT_FOUND,
        details: serde_json::Map::new(),
    })?;
    Ok(serde_json::from_str(&saved)?)
}
pub(crate) fn volume(info: &Value) -> Result<u64, Error> {
    info["brokerNodeGroupInfo"]["storageInfo"]["ebsStorageInfo"]
        .get("volumeSize")
        .map_or(Ok(1000), size)
}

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

pub fn initialize(info: &mut Value) -> Result<(), Error> {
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

pub fn update(tx: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let arn = required(input, "clusterArn")?;
    let mut info = cluster(tx, ctx, arn)?;
    if info["clusterType"] == "SERVERLESS" {
        return Err(bad("This operation requires a provisioned cluster"));
    }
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
    let current = volume(&info)?;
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
    tx.execute(
        "UPDATE msk_clusters SET info=?1 WHERE arn=?2",
        params![info.to_string(), arn],
    )?;
    Ok(json!({"clusterArn":arn,"clusterOperationArn":operation}))
}

/// Commit one minute's broker measurements with its rate baselines and replay checkpoint.
#[cfg(feature = "cloudwatch")]
pub fn publish_metrics(
    store: &crate::Store,
    ctx: &Context,
    arn: &str,
    version: &str,
    slot: i64,
    sample: &Value,
) -> Result<(), Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let info = cluster(&tx, ctx, arn)?;
    let used_bytes = sample["bytes"]
        .as_array()
        .ok_or_else(|| bad("Missing broker disk samples"))?
        .iter()
        .map(|value| {
            value
                .as_u64()
                .ok_or_else(|| bad("Invalid broker disk sample"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let previous: Option<i64> = tx
        .query_row(
            "SELECT slot FROM msk_metric_checkpoints WHERE cluster=?1",
            [arn],
            |row| row.get(0),
        )
        .optional()?;
    if info["state"] != "ACTIVE"
        || info["clusterType"] == "SERVERLESS"
        || info["currentVersion"] != version
        || previous.is_some_and(|previous| previous >= slot)
        || used_bytes.is_empty()
        || info["numberOfBrokerNodes"].as_u64() != Some(used_bytes.len() as u64)
    {
        return Ok(());
    }
    let capacity = volume(&info)? as f64 * 1024.0 * 1024.0 * 1024.0;
    let maximum = used_bytes.iter().copied().max().expect("brokers") as f64 / capacity * 100.0;
    let name = required(&info, "clusterName")?;
    let mut data = sample["data"]
        .as_array()
        .ok_or_else(|| bad("Missing broker metric samples"))?
        .clone();
    data.push(json!({"MetricName":"KafkaDataLogsDiskUsed","Dimensions":[{"Name":"Cluster Name","Value":name}],"Unit":"Percent","Value":maximum}));
    for (id, bytes) in used_bytes.iter().enumerate() {
        data.push(json!({"MetricName":"KafkaDataLogsDiskUsed","Dimensions":[{"Name":"Cluster Name","Value":name},{"Name":"Broker ID","Value":id.to_string()}],"Unit":"Percent","Value":*bytes as f64/capacity*100.0}));
    }
    for datum in &mut data {
        datum["Timestamp"] = json!(slot);
        datum["StorageResolution"] = json!(60);
    }
    for batch in data.chunks(1000) {
        crate::cloudwatch::put(
            &tx,
            ctx,
            &json!({"Namespace":"AWS/Kafka","MetricData":batch}),
        )?;
    }
    tx.execute("INSERT INTO msk_metric_checkpoints(cluster,slot,sample) VALUES(?1,?2,?3) ON CONFLICT(cluster) DO UPDATE SET slot=excluded.slot,sample=excluded.sample",params![arn,slot,json!({"brokers":sample["brokers"],"lag":sample["lag"]}).to_string()])?;
    tx.commit()?;
    Ok(())
}
