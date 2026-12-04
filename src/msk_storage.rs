//! Persistent MSK storage settings shared by the API and Application Auto Scaling.
pub mod scaling;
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

/// Most recent completed storage increase, including manual updates.
pub(crate) fn last_expansion(
    db: &Connection,
    ctx: &Context,
    resource: &str,
) -> Result<Option<f64>, Error> {
    let last: Option<String> = db.query_row("SELECT json_extract(info,'$.endTime') FROM msk_operations WHERE account=?1 AND region=?2 AND cluster_arn=?3 AND json_extract(info,'$.operationState')='UPDATE_COMPLETE' AND json_extract(info,'$.operationType') IN ('UPDATE_BROKER_STORAGE','UPDATE_STORAGE') AND json_extract(info,'$.targetClusterInfo.brokerEBSVolumeInfo[0].volumeSizeGB')>json_extract(info,'$.sourceClusterInfo.brokerEBSVolumeInfo[0].volumeSizeGB') ORDER BY rowid DESC LIMIT 1",
        params![ctx.account,ctx.region,resource],|row| row.get(0)).optional()?;
    last.map(|last| {
        chrono::DateTime::parse_from_rfc3339(&last)
            .map(|value| value.timestamp_millis() as f64 / 1000.0)
            .map_err(|error| Error::internal(error.to_string()))
    }).transpose()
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

/// Persist each cluster's metric destination without rebinding it on feature changes.
#[doc(hidden)]
pub fn bind_metric_owner(db: &Connection, arn: &str, discovery: bool) -> Result<bool, Error> {
    let saved: Option<Option<String>> = db
        .query_row(
            "SELECT owner FROM msk_metric_checkpoints WHERE cluster=?1",
            [arn],
            |r| r.get(0),
        )
        .optional()?;
    let owner = match saved.flatten() {
        Some(owner) => owner,
        None => {
            let local: bool = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='cloudwatch_metrics')",
                [],
                |r| r.get(0),
            )?;
            let owner = if local {
                "local"
            } else if discovery {
                "remote"
            } else {
                return Ok(false);
            };
            db.execute("INSERT INTO msk_metric_checkpoints(cluster,slot,owner) VALUES(?1,-1,?2) ON CONFLICT(cluster) DO UPDATE SET owner=excluded.owner",params![arn,owner])?;
            owner.to_owned()
        }
    };
    Ok(owner == "remote" || (cfg!(feature = "cloudwatch") && owner == "local"))
}

/// Commit one minute's broker measurements with its rate baselines and replay checkpoint.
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
    if !bind_metric_owner(&tx, arn, false)? {
        return Ok(());
    }
    let owner: String = tx.query_row(
        "SELECT owner FROM msk_metric_checkpoints WHERE cluster=?1",
        [arn],
        |r| r.get(0),
    )?;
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
        let input = json!({"Namespace":"AWS/Kafka","MetricData":batch});
        if owner == "remote" {
            tx.execute("INSERT INTO msk_metric_pending(id,cluster,account,region,slot,document) VALUES(?1,?2,?3,?4,?5,?6)",params![uuid::Uuid::new_v4().to_string(),arn,ctx.account,ctx.region,slot,input.to_string()])?;
        } else {
            #[cfg(feature = "cloudwatch")]
            crate::cloudwatch::put(&tx, ctx, &input)?;
        }
    }
    tx.execute("INSERT INTO msk_metric_checkpoints(cluster,slot,sample) VALUES(?1,?2,?3) ON CONFLICT(cluster) DO UPDATE SET slot=excluded.slot,sample=excluded.sample",params![arn,slot,json!({"brokers":sample["brokers"],"lag":sample["lag"]}).to_string()])?;
    tx.commit()?;
    Ok(())
}

/// Deliver immutable metric batches independently of native broker sampling.
#[cfg(feature = "discovery")]
pub async fn deliver_metrics(
    store: &crate::Store,
    services: Option<&crate::discovery::Discovery>,
) -> Result<usize, Error> {
    let now = chrono::Utc::now().timestamp();
    store.lock()?.execute(
        "DELETE FROM msk_metric_pending WHERE slot<=?1",
        [now - 14 * 86400],
    )?;
    let Some(services) = services else {
        return Ok(0);
    };
    let rows = {
        let db = store.lock()?;
        let mut stmt = db.prepare("SELECT id,account,region,document,attempts FROM msk_metric_pending WHERE available<=?1 ORDER BY slot,id LIMIT 128")?;
        stmt.query_map([now], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, u32>(4)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    let mut count = 0;
    for (id, account, region, raw, attempts) in rows {
        if !store.lock()?.query_row(
            "SELECT EXISTS(SELECT 1 FROM msk_metric_pending WHERE id=?1)",
            [&id],
            |r| r.get::<_, bool>(0),
        )? {
            continue;
        }
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let metrics: Value = serde_json::from_str(&raw)?;
        match services
            .json(
                &ctx,
                "cloudwatch",
                "AwsEmulatedCloudWatch.PublishMetricBatch",
                &json!({"Id":id,"Metrics":metrics}),
            )
            .await
        {
            Ok(_) => {
                store
                    .lock()?
                    .execute("DELETE FROM msk_metric_pending WHERE id=?1", [id])?;
                count += 1;
            }
            Err(error) => {
                store.lock()?.execute(
                    "UPDATE msk_metric_pending SET attempts=?2,available=?3 WHERE id=?1",
                    params![
                        id,
                        attempts.saturating_add(1),
                        chrono::Utc::now().timestamp() + (1_i64 << attempts.min(6)).min(60)
                    ],
                )?;
                return Err(error);
            }
        }
    }
    Ok(count)
}

/// Read or change MSK cluster/configuration tags in the caller's transaction.
pub fn tags(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    if !matches!(
        action,
        "ListTagsForResource" | "TagResource" | "UntagResource"
    ) {
        return Err(Error::unsupported(action));
    }
    let arn = required(input, "resourceArn")?;
    let is_cluster = arn.contains(":cluster/");
    let mut info = if is_cluster {
        cluster(db, ctx, arn)?
    } else {
        let raw: String = db
            .query_row(
                "SELECT info FROM msk_configurations WHERE account=?1 AND region=?2 AND arn=?3",
                params![ctx.account, ctx.region, arn],
                |r| r.get(0),
            )
            .optional()?
            .ok_or_else(|| bad("Configuration ARN does not exist"))?;
        serde_json::from_str(&raw)?
    };
    let mut tags = if is_cluster {
        info["tags"].as_object().cloned().unwrap_or_default()
    } else {
        let tags: String = db.query_row(
            "SELECT tags FROM msk_configurations WHERE arn=?1",
            [arn],
            |r| r.get(0),
        )?;
        serde_json::from_str(&tags)?
    };
    if action == "TagResource" {
        let added = input["tags"]
            .as_object()
            .ok_or_else(|| bad("tags is required"))?;
        for (key, value) in added {
            if key.is_empty() || key.len() > 128 || value.as_str().is_none_or(|v| v.len() > 256) {
                return Err(bad("Invalid tags"));
            }
            tags.insert(key.clone(), value.clone());
        }
    } else if action == "UntagResource" {
        for key in input["tagKeys"]
            .as_array()
            .ok_or_else(|| bad("tagKeys is required"))?
        {
            tags.remove(key.as_str().ok_or_else(|| bad("Invalid tag key"))?);
        }
    }
    if tags.len() > 50 {
        return Err(bad("A resource supports at most 50 tags"));
    }
    if action != "ListTagsForResource" {
        if is_cluster {
            info["tags"] = json!(tags);
            db.execute(
                "UPDATE msk_clusters SET info=?1 WHERE arn=?2",
                params![info.to_string(), arn],
            )?;
        } else {
            db.execute(
                "UPDATE msk_configurations SET tags=?1 WHERE arn=?2",
                params![serde_json::to_string(&tags)?, arn],
            )?;
        }
    }
    Ok(if action == "ListTagsForResource" {
        json!({"tags":tags})
    } else {
        json!({})
    })
}

#[cfg(test)]
mod metric_tests {
    use super::*;

    #[test]
    fn remote_chunks_checkpoint_and_deletion_are_atomic() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join(".work/msk-metric-units")
            .join(uuid::Uuid::new_v4().to_string());
        let store = crate::Store::open(&root.join("state.sqlite")).unwrap();
        let ctx = Context {
            account: "000000000000".into(),
            region: "us-east-1".into(),
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let arn = "arn:aws:kafka:us-east-1:000000000000:cluster/metrics/unit";
        let info = json!({"clusterName":"metrics","state":"ACTIVE","clusterType":"PROVISIONED","currentVersion":"1","numberOfBrokerNodes":2});
        {
            let db = store.lock().unwrap();
            db.execute("INSERT INTO msk_clusters(account,region,arn,name,info,brokers) VALUES(?1,?2,?3,'metrics',?4,'[]')",params![ctx.account,ctx.region,arn,info.to_string()]).unwrap();
            db.execute(
                "INSERT INTO msk_metric_checkpoints(cluster,slot,owner) VALUES(?1,-1,'remote')",
                [arn],
            )
            .unwrap();
            db.execute_batch("CREATE TRIGGER fail_second_batch BEFORE INSERT ON msk_metric_pending WHEN (SELECT COUNT(*) FROM msk_metric_pending)>0 BEGIN SELECT RAISE(ABORT,'second batch failed'); END;").unwrap();
        }
        let data: Vec<Value> = (0..1500).map(|i| json!({"MetricName":"MemoryUsed","Unit":"Bytes","Value":i,"Dimensions":[{"Name":"Broker ID","Value":i.to_string()}]})).collect();
        let input = json!({"bytes":[1024,2048],"data":data,"brokers":[{"identity":"first"}],"lag":{"group":{"offset":10}}});
        let slot = chrono::Utc::now().timestamp() / 60 * 60;
        assert!(publish_metrics(&store, &ctx, arn, "1", slot, &input).is_err());
        {
            let db = store.lock().unwrap();
            assert_eq!(
                db.query_row("SELECT COUNT(*) FROM msk_metric_pending", [], |r| r
                    .get::<_, i64>(0))
                    .unwrap(),
                0
            );
            assert_eq!(
                db.query_row("SELECT slot FROM msk_metric_checkpoints", [], |r| r
                    .get::<_, i64>(0))
                    .unwrap(),
                -1
            );
            assert_eq!(
                db.query_row("SELECT sample FROM msk_metric_checkpoints", [], |r| r
                    .get::<_, String>(0))
                    .unwrap(),
                "{}"
            );
            db.execute_batch("DROP TRIGGER fail_second_batch").unwrap();
        }
        publish_metrics(&store, &ctx, arn, "1", slot, &input).unwrap();
        publish_metrics(&store, &ctx, arn, "1", slot, &input).unwrap();
        publish_metrics(&store, &ctx, arn, "wrong-version", slot + 60, &input).unwrap();
        let mut other = ctx.clone();
        other.account = "111111111111".into();
        assert!(publish_metrics(&store, &other, arn, "1", slot + 60, &input).is_err());
        {
            let db = store.lock().unwrap();
            let mut stmt = db
                .prepare("SELECT document FROM msk_metric_pending ORDER BY length(document) DESC")
                .unwrap();
            let batches = stmt
                .query_map([], |r| r.get::<_, String>(0))
                .unwrap()
                .map(|r| serde_json::from_str::<Value>(&r.unwrap()).unwrap())
                .collect::<Vec<_>>();
            assert_eq!(batches.len(), 2);
            assert_eq!(batches[0]["MetricData"].as_array().unwrap().len(), 1000);
            assert_eq!(batches[1]["MetricData"].as_array().unwrap().len(), 503);
            assert_eq!(
                db.query_row("SELECT owner FROM msk_metric_checkpoints", [], |r| r
                    .get::<_, String>(0))
                    .unwrap(),
                "remote"
            );
            let saved: String = db
                .query_row("SELECT sample FROM msk_metric_checkpoints", [], |r| {
                    r.get(0)
                })
                .unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(&saved).unwrap(),
                json!({"brokers":input["brokers"],"lag":input["lag"]})
            );
            db.execute("DELETE FROM msk_clusters WHERE arn=?1", [arn])
                .unwrap();
            assert_eq!(
                db.query_row("SELECT COUNT(*) FROM msk_metric_pending", [], |r| r
                    .get::<_, i64>(0))
                    .unwrap(),
                0
            );
            assert_eq!(
                db.query_row("SELECT COUNT(*) FROM msk_metric_checkpoints", [], |r| r
                    .get::<_, i64>(0))
                    .unwrap(),
                0
            );
        }
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }
}
