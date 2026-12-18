//! Durable native Redis RDB snapshots and first-start restoration.
use super::{runtime::*, *};
use sha2::{Digest, Sha256};
use std::{collections::HashMap, fs, io::Read, path::Path};
use tokio::process::Child;

fn state(doc: &Value, message: &str) -> Error {
    Error::new(
        if doc.get("ServerlessCacheSnapshotName").is_some() {
            "InvalidServerlessCacheSnapshotStateFault"
        } else {
            "InvalidSnapshotState"
        },
        message,
    )
}
fn ready(doc: &Value) -> Result<(), Error> {
    if doc["SnapshotStatus"] != "available" {
        return Err(state(doc, "Snapshot must be available"));
    }
    Ok(())
}

fn name(input: &Value, key: &str) -> Result<String, Error> {
    let value = required(input, key)?.to_ascii_lowercase();
    if value.len() > 255
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    {
        return Err(invalid(format!(
            "{key} must contain 1 to 255 alphanumeric characters or hyphens"
        )));
    }
    Ok(value)
}
fn validate_fields(input: &Value, allowed: &[&str]) -> Result<(), Error> {
    for key in input
        .as_object()
        .ok_or_else(|| invalid("Expected Query fields"))?
        .keys()
    {
        if !matches!(key.as_str(), "Action" | "Version")
            && !allowed.contains(&key.as_str())
            && !key.starts_with("Tags.Tag.")
        {
            return Err(Error::unsupported(&format!("ElastiCache snapshot {key}")));
        }
    }
    Ok(())
}
pub(super) fn create(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    automatic: bool,
) -> Result<Value, Error> {
    validate_fields(
        input,
        &["SnapshotName", "CacheClusterId", "ReplicationGroupId"],
    )?;
    let name = name(input, "SnapshotName")?;
    absent(db, ctx, "snapshot", &name)?;
    let (cluster, group) = match (
        text(input, "CacheClusterId"),
        text(input, "ReplicationGroupId"),
    ) {
        (Some(id), None) => (load(db, ctx, "cluster", &id.to_lowercase())?, None),
        (None, Some(id)) => {
            let group = load(db, ctx, "replicationgroup", &id.to_lowercase())?;
            if group["Status"] != "available" {
                return Err(Error::new(
                    "InvalidReplicationGroupState",
                    "Group must be available",
                ));
            }
            (
                load(
                    db,
                    ctx,
                    "cluster",
                    if automatic {
                        required(&group, "SnapshottingClusterId")?
                    } else {
                        required(&group["Local"], "Primary")?
                    },
                )?,
                Some(group),
            )
        }
        _ => {
            return Err(Error::new(
                "InvalidParameterCombination",
                "Specify exactly one of CacheClusterId and ReplicationGroupId",
            ));
        }
    };
    if cluster["CacheClusterStatus"] != "available" {
        return Err(Error::new(
            "InvalidCacheClusterState",
            "Cluster must be available",
        ));
    }
    if cluster["Local"].get("Shard").is_some() && group.is_none() {
        return Err(invalid("Supply ReplicationGroupId to snapshot every shard"));
    }
    if cluster["CacheNodeType"] == "cache.t1.micro" {
        return Err(Error::new(
            "SnapshotFeatureNotSupportedFault",
            "Snapshots do not support cache.t1.micro",
        ));
    }
    let mut doc = json!({"SnapshotName":name,"SnapshotStatus":"creating","SnapshotSource":if automatic {"automated"}else{"manual"},"ARN":arn(ctx,"snapshot",&name),"Tags":tags(input)?,"Local":{"Id":uuid::Uuid::new_v4().to_string(),"SourceId":cluster["Local"]["Id"],"SourceCluster":cluster["CacheClusterId"]}});
    for key in [
        "ReplicationGroupId",
        "Engine",
        "EngineVersion",
        "AtRestEncryptionEnabled",
        "CacheNodeType",
        "CacheClusterCreateTime",
        "PreferredAvailabilityZone",
        "PreferredMaintenanceWindow",
        "AutoMinorVersionUpgrade",
        "SnapshotRetentionLimit",
        "SnapshotWindow",
        "CacheSubnetGroupName",
        "VpcId",
    ] {
        if let Some(value) = cluster.get(key) {
            doc[key] = value.clone();
        }
    }
    doc["CacheParameterGroupName"] =
        cluster["CacheParameterGroup"]["CacheParameterGroupName"].clone();
    doc["Port"] = cluster["CacheNodes"][0]["Endpoint"]["Port"].clone();
    doc["NumCacheNodes"] = json!(1);
    let mut node = json!({"CacheClusterId":cluster["CacheClusterId"],"CacheNodeId":"0001","CacheNodeCreateTime":cluster["CacheNodes"][0]["CacheNodeCreateTime"]});
    if let Some(group) = &group {
        doc["ReplicationGroupId"] = group["ReplicationGroupId"].clone();
        doc["ReplicationGroupDescription"] = group["Description"].clone();
        doc["NumNodeGroups"] = json!(1);
        doc["AutomaticFailover"] = group["AutomaticFailover"].clone();
        node["NodeGroupId"] = json!("0001");
        let primary_zone = group["NodeGroups"][0]["NodeGroupMembers"]
            .as_array().expect("members").iter()
            .find(|member| member["CacheClusterId"] == group["Local"]["Primary"])
            .ok_or_else(|| Error::internal("Snapshot group has no primary member"))?["PreferredAvailabilityZone"].clone();
        node["NodeGroupConfiguration"] = json!({"NodeGroupId":"0001","PrimaryAvailabilityZone":primary_zone,"ReplicaCount":group["MemberClusters"].as_array().expect("members").len()-1});
    } else {
        doc["CacheClusterId"] = cluster["CacheClusterId"].clone();
    }
    doc["NodeSnapshots"] = json!([node]);
    if let Some(group) = group.filter(|group| group["ClusterEnabled"] == true) {
        let mut nodes = vec![];
        let mut sources = json!({});
        for shard in group["NodeGroups"].as_array().expect("shards") {
            let id = required(shard, "NodeGroupId")?;
            let primary = required(&group["Local"]["Shards"][id], "Primary")?;
            let source = load(db, ctx, "cluster", primary)?;
            if source["CacheClusterStatus"] != "available" {
                return Err(Error::new("InvalidCacheClusterState", "Every snapshot shard must be available"));
            }
            let members = shard["NodeGroupMembers"].as_array().expect("members");
            let zone = members.iter().find(|member| member["CacheClusterId"] == primary)
                .ok_or_else(|| Error::internal("Snapshot shard has no primary"))?["PreferredAvailabilityZone"].clone();
            nodes.push(json!({"CacheClusterId":primary,"CacheNodeId":"0001","NodeGroupId":id,
                "CacheNodeCreateTime":source["CacheNodes"][0]["CacheNodeCreateTime"],
                "NodeGroupConfiguration":{"NodeGroupId":id,"Slots":shard["Slots"],"PrimaryAvailabilityZone":zone,"ReplicaCount":members.len()-1}}));
            sources[id] = json!({"SourceCluster":primary,"SourceId":source["Local"]["Id"]});
        }
        doc["NumNodeGroups"] = json!(nodes.len());
        doc["NodeSnapshots"] = json!(nodes);
        doc["Local"]["Sources"] = sources;
    }
    save(db, ctx, "snapshot", &name, &doc)?;
    Ok(doc)
}

fn source(doc: &Value, index: usize) -> &Value {
    if let Some(sources) = doc["Local"].get("Sources") {
        &sources[doc["NodeSnapshots"][index]["NodeGroupId"].as_str().expect("shard id")]
    } else {
        &doc["Local"]
    }
}
fn archive_name(doc: &Value, index: usize) -> String {
    if doc["Local"].get("Sources").is_some() {
        format!("snapshot-{}.rdb", doc["NodeSnapshots"][index]["NodeGroupId"].as_str().expect("shard id"))
    } else {
        "snapshot.rdb".into()
    }
}

pub(super) fn describe(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    validate_fields(
        input,
        &[
            "SnapshotName",
            "CacheClusterId",
            "ReplicationGroupId",
            "SnapshotSource",
            "ShowNodeGroupConfig",
            "MaxRecords",
            "Marker",
        ],
    )?;
    if input.get("CacheClusterId").is_some() && input.get("ReplicationGroupId").is_some() {
        return Err(Error::new(
            "InvalidParameterCombination",
            "Cannot specify both ReplicationGroupId and CacheClusterId",
        ));
    }
    let config = boolean(input, "ShowNodeGroupConfig", false)?;
    if text(input, "SnapshotSource").is_some_and(|v| !matches!(v, "manual" | "automated")) {
        return Err(invalid("SnapshotSource must be manual or automated"));
    }
    let limit = text(input, "MaxRecords")
        .unwrap_or("50")
        .parse::<u64>()
        .ok()
        .filter(|v| (20..=50).contains(v))
        .ok_or_else(|| invalid("MaxRecords must be 20 to 50"))?;
    let docs = if let Some(name) = text(input, "SnapshotName") {
        vec![load(db, ctx, "snapshot", &name.to_lowercase())?]
    } else {
        list(db, ctx, "snapshot")?
    };
    let docs = docs
        .into_iter()
        .filter(|d| {
            d.get("ServerlessCacheSnapshotName").is_none() && ["CacheClusterId", "ReplicationGroupId", "SnapshotSource"]
                .iter()
                .all(|key| text(input, key).is_none_or(|v| d[*key] == v.to_lowercase()))
        })
        .map(|mut d| {
            if !config {
                for node in d["NodeSnapshots"].as_array_mut().expect("nodes") {
                    node.as_object_mut()
                        .expect("node")
                        .remove("NodeGroupConfiguration");
                }
            }
            public(d)
        })
        .collect();
    let mut input = input.clone();
    input["MaxRecords"] = json!(limit.to_string());
    page(ctx, "DescribeSnapshots", &input, "Snapshots", docs)
}
// A source cannot disappear while an accepted capture or copy still needs it.
pub(super) fn guard_source(db: &Connection, ctx: &Context, doc: &Value) -> Result<(), Error> {
    if list(db, ctx, "snapshot")?
        .iter()
        .any(|s| s["SnapshotStatus"] == "creating" && s["Local"].get("CopySourceId").is_none()
            && (0..s["NodeSnapshots"].as_array().expect("nodes").len())
                .any(|index| source(s,index)["SourceId"] == doc["Local"]["Id"]))
    {
        return Err(Error::new(
            "InvalidCacheClusterState",
            "A snapshot is still capturing this node",
        ));
    }
    Ok(())
}
// Reserve the final archive and the deletion's dependency in the same SQLite
// transaction. A retry may keep this intent, but must never replace or omit it.
pub(super) fn prepare_final(
    db: &Connection,
    ctx: &Context,
    doc: &mut Value,
    input: &Value,
) -> Result<(), Error> {
    let requested = input
        .get("FinalSnapshotIdentifier")
        .map(|_| name(input, "FinalSnapshotIdentifier"))
        .transpose()?;
    if let Some(existing) = doc["Local"].get("FinalSnapshot") {
        if requested.as_ref().is_some_and(|v| existing["Name"] != *v) {
            return Err(invalid(
                "The final snapshot of a pending deletion cannot be changed",
            ));
        }
        return Ok(());
    }
    let Some(name) = requested else {
        return Ok(());
    };
    let key = if doc.get("CacheClusterId").is_some() {
        "CacheClusterId"
    } else {
        "ReplicationGroupId"
    };
    let snapshot = create(db, ctx, &json!({"SnapshotName":name,key:doc[key]}), false)?;
    doc["Local"]["FinalSnapshot"] = json!({"Name":name,"Id":snapshot["Local"]["Id"]});
    Ok(())
}
// This barrier also runs on restart, before recovering any deletion's file
// removal. An already-published snapshot is immutable even if the cache later
// accepted writes or some of its nodes have already been removed.
pub(super) async fn finish_final(
    store: &Store,
    caches: &Caches,
    live: &mut HashMap<String, Child>,
    doc: &Value,
) -> Result<(), Error> {
    let Some(final_snapshot) = doc["Local"].get("FinalSnapshot") else {
        return Ok(());
    };
    let ctx = context(doc)?;
    let mut snapshot = load(
        &*store.lock()?,
        &ctx,
        "snapshot",
        required(final_snapshot, "Name")?,
    )
    .map_err(runtime_error)?;
    if snapshot["Local"]["Id"] != final_snapshot["Id"] {
        return Err(runtime_error(
            "The final snapshot was replaced; refusing to delete cache data",
        ));
    }
    if snapshot["SnapshotStatus"] == "creating" {
        for index in 0..snapshot["NodeSnapshots"].as_array().expect("nodes").len() {
            if caches.directory(&snapshot)?.join(archive_name(&snapshot,index)).exists() {
                continue;
            }
            let selected = source(&snapshot,index);
            let node = load(&*store.lock()?, &ctx, "cluster", required(selected,"SourceCluster")?).map_err(runtime_error)?;
            if node["Local"]["Id"] != selected["SourceId"] {
                return Err(runtime_error("The final snapshot source was replaced"));
            }
            caches.start(store, live, &node).await?;
        }
        reconcile_one(store, caches, &mut snapshot).await?;
    }
    ready(&snapshot).map_err(runtime_error)?;
    for index in 0..snapshot["NodeSnapshots"].as_array().expect("nodes").len() {
        let archive = caches.directory(&snapshot)?.join(archive_name(&snapshot,index));
        if source(&snapshot,index)["ArchiveSHA256"] != archive_digest(&archive)? {
            return Err(runtime_error("Final snapshot archive changed; refusing to delete cache data"));
        }
    }
    Ok(())
}
pub(super) fn guard_delete(db: &Connection, ctx: &Context, doc: &Value) -> Result<(), Error> {
    if list(db, ctx, "snapshot")?.iter().any(|s| {
        s["SnapshotStatus"] == "creating" && s["Local"]["CopySourceId"] == doc["Local"]["Id"]
    }) || list(db, ctx, "cluster")?.iter().any(|c| {
        c["Local"]["Initialized"] != true && c["Local"]["RestoreSnapshotId"] == doc["Local"]["Id"]
    }) {
        return Err(state(doc, "A pending copy or restore still uses this snapshot"));
    }
    for kind in ["cluster", "replicationgroup"] {
        if list(db, ctx, kind)?
            .iter()
            .any(|resource| resource["Local"]["FinalSnapshot"]["Id"] == doc["Local"]["Id"])
        {
            return Err(state(
                doc, "A pending cache deletion still needs this final snapshot",
            ));
        }
    }
    Ok(())
}
pub(super) fn serverless_snapshot(
    db: &Connection,
    ctx: &Context,
    name: &str,
) -> Result<Value, Error> {
    let name = name.to_lowercase();
    list(db, ctx, "snapshot")?
        .into_iter()
        .find(|doc| doc["ServerlessCacheSnapshotName"] == name)
        .ok_or_else(|| {
            Error::new(
                "ServerlessCacheSnapshotNotFoundFault",
                "Serverless cache snapshot does not exist",
            )
        })
}
fn serverless_absent(db: &Connection, ctx: &Context, name: &str) -> Result<(), Error> {
    match serverless_snapshot(db, ctx, name) {
        Ok(_) => Err(Error::new(
            "ServerlessCacheSnapshotAlreadyExistsFault",
            "Serverless cache snapshot already exists",
        )),
        Err(error) if error.code == "ServerlessCacheSnapshotNotFoundFault" => Ok(()),
        Err(error) => Err(error),
    }
}
fn serverless_public(doc: Value) -> Value {
    let mut result = json!({"ServerlessCacheSnapshotName":doc["ServerlessCacheSnapshotName"],"ARN":doc["ARN"],
        "Status":doc["SnapshotStatus"],"SnapshotType":doc["SnapshotSource"],
        "ServerlessCacheConfiguration":doc["ServerlessCacheConfiguration"]});
    if let Some(created) = doc["NodeSnapshots"][0].get("SnapshotCreateTime") {
        result["CreateTime"] = created.clone();
    }
    result
}
pub(super) fn create_serverless(
    db: &Connection,
    ctx: &Context,
    cache: &Value,
    name: &str,
    input: &Value,
    automatic: bool,
) -> Result<Value, Error> {
    let name = super::name(
        &json!({"ServerlessCacheSnapshotName":name}),
        "ServerlessCacheSnapshotName",
    )?;
    serverless_absent(db, ctx, &name)?;
    let id = format!("sl-snapshot-{}", uuid::Uuid::new_v4().simple());
    let mut doc = create(
        db,
        ctx,
        &json!({"SnapshotName":id,"ReplicationGroupId":cache["Local"]["Group"]}),
        automatic,
    )?;
    doc["ServerlessCacheSnapshotName"] = json!(name);
    doc["ARN"] = json!(arn(ctx, "serverlesscachesnapshot", &name));
    doc["ServerlessCacheConfiguration"] = json!({"ServerlessCacheName":cache["ServerlessCacheName"],
        "Engine":doc["Engine"],"MajorEngineVersion":required(&doc,"EngineVersion")?.split('.').next()});
    doc["Tags"] = json!(tags(input)?);
    save(db, ctx, "snapshot", &id, &doc)?;
    Ok(doc)
}
fn describe_serverless(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    validate_fields(
        input,
        &[
            "ServerlessCacheName",
            "ServerlessCacheSnapshotName",
            "SnapshotType",
            "NextToken",
            "MaxResults",
        ],
    )?;
    if text(input, "SnapshotType").is_some_and(|value| !matches!(value, "manual" | "automated")) {
        return Err(invalid("SnapshotType must be manual or automated"));
    }
    let docs = if let Some(name) = text(input, "ServerlessCacheSnapshotName") {
        vec![serverless_snapshot(db, ctx, name)?]
    } else {
        list(db, ctx, "snapshot")?
    };
    let mut docs: Vec<_> = docs
        .into_iter()
        .filter(|doc| {
            doc.get("ServerlessCacheSnapshotName").is_some()
                && text(input, "ServerlessCacheName").is_none_or(|name| {
                    doc["ServerlessCacheConfiguration"]["ServerlessCacheName"]
                        == name.to_lowercase()
                })
                && text(input, "SnapshotType").is_none_or(|kind| doc["SnapshotSource"] == kind)
        })
        .map(serverless_public)
        .collect();
    docs.sort_by(|a, b| {
        a["ServerlessCacheSnapshotName"]
            .as_str()
            .cmp(&b["ServerlessCacheSnapshotName"].as_str())
    });
    let mut query = input.clone();
    for (from, to) in [("NextToken", "Marker"), ("MaxResults", "MaxRecords")] {
        if let Some(value) = query.as_object_mut().expect("query").remove(from) {
            query[to] = value;
        }
    }
    let mut result = page(
        ctx,
        "DescribeServerlessCacheSnapshots",
        &query,
        "ServerlessCacheSnapshots",
        docs,
    )?;
    if let Some(token) = result.as_object_mut().expect("page").remove("Marker") {
        result["NextToken"] = token;
    }
    Ok(result)
}

// Native RDB files do not reliably identify their source topology.
#[cfg(feature = "s3")]
const CLUSTER_MODE: &str = "x-amz-meta-elasticache-cluster-mode";

pub(super) async fn export(
    store: &Store,
    caches: &Caches,
    ctx: &Context,
    action: &str,
    input: &Value,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    let serverless = action == "ExportServerlessCacheSnapshot";
    if serverless {
        validate_fields(input, &["ServerlessCacheSnapshotName", "S3BucketName"])?;
    } else {
        if !tags(input)?.is_empty() {
            return Err(Error::unsupported("ElastiCache S3 snapshot export tags"));
        }
        validate_fields(
            input,
            &["SourceSnapshotName", "TargetSnapshotName", "TargetBucket"],
        )?;
    }
    #[cfg(not(feature = "s3"))]
    {
        let _ = (store, caches, ctx);
        #[cfg(feature = "discovery")]
        let _ = services;
        return Err(Error::unsupported(
            "Snapshot export requires native S3 support",
        ));
    }
    #[cfg(feature = "s3")]
    {
        let (source_key, bucket_key) = if serverless {
            ("ServerlessCacheSnapshotName", "S3BucketName")
        } else {
            ("SourceSnapshotName", "TargetBucket")
        };
        let id = required(input, source_key)
            .map_err(|e| invalid(e.message))?
            .to_lowercase();
        let bucket = required(input, bucket_key).map_err(|e| invalid(e.message))?;
        let lookup = |db: &Connection| {
            let doc = if serverless {
                serverless_snapshot(db, ctx, &id)?
            } else {
                let doc = load(db, ctx, "snapshot", &id)?;
                if doc.get("ServerlessCacheSnapshotName").is_some() {
                    return Err(Error::new("SnapshotNotFoundFault", "Snapshot not found"));
                }
                doc
            };
            ready(&doc)?;
            Ok(doc)
        };
        let snapshot = {
            let db = store.lock()?;
            let snapshot = lookup(&db)?;
            if !matches!(snapshot["Engine"].as_str(), Some("redis" | "valkey")) {
                return Err(invalid(
                    "Only Valkey and Redis OSS snapshots can be exported",
                ));
            }
            crate::s3::destination_bucket(&db, ctx, bucket).map_err(|e| invalid(e.message))?;
            snapshot
        };
        let target = if serverless {
            required(&snapshot, "ServerlessCacheSnapshotName")?.to_owned()
        } else {
            name(input, "TargetSnapshotName")?
        };
        let count = snapshot["NodeSnapshots"].as_array().map_or(0, Vec::len);
        if count == 0 || (serverless && count != 1) {
            return Err(state(&snapshot, "Unexpected snapshot shard count"));
        }
        let mut objects = Vec::with_capacity(count);
        for index in 0..count {
            let key = format!("{target}-{:04}.rdb", index + 1);
            let path = caches
                .directory(&snapshot)?
                .join(archive_name(&snapshot, index));
            let expected = required(source(&snapshot, index), "ArchiveSHA256")?.to_owned();
            let data = tokio::task::spawn_blocking(move || -> Result<Vec<u8>, Error> {
                let data = fs::read(path).map_err(runtime_error)?;
                if format!("{:x}", Sha256::digest(&data)) != expected {
                    return Err(runtime_error(
                        "Snapshot archive changed; refusing to export inconsistent data",
                    ));
                }
                Ok(data)
            })
            .await
            .map_err(runtime_error)??;
            #[cfg(feature = "discovery")]
            let prepared = if let Some(services) = services {
                Some(
                    crate::s3::prepare_delivery_object(
                        store, services, ctx, bucket, &key, None, None,
                    )
                    .await
                    .map_err(|e| invalid(e.message))?,
                )
            } else {
                None
            };
            #[cfg(not(feature = "discovery"))]
            let prepared = None;
            objects.push((key, data, prepared));
        }
        let mut headers = crate::s3::delivery_headers(None, None)?;
        if !serverless {
            headers.insert("if-none-match", "*".parse().unwrap());
            if snapshot["Local"].get("Sources").is_some() {
                headers.insert(CLUSTER_MODE, "enabled".parse().unwrap());
            }
        }
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let current = lookup(&tx)?;
        if current["Local"]["Id"] != snapshot["Local"]["Id"] {
            return Err(state(&current, "Snapshot was replaced during export"));
        }
        // Commit all shard objects and their notifications together.
        for (key, data, prepared) in objects {
            crate::s3::put_delivery_object_with_headers(
                &tx,
                ctx,
                bucket,
                &key,
                &data,
                &headers,
                prepared.as_ref(),
            )
            .map_err(|e| {
                if e.code == "PreconditionFailed" {
                    Error::new("SnapshotAlreadyExistsFault", "Export already exists")
                } else {
                    invalid(e.message)
                }
            })?;
        }
        tx.commit()?;
        if serverless {
            Ok(json!({"ServerlessCacheSnapshot":serverless_public(current)}))
        } else {
            Ok(json!({"Snapshot":public(current)}))
        }
    }
}

pub(super) async fn dispatch(
    store: &Store,
    caches: &Caches,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "DescribeSnapshots" {
        return describe(&*store.lock()?, ctx, input);
    }
    if action == "DescribeServerlessCacheSnapshots" {
        return describe_serverless(&*store.lock()?, ctx, input);
    }
    let serverless = action.contains("ServerlessCacheSnapshot");
    let mut doc = {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let doc = match action {
            "CreateSnapshot" => create(&tx, ctx, input, false)?,
            "CreateServerlessCacheSnapshot" => {
                validate_fields(
                    input,
                    &["ServerlessCacheName", "ServerlessCacheSnapshotName"],
                )?;
                let cache = load(
                    &tx,
                    ctx,
                    "serverlesscache",
                    &required(input, "ServerlessCacheName")?.to_lowercase(),
                )?;
                create_serverless(
                    &tx,
                    ctx,
                    &cache,
                    required(input, "ServerlessCacheSnapshotName")?,
                    input,
                    false,
                )?
            }
            "CopySnapshot" | "CopyServerlessCacheSnapshot" => {
                let (source_key, target_key) = if serverless {
                    (
                        "SourceServerlessCacheSnapshotName",
                        "TargetServerlessCacheSnapshotName",
                    )
                } else {
                    ("SourceSnapshotName", "TargetSnapshotName")
                };
                validate_fields(input, &[source_key, target_key])?;
                let public_name = if serverless {
                    super::name(input, target_key)?
                } else {
                    name(input, target_key)?
                };
                let name = if serverless {
                    serverless_absent(&tx, ctx, &public_name)?;
                    format!("sl-snapshot-{}", uuid::Uuid::new_v4().simple())
                } else {
                    public_name.clone()
                };
                absent(&tx, ctx, "snapshot", &name)?;
                let source = if serverless {
                    serverless_snapshot(&tx, ctx, required(input, source_key)?)?
                } else {
                    load(
                        &tx,
                        ctx,
                        "snapshot",
                        &required(input, source_key)?.to_lowercase(),
                    )?
                };
                ready(&source)?;
                let mut doc = source.clone();
                doc["SnapshotName"] = json!(name);
                doc["ARN"] = json!(arn(ctx, "snapshot", &name));
                if serverless {
                    doc["ServerlessCacheSnapshotName"] = json!(public_name);
                    doc["ARN"] = json!(arn(ctx, "serverlesscachesnapshot", &public_name));
                }
                doc["SnapshotSource"] = json!("manual");
                doc["SnapshotStatus"] = json!("creating");
                doc["Tags"] = json!(tags(input)?);
                doc["Local"] = json!({"Id":uuid::Uuid::new_v4().to_string(),"CopySourceId":source["Local"]["Id"]});
                if let Some(sources) = source["Local"].get("Sources") {
                    doc["Local"]["Sources"] = sources.clone();
                }
                save(&tx, ctx, "snapshot", &name, &doc)?;
                doc
            }
            "DeleteSnapshot" | "DeleteServerlessCacheSnapshot" => {
                let key = if serverless {
                    "ServerlessCacheSnapshotName"
                } else {
                    "SnapshotName"
                };
                validate_fields(input, &[key])?;
                let mut doc = if serverless {
                    serverless_snapshot(&tx, ctx, required(input, key)?)?
                } else {
                    load(&tx, ctx, "snapshot", &required(input, key)?.to_lowercase())?
                };
                let name = required(&doc, "SnapshotName")?.to_owned();
                ready(&doc)?;
                guard_delete(&tx, ctx, &doc)?;
                doc["SnapshotStatus"] = json!("deleting");
                save(&tx, ctx, "snapshot", &name, &doc)?;
                doc
            }
            _ => return Err(Error::unsupported(action)),
        };
        tx.commit()?;
        doc
    };
    if let Err(error) = reconcile_one(store, caches, &mut doc).await {
        if error.code != "CacheRuntimeError" {
            return Err(error);
        }
        tracing::warn!(%error, "Snapshot operation remains pending");
    }
    Ok(if serverless {
        json!({"ServerlessCacheSnapshot":serverless_public(doc)})
    } else {
        json!({"Snapshot":public(doc)})
    })
}

fn archive_digest(path: &Path) -> Result<String, Error> {
    let mut file = fs::File::open(path).map_err(runtime_error)?;
    let mut hash = Sha256::new();
    let mut buffer = [0; 65536];
    loop {
        let count = file.read(&mut buffer).map_err(runtime_error)?;
        if count == 0 {
            break;
        }
        hash.update(&buffer[..count]);
    }
    Ok(format!("{:x}", hash.finalize()))
}
fn copy_file(source: &Path, target: &Path) -> Result<(), Error> {
    let parent = target
        .parent()
        .ok_or_else(|| runtime_error("Missing snapshot directory"))?;
    private_directory(parent).map_err(runtime_error)?;
    let pending = target.with_extension("pending");
    fs::copy(source, &pending).map_err(runtime_error)?;
    fs::File::open(&pending)
        .and_then(|f| f.sync_all())
        .map_err(runtime_error)?;
    fs::rename(pending, target).map_err(runtime_error)?;
    fs::File::open(parent)
        .and_then(|f| f.sync_all())
        .map_err(runtime_error)?;
    if let Some(ancestor) = parent.parent() {
        fs::File::open(ancestor)
            .and_then(|f| f.sync_all())
            .map_err(runtime_error)?;
    }
    Ok(())
}
async fn reconcile_one(store: &Store, caches: &Caches, doc: &mut Value) -> Result<(), Error> {
    let ctx = context(doc)?;
    let directory = caches.directory(doc)?;
    if doc["SnapshotStatus"] == "deleting" {
        if directory.exists() {
            fs::remove_dir_all(directory).map_err(runtime_error)?;
        }
        remove(
            &*store.lock()?,
            &ctx,
            "snapshot",
            required(doc, "SnapshotName")?,
        )?;
    } else if doc["SnapshotStatus"] == "creating" {
        for index in 0..doc["NodeSnapshots"].as_array().expect("nodes").len() {
            let file = archive_name(doc,index);
            let archive = directory.join(&file);
            if !archive.exists() {
                if let Some(id) = text(&doc["Local"], "CopySourceId") {
                    let source = caches.directory(&json!({"Local":{"Id":id},"AtRestEncryptionEnabled":doc["AtRestEncryptionEnabled"]}))?;
                    copy_file(&source.join(&file), &archive)?;
                } else {
                    let selected = source(doc,index);
                    let node = load(&*store.lock()?, &ctx, "cluster", required(selected,"SourceCluster")?)?;
                    if node["Local"]["Id"] != selected["SourceId"] {
                        return Err(runtime_error("Snapshot source node was replaced"));
                    }
                    // Each shard publishes one immutable native RDB checkpoint.
                    // A retry never recaptures a shard that already completed.
                    command(caches, &node, &["SAVE".into()]).await?;
                    copy_file(&caches.directory(&node)?.join("dump.rdb"), &archive)?;
                }
            }
            if doc["Local"].get("CopySourceId").is_none() {
                let captured = fs::metadata(&archive).and_then(|v| v.modified()).map_err(runtime_error)?;
                doc["NodeSnapshots"][index]["SnapshotCreateTime"] = json!(chrono::DateTime::<chrono::Utc>::from(captured).to_rfc3339());
            }
            let digest = json!(archive_digest(&archive)?);
            if doc["Local"].get("Sources").is_some() {
                let shard = required(&doc["NodeSnapshots"][index],"NodeGroupId")?.to_owned();
                doc["Local"]["Sources"][shard]["ArchiveSHA256"] = digest;
            } else {
                doc["Local"]["ArchiveSHA256"] = digest;
            }
        }
        doc["SnapshotStatus"] = json!("available");
        save(
            &*store.lock()?,
            &ctx,
            "snapshot",
            required(doc, "SnapshotName")?,
            doc,
        )?;
    }
    Ok(())
}
pub(super) async fn reconcile(store: &Store, caches: &Caches) -> Result<(), Error> {
    super::automatic::schedule(store, chrono::Utc::now())?;
    let docs = {
        let db = store.lock()?;
        let mut stmt =
            db.prepare("SELECT document FROM elasticache_resources WHERE kind='snapshot'")?;
        stmt.query_map([], |r| r.get::<_, String>(0))?
            .map(|r| Ok(serde_json::from_str::<Value>(&r?)?))
            .collect::<Result<Vec<_>, Error>>()?
    };
    for mut doc in docs {
        if let Err(error) = reconcile_one(store, caches, &mut doc).await {
            if error.code != "CacheRuntimeError" {
                return Err(error);
            }
            tracing::warn!(%error, "Snapshot operation remains pending");
        }
    }
    Ok(())
}
pub(super) fn restore(
    db: &Connection,
    ctx: &Context,
    doc: &mut Value,
    name: &str,
) -> Result<(), Error> {
    let snapshot = load(db, ctx, "snapshot", &name.to_lowercase())?;
    ready(&snapshot)?;
    super::engine::compatible(&snapshot, doc)?;
    if snapshot["Local"].get("Sources").is_some() {
        let shard = text(&doc["Local"],"Shard").ok_or_else(|| invalid("A sharded snapshot requires cluster mode"))?;
        let index = snapshot["NodeSnapshots"].as_array().expect("nodes").iter()
            .position(|node| node["NodeGroupId"] == shard).ok_or_else(|| invalid("Snapshot has no matching node group"))?;
        doc["Local"]["RestoreSnapshotFile"] = json!(archive_name(&snapshot,index));
    }
    if snapshot["AtRestEncryptionEnabled"] == true {
        doc["AtRestEncryptionEnabled"] = json!(true);
    }
    doc["Local"]["RestoreSnapshotId"] = snapshot["Local"]["Id"].clone();
    doc["Local"]["RestoreSnapshotEncrypted"] = snapshot["AtRestEncryptionEnabled"].clone();
    Ok(())
}
pub(super) fn seed(caches: &Caches, doc: &Value) -> Result<(), Error> {
    if doc["Local"]["Initialized"] == true {
        return Ok(());
    }
    let Some(id) = text(&doc["Local"], "RestoreSnapshotId") else {
        return Ok(());
    };
    let directory = caches.directory(doc)?.join("appendonlydir");
    let manifest = directory.join("appendonly.aof.manifest");
    // A published manifest is a completed seed, or a previous native startup.
    // Never overwrite it on a retry with an older snapshot.
    if manifest.exists() {
        return Ok(());
    }
    let source = caches.directory(&json!({"Local":{"Id":id},"AtRestEncryptionEnabled":doc["Local"]["RestoreSnapshotEncrypted"]}))?;
    copy_file(
        &source.join(text(&doc["Local"],"RestoreSnapshotFile").unwrap_or("snapshot.rdb")),
        &directory.join("appendonly.aof.1.base.rdb"),
    )?;
    publish_manifest(&directory)
}

pub(super) fn seed_s3(
    db: &Connection,
    caches: &Caches,
    ctx: &Context,
    input: &Value,
    primary: &Value,
) -> Result<(), Error> {
    let arns = members(input, "SnapshotArns")?;
    if arns.is_empty() {
        return Ok(());
    }
    #[cfg(not(feature = "s3"))]
    {
        let _ = (db, caches, ctx, primary);
        Err(Error::unsupported(
            "SnapshotArns requires native S3 support",
        ))
    }
    #[cfg(feature = "s3")]
    {
        if arns.len() != 1 {
            return Err(invalid("SnapshotArns must contain one S3 object ARN"));
        }
        let arn = required(
            arns.get(&1)
                .ok_or_else(|| invalid("Missing first snapshot ARN"))?,
            "Value",
        )?;
        let bytes = read_s3(db, ctx, arn, primary["Local"].get("Shard").is_some())?;
        // Publish before committing the cache so recovery never re-reads a mutable S3 key.
        let directory = caches.directory(primary)?.join("appendonlydir");
        private_directory(&directory).map_err(runtime_error)?;
        let base = directory.join("appendonly.aof.1.base.rdb");
        fs::write(&base, bytes).map_err(runtime_error)?;
        fs::File::open(base)
            .and_then(|f| f.sync_all())
            .map_err(runtime_error)?;
        publish_manifest(&directory)
    }
}

fn publish_manifest(directory: &Path) -> Result<(), Error> {
    let manifest = directory.join("appendonly.aof.manifest");
    let pending = manifest.with_extension("pending");
    fs::write(&pending, b"file appendonly.aof.1.base.rdb seq 1 type b\n").map_err(runtime_error)?;
    fs::File::open(&pending)
        .and_then(|f| f.sync_all())
        .map_err(runtime_error)?;
    fs::rename(pending, manifest).map_err(runtime_error)?;
    fs::File::open(directory)
        .and_then(|f| f.sync_all())
        .map_err(runtime_error)?;
    Ok(())
}

#[cfg(feature = "s3")]
pub(super) fn read_s3(
    db: &Connection,
    ctx: &Context,
    arn: &str,
    clustered: bool,
) -> Result<Vec<u8>, Error> {
    let (bucket, key) = arn
        .strip_prefix(&format!("arn:{}:s3:::", ctx.partition()))
        .and_then(|path| path.split_once('/'))
        .filter(|(bucket, key)| !bucket.is_empty() && !key.is_empty() && !key.contains(','))
        .ok_or_else(|| invalid("Expected an S3 snapshot object ARN without commas"))?;
    let bytes = crate::s3::source_object(db, ctx, bucket, key, None, usize::MAX)
        .map_err(|e| invalid(e.message))?;
    if !clustered && crate::s3::source_headers(db, bucket, key)?
        .get(CLUSTER_MODE).is_some_and(|mode| mode == "enabled")
    {
        return Err(invalid("Cluster-mode backups require a cluster-mode destination"));
    }
    if !bytes.starts_with(b"REDIS") && !bytes.starts_with(b"VALKEY") {
        return Err(invalid("Expected a Valkey or Redis RDB snapshot"));
    }
    Ok(bytes)
}
