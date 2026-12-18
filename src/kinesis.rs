//! Persistent Kinesis streams and ordered shard records.
pub mod cbor;
mod capacity;
mod channels;
mod consumers;
mod queues;
#[cfg(feature = "s3")]
pub use channels::deliver_channels;
#[cfg(feature = "discovery")]
pub(crate) mod discovered;
pub(crate) mod encryption;
#[cfg(feature = "discovery")]
pub use discovered::handle as handle_discovered;
mod records;
mod metrics;
mod source;
pub use source::handle as service_source;
#[cfg(feature = "discovery")]
pub use source::handle_discovered as service_source_discovered;
#[cfg(feature = "firehose")]
pub(crate) use source::records_prepared as source_records_prepared;
mod resharding;
mod subscription;
use crate::{Context, Error, Store};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Map, Value, json};

pub fn router(
    data: impl AsRef<std::path::Path>,
) -> Result<axum::Router, Box<dyn std::error::Error>> {
    router_bound(
        data,
        #[cfg(feature = "discovery")]
        None,
    )
}
#[cfg(feature = "discovery")]
pub fn router_discovered(
    data: impl AsRef<std::path::Path>,
    services: crate::discovery::Discovery,
) -> Result<axum::Router, Box<dyn std::error::Error>> {
    router_bound(data, Some(services))
}
fn router_bound(
    data: impl AsRef<std::path::Path>,
    #[cfg(feature = "discovery")] services: Option<crate::discovery::Discovery>,
) -> Result<axum::Router, Box<dyn std::error::Error>> {
    use axum::{
        body::Bytes,
        extract::State,
        http::{HeaderMap, Method, Uri},
    };
    let store = std::sync::Arc::new(Store::open(data.as_ref())?);
    Ok(axum::Router::new()
        .fallback(
            move |State(store): State<std::sync::Arc<Store>>,
                  method: Method,
                  uri: Uri,
                  headers: HeaderMap,
                  body: Bytes| {
                #[cfg(feature = "discovery")]
                let services = services.clone();
                async move {
                    let ctx = Context::from_request(&headers, &uri, "");
                    #[cfg(feature = "discovery")]
                    {
                        http_discovered(
                            &store,
                            &ctx,
                            &method,
                            &uri,
                            &headers,
                            body,
                            services.as_ref(),
                        )
                        .await
                    }
                    #[cfg(not(feature = "discovery"))]
                    {
                        http(&store, &ctx, &method, &uri, &headers, body)
                    }
                }
            },
        )
        .layer(axum::extract::DefaultBodyLimit::max(16 * 1024 * 1024))
        .layer(axum::middleware::from_fn(crate::request_metadata::capture))
        .with_state(store))
}

/// Serve both Kinesis wire encodings with the same credential and operation handling.
pub fn http(
    store: &std::sync::Arc<Store>,
    ctx: &Context,
    method: &axum::http::Method,
    uri: &axum::http::Uri,
    headers: &axum::http::HeaderMap,
    body: axum::body::Bytes,
) -> axum::response::Response {
    let binary = cbor::requested(headers);
    let action = headers
        .get("x-amz-target")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| {
            v.strip_prefix("Kinesis_20131202.")
                .or_else(|| v.strip_prefix("AwsEmulatedKinesis."))
        })
        .unwrap_or_default();
    let result = (|| {
        if method != axum::http::Method::POST || action.is_empty() {
            return Err(invalid("Kinesis requires POST with an action"));
        }
        let input = if binary {
            cbor::decode(&body)?
        } else {
            serde_json::from_slice(&body)
                .map_err(|_| Error::new("SerializationException", "Invalid JSON"))?
        };
        let mut ctx = ctx.clone();
        ctx.resolve_credentials(store, headers, uri)?;
        if headers
            .get("x-amz-target")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.starts_with("AwsEmulatedKinesis."))
        {
            return Ok(respond(
                if matches!(action, "GetLambdaSource" | "ReadLambdaSource" | "GetPipeSource" | "ReleasePipeSource") {
                    crate::stream_source::handle(store, &ctx, "kinesis", action, &input)
                } else {
                    source::handle(store, &ctx, action, &input)
                },
            ));
        }
        if action == "SubscribeToShard" {
            return subscription::subscribe(
                store.clone(),
                &ctx,
                &input,
                binary,
                #[cfg(feature = "discovery")]
                None,
            );
        }
        let result = handle(store, &ctx, action, &input);
        #[cfg(feature = "discovery")]
        if let Err(error) = crate::cloudtrail_capture::management(
            store, &ctx, "kinesis", action, result.as_ref().err(),
        ) {
            tracing::error!(%error, "CloudTrail Kinesis capture failed");
        }
        let value = result?;
        Ok(if binary {
            cbor::respond(action, Ok(value))
        } else {
            respond(Ok(value))
        })
    })();
    result.unwrap_or_else(|error| {
        if binary {
            cbor::respond(action, Err(error))
        } else {
            respond(Err(error))
        }
    })
}

/// Acquire a consumer/shard for a network subscription or a local service reader.
/// The caller validates the consumer and shard and commits ownership with its read state.
pub(crate) fn claim_subscription(
    db: &Connection,
    consumer: &str,
    stream: i64,
    shard: &str,
    token: &str,
) -> Result<(), Error> {
    let previous: Option<(String, f64)> = db
        .query_row(
            "SELECT token,created FROM kinesis_subscriptions WHERE consumer=?1 AND shard=?2",
            params![consumer, shard],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    if let Some((owner, created)) = previous {
        if owner == token {
            return Ok(());
        }
        if now() - created < 5.0 {
            return Err(Error::new(
                "ResourceInUseException",
                "This consumer already has a subscription to this shard; retry after five seconds",
            ));
        }
    }
    db.execute("INSERT INTO kinesis_subscriptions(consumer,stream,shard,token,created) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(consumer,shard) DO UPDATE SET token=excluded.token,created=excluded.created",params![consumer,stream,shard,token,now()])?;
    Ok(())
}

/// End active shard subscriptions and refuse new ones before shutting down the HTTP server.
/// Opening a new Store resets this process-local shutdown state.
pub fn shutdown_subscriptions(store: &Store) {
    store
        .kinesis_shutting_down
        .store(true, std::sync::atomic::Ordering::Relaxed);
}

pub fn respond(result: Result<Value, Error>) -> axum::response::Response {
    use axum::response::IntoResponse;
    let (status, value) = match result {
        Ok(value) => (axum::http::StatusCode::OK, value),
        Err(error) => (
            error.status,
            json!({"__type":error.code,"message":error.message}),
        ),
    };
    (
        status,
        [
            ("content-type", "application/x-amz-json-1.1"),
            ("x-amzn-requestid", &crate::request_metadata::id()),
        ],
        axum::Json(value),
    )
        .into_response()
}

fn invalid(message: impl Into<String>) -> Error {
    Error::new("InvalidArgumentException", message)
}
fn required<'a>(input: &'a Value, field: &str) -> Result<&'a str, Error> {
    input[field]
        .as_str()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid(format!("{field} is required")))
}
fn number(input: &Value, field: &str, default: u64, min: u64, max: u64) -> Result<u64, Error> {
    let value = match input.get(field) {
        None => default,
        Some(v) => v
            .as_u64()
            .ok_or_else(|| invalid(format!("Invalid {field}")))?,
    };
    if !(min..=max).contains(&value) {
        return Err(invalid(format!("{field} must be between {min} and {max}")));
    }
    Ok(value)
}
fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system clock")
        .as_secs_f64()
}
fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
}
struct Stream {
    id: i64,
    doc: Value,
    tags: Map<String, Value>,
    kms_remote: bool,
}
fn load(db: &Connection, ctx: &Context, input: &Value) -> Result<Stream, Error> {
    capacity::settle(db,ctx)?;
    queues::settle(db)?;
    channels::settle(db)?;
    if input.get("StreamId").is_some() {
        return Err(Error::unsupported("Kinesis StreamId addressing"));
    }
    let value = input
        .get("ResourceARN")
        .or_else(|| input.get("StreamARN"))
        .or_else(|| input.get("StreamName"))
        .and_then(Value::as_str)
        .ok_or_else(|| invalid("StreamName or StreamARN is required"))?;
    let prefix = format!(
        "arn:{}:kinesis:{}:{}:stream/",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let name = if value.starts_with("arn:") {
        value
            .strip_prefix(&prefix)
            .ok_or_else(|| Error::new("ResourceNotFoundException", "Stream not found"))?
    } else {
        value
    };
    if input.get("StreamName").is_some_and(|v| v != name) {
        return Err(invalid("StreamName and StreamARN disagree"));
    }
    let row: Option<(i64, String, String, bool)> = db.query_row("SELECT id,document,tags,kms_remote FROM kinesis_streams WHERE account=?1 AND region=?2 AND name=?3", params![ctx.account,ctx.region,name], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
    let (id, doc, tags, kms_remote) =
        row.ok_or_else(|| Error::new("ResourceNotFoundException", "Stream not found"))?;
    let mut doc: Value = serde_json::from_str(&doc)?;
    doc["ConsumerCount"] = json!(db.query_row(
        "SELECT (SELECT count(*) FROM kinesis_consumers WHERE stream=?1)+(SELECT count(*) FROM kinesis_queues WHERE stream=?1)",
        [id],
        |r| r.get::<_, i64>(0)
    )?);
    Ok(Stream {
        id,
        doc,
        tags: serde_json::from_str(&tags)?,
        kms_remote,
    })
}
fn save(db: &Connection, stream: &Stream) -> Result<(), Error> {
    db.execute(
        "UPDATE kinesis_streams SET document=?1,tags=?2,kms_remote=?4 WHERE id=?3",
        params![
            stream.doc.to_string(),
            serde_json::to_string(&stream.tags)?,
            stream.id,
            stream.kms_remote
        ],
    )?;
    Ok(())
}
fn shards(db: &Connection, id: i64) -> Result<Vec<Value>, Error> {
    let mut stmt =
        db.prepare("SELECT document FROM kinesis_shards WHERE stream=?1 ORDER BY shard")?;
    stmt.query_map([id], |r| r.get::<_, String>(0))?
        .map(|r| Ok(serde_json::from_str(&r?)?))
        .collect()
}
fn validate_tags(tags: &Map<String, Value>) -> Result<(), Error> {
    if tags.len() > 50
        || tags.iter().any(|(k, v)| {
            k.is_empty()
                || k.chars().count() > 128
                || k.starts_with("aws:")
                || v.as_str().is_none_or(|v| v.chars().count() > 256)
        })
    {
        return Err(invalid("Invalid stream tags (maximum 50)"));
    }
    Ok(())
}
fn token(db: &Connection, ctx: &Context, kind: &str, value: Value) -> Result<String, Error> {
    let token = uuid::Uuid::new_v4().to_string();
    db.execute("INSERT INTO kinesis_tokens(token,account,region,kind,document,expires) VALUES(?1,?2,?3,?4,?5,?6)",params![token,ctx.account,ctx.region,kind,value.to_string(),now()+300.0])?;
    Ok(token)
}
fn untoken(db: &Connection, ctx: &Context, kind: &str, token: &str) -> Result<Value, Error> {
    let row: Option<(String,f64)>=db.query_row("SELECT document,expires FROM kinesis_tokens WHERE token=?1 AND account=?2 AND region=?3 AND kind=?4",params![token,ctx.account,ctx.region,kind],|r| Ok((r.get(0)?,r.get(1)?))).optional()?;
    let (value, expiry) = row.ok_or_else(|| invalid("Invalid token"))?;
    if expiry <= now() {
        return Err(Error::new(
            if kind == "iterator" {
                "ExpiredIteratorException"
            } else {
                "ExpiredNextTokenException"
            },
            "Token expired",
        ));
    }
    Ok(serde_json::from_str(&value)?)
}
fn stream_mode(input: &Value) -> Result<&str, Error> {
    match input["StreamModeDetails"]["StreamMode"]
        .as_str()
        .unwrap_or("PROVISIONED")
    {
        mode @ ("PROVISIONED" | "ON_DEMAND") => Ok(mode),
        _ => Err(invalid("Invalid StreamMode")),
    }
}

#[cfg(feature = "dynamodb")]
pub(crate) fn stream_description(db: &Connection, ctx: &Context, input: &Value) -> Result<(i64, Value), Error> {
    let stream=load(db,ctx,input)?;
    Ok((stream.id,stream.doc))
}

/// Insert a record in the caller's transaction, together with its delivery acknowledgement.
#[cfg(any(feature = "eventbridge", feature = "scheduler", feature = "logs", feature = "cloudfront", feature = "dynamodb"))]
pub(crate) fn put_record(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    put_records(db, ctx, "PutRecord", input)
}

#[cfg(any(feature = "eventbridge", feature = "scheduler", feature = "logs", feature = "cloudfront", feature = "dynamodb"))]
pub(crate) fn put_records(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    records::put(db, ctx, &load(db, ctx, input)?, action, input)
}

fn validate_request(input: &Value) -> Result<(), Error> {
    if !input.is_object() {
        return Err(invalid("Expected an object"));
    }
    if input.get("DryRun").is_some() {
        return Err(Error::unsupported("Kinesis DryRun"));
    }
    Ok(())
}

pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    handle_prepared(store, ctx, action, input, None)
}
fn handle_prepared(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    decryption: Option<&encryption::Decryption>,
) -> Result<Value, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let result = dispatch(&tx, ctx, action, input, decryption)?;
    tx.commit()?;
    Ok(result)
}

pub(crate) fn dispatch(
    tx: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    decryption: Option<&encryption::Decryption>,
) -> Result<Value, Error> {
    validate_request(input)?;
    tx.execute(
        "DELETE FROM kinesis_tokens WHERE expires<?1",
        [now() - 86400.0],
    )?;
    capacity::settle(tx,ctx)?;
    let result = match action {
        action if channels::handles(action, input) => channels::handle(tx, ctx, action, input)?,
        action if queues::handles(action, input) => queues::handle(tx, ctx, action, input)?,
        "CreateStream" => {
            let name = required(input, "StreamName")?;
            if !valid_name(name) {
                return Err(invalid("Invalid StreamName"));
            }
            let exists: bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM kinesis_streams WHERE account=?1 AND region=?2 AND name=?3)",params![ctx.account,ctx.region,name],|r|r.get(0))?;
            if exists {
                return Err(Error::new(
                    "ResourceInUseException",
                    "Stream already exists",
                ));
            }
            let mode = stream_mode(input)?;
            let count = if mode == "ON_DEMAND" {
                if input.get("ShardCount").is_some() {
                    return Err(invalid("ShardCount is not supported for ON_DEMAND"));
                }
                4
            } else {
                number(input, "ShardCount", 0, 1, 10000)?
            };
            capacity::admit(tx, ctx, mode, count)?;
            let max_record_size = number(input, "MaxRecordSizeInKiB", 1024, 1024, 10240)?;
            let tags = match input.get("Tags") {
                None => Map::new(),
                Some(v) => v
                    .as_object()
                    .cloned()
                    .ok_or_else(|| invalid("Tags must be a map"))?,
            };
            validate_tags(&tags)?;
            let mut doc = json!({"StreamName":name,"StreamARN":format!("arn:{}:kinesis:{}:{}:stream/{name}",ctx.partition(),ctx.region,ctx.account),"StreamStatus":"ACTIVE","StreamModeDetails":{"StreamMode":mode},"RetentionPeriodHours":24,"StreamCreationTimestamp":(now()*1000.0).floor()/1000.0,"EnhancedMonitoring":[{"ShardLevelMetrics":[]}],"EncryptionType":"NONE","OpenShardCount":count,"ConsumerCount":0,"MaxRecordSizeInKiB":max_record_size});
            doc["RecordDistributionStrategy"] = json!(capacity::strategy(input,mode)?);
            if input.get("WarmThroughputMiBps").is_some() {
                let warm=capacity::warm(tx,ctx,mode,input)?;
                doc["WarmThroughput"]=json!({"CurrentMiBps":warm,"TargetMiBps":warm});
            }
            tx.execute("INSERT INTO kinesis_streams(account,region,name,document,tags) VALUES(?1,?2,?3,?4,?5)",params![ctx.account,ctx.region,name,doc.to_string(),serde_json::to_string(&tags)?])?;
            let id = tx.last_insert_rowid();
            let created = doc["StreamCreationTimestamp"]
                .as_f64()
                .expect("creation timestamp");
            for i in 0..count {
                let boundary = |i: u64| {
                    u128::MAX / u128::from(count) * u128::from(i)
                        + (u128::MAX % u128::from(count) + 1) * u128::from(i) / u128::from(count)
                };
                let start = boundary(i);
                let end = if i + 1 == count {
                    u128::MAX
                } else {
                    boundary(i + 1) - 1
                };
                let shard = format!("shardId-{i:012}");
                let doc = json!({"ShardId":shard,"HashKeyRange":{"StartingHashKey":start.to_string(),"EndingHashKey":end.to_string()},"SequenceNumberRange":{"StartingSequenceNumber":records::sequence(0)}});
                tx.execute(
                    "INSERT INTO kinesis_shards(stream,shard,document,created) VALUES(?1,?2,?3,?4)",
                    params![id, shard, doc.to_string(), created],
                )?;
            }
            json!({})
        }
        "ListStreams" => {
            let limit = number(input, "Limit", 100, 1, 10000)?;
            let start = if let Some(next) = input["NextToken"].as_str() {
                if input.get("ExclusiveStartStreamName").is_some() {
                    return Err(invalid("NextToken excludes ExclusiveStartStreamName"));
                }
                required(&untoken(tx, ctx, "streams", next)?, "start")?.to_owned()
            } else {
                input["ExclusiveStartStreamName"]
                    .as_str()
                    .unwrap_or_default()
                    .into()
            };
            let mut stmt=tx.prepare("SELECT document FROM kinesis_streams WHERE account=?1 AND region=?2 AND name>?3 ORDER BY name LIMIT ?4")?;
            let mut docs = stmt
                .query_map(
                    params![ctx.account, ctx.region, start, (limit + 1) as i64],
                    |r| r.get::<_, String>(0),
                )?
                .map(|r| Ok(serde_json::from_str::<Value>(&r?)?))
                .collect::<Result<Vec<_>, Error>>()?;
            let more = docs.len() > limit as usize;
            if more {
                docs.pop();
            }
            let names: Vec<_> = docs.iter().map(|v| v["StreamName"].clone()).collect();
            let mut result =
                json!({"StreamNames":names,"HasMoreStreams":more,"StreamSummaries":docs});
            if more {
                result["NextToken"] =
                    json!(token(tx, ctx, "streams", json!({"start":names.last()}))?);
            }
            result
        }
        "DescribeAccountSettings" => json!({"MinimumThroughputBillingCommitment":capacity::account(tx,ctx)?}),
        "UpdateAccountSettings" => capacity::update_account(tx,ctx,input)?,
        "DescribeLimits" => capacity::limits(tx, ctx)?,
        "RegisterStreamConsumer"
        | "DescribeStreamConsumer"
        | "DeregisterStreamConsumer"
        | "ListStreamConsumers" => consumers::handle(tx, ctx, action, input)?,
        "TagResource" | "UntagResource" | "ListTagsForResource"
            if input["ResourceARN"]
                .as_str()
                .is_some_and(|v| v.contains("/consumer/")) =>
        {
            consumers::handle(tx, ctx, action, input)?
        }
        "GetRecords" => records::get(tx, ctx, input, decryption)?,
        "ListShards" => list_shards(tx, ctx, input)?,
        _ => {
            let mut stream = load(tx, ctx, input)?;
            tx.execute(
                "DELETE FROM kinesis_records WHERE stream=?1 AND arrival<?2",
                params![
                    stream.id,
                    now() - stream.doc["RetentionPeriodHours"].as_f64().unwrap_or(24.0) * 3600.0
                ],
            )?;
            match action {
                "SplitShard" | "MergeShards" | "UpdateShardCount" => {
                    resharding::handle(tx, ctx, &mut stream, action, input)?
                }
                "DescribeStreamSummary" => {
                    capacity::describe(tx,ctx,&mut stream.doc)?;
                    channels::settle(tx)?;
                    let (queues, channels) = tx.query_row(
                        "SELECT (SELECT count(*) FROM kinesis_queues WHERE stream=?1), (SELECT count(*) FROM kinesis_channels WHERE stream=?1)",
                        [stream.id],
                        |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)),
                    )?;
                    // The registration quota includes queues, the summary reports them separately.
                    stream.doc["ConsumerCount"] = json!(stream.doc["ConsumerCount"].as_i64().unwrap() - queues);
                    stream.doc["QueueCount"] = json!(queues);
                    stream.doc["ChannelCount"] = json!(channels);
                    json!({"StreamDescriptionSummary":stream.doc})
                },
                "DescribeStream" => {
                    let fields = stream.doc.as_object_mut().unwrap();
                    for key in ["ConsumerCount", "OpenShardCount", "MaxRecordSizeInKiB", "WarmThroughput", "RecordDistributionStrategy"] {
                        fields.remove(key);
                    }
                    let limit = number(input, "Limit", 100, 1, 10000)? as usize;
                    let all = shards(tx, stream.id)?;
                    let start = input["ExclusiveStartShardId"].as_str().unwrap_or_default();
                    let mut selected: Vec<_> = all
                        .into_iter()
                        .filter(|s| s["ShardId"].as_str().unwrap_or_default() > start)
                        .take(limit + 1)
                        .collect();
                    let more = selected.len() > limit;
                    if more {
                        selected.pop();
                    }
                    stream.doc["Shards"] = json!(selected);
                    stream.doc["HasMoreShards"] = json!(more);
                    json!({"StreamDescription":stream.doc})
                }
                "DeleteStream" => {
                    attached(tx, stream.id)?;
                    if input
                        .get("EnforceConsumerDeletion")
                        .is_some_and(|v| !v.is_boolean())
                    {
                        return Err(invalid("Invalid EnforceConsumerDeletion"));
                    }
                    if stream.doc["ConsumerCount"].as_u64().unwrap_or(0) > 0
                        && input["EnforceConsumerDeletion"] != true
                    {
                        return Err(Error::new(
                            "ResourceInUseException",
                            "Deregister consumers or set EnforceConsumerDeletion",
                        ));
                    }
                    tx.execute("DELETE FROM kinesis_streams WHERE id=?1", [stream.id])?;
                    json!({})
                }
                "PutRecord" | "PutRecords" => records::put(tx, ctx, &stream, action, input)?,
                "StartStreamEncryption" | "StopStreamEncryption" => {
                    encryption::configure(tx, ctx, &mut stream, action, input)?
                }
                "GetShardIterator" => records::iterator(tx, ctx, &stream, input)?,
                "IncreaseStreamRetentionPeriod" | "DecreaseStreamRetentionPeriod" => {
                    let hours = number(input, "RetentionPeriodHours", 0, 24, 8760)?;
                    let old = stream.doc["RetentionPeriodHours"].as_u64().unwrap_or(24);
                    if (action.starts_with("Increase") && hours <= old)
                        || (action.starts_with("Decrease") && hours >= old)
                    {
                        return Err(invalid("Retention direction does not match operation"));
                    }
                    stream.doc["RetentionPeriodHours"] = json!(hours);
                    save(tx, &stream)?;
                    json!({})
                }
                "UpdateStreamRecordDistributionStrategy" => {
                    required(input,"StreamARN")?;
                    required(input,"RecordDistributionStrategy")?;
                    stream.doc["RecordDistributionStrategy"]=json!(capacity::strategy(input,required(&stream.doc["StreamModeDetails"],"StreamMode")?)?);
                    save(tx,&stream)?;
                    json!({})
                }
                "UpdateStreamWarmThroughput" => {
                    let warm=capacity::warm(tx,ctx,required(&stream.doc["StreamModeDetails"],"StreamMode")?,input)?;
                    if stream.doc["StreamStatus"] == "UPDATING" {
                        return Err(Error::new("ResourceInUseException","Warm throughput update is in progress"));
                    }
                    let current=stream.doc["WarmThroughput"]["CurrentMiBps"].as_u64().unwrap_or(4);
                    stream.doc["WarmThroughput"]=json!({"CurrentMiBps":current,"TargetMiBps":warm});
                    stream.doc["StreamStatus"]=json!("UPDATING");
                    save(tx,&stream)?;
                    tx.execute("UPDATE kinesis_streams SET warm_ready=?1 WHERE id=?2",params![now()+1.0,stream.id])?;
                    json!({"StreamARN":stream.doc["StreamARN"],"StreamName":stream.doc["StreamName"],"WarmThroughput":stream.doc["WarmThroughput"]})
                }
                "UpdateMaxRecordSize" => {
                    let size = number(input, "MaxRecordSizeInKiB", 0, 1024, 10240)
                        .map_err(|error| Error::new("ValidationException", error.message))?;
                    stream.doc["MaxRecordSizeInKiB"] = json!(size);
                    save(tx, &stream)?;
                    json!({})
                }
                "UpdateStreamMode" => {
                    required(&input["StreamModeDetails"], "StreamMode")?;
                    let mode=stream_mode(input)?;
                    if mode == "PROVISIONED" {
                        attached(tx, stream.id)?;
                    }
                    if mode=="PROVISIONED" && stream.doc["RecordDistributionStrategy"]=="AUTO" {
                        return Err(invalid("Switch to USER_PARTITION_KEY before provisioned mode"));
                    }
                    if stream.doc["StreamModeDetails"]["StreamMode"] != mode {
                        capacity::admit(tx, ctx, mode, stream.doc["OpenShardCount"].as_u64().unwrap())?;
                    }
                    stream.doc["StreamModeDetails"] = json!({"StreamMode":mode});
                    save(tx, &stream)?;
                    json!({})
                }
                "AddTagsToStream" | "TagResource" => {
                    let tags = input["Tags"]
                        .as_object()
                        .ok_or_else(|| invalid("Tags must be a map"))?;
                    stream.tags.extend(tags.clone());
                    validate_tags(&stream.tags)?;
                    save(tx, &stream)?;
                    json!({})
                }
                "RemoveTagsFromStream" | "UntagResource" => {
                    let keys = input["TagKeys"]
                        .as_array()
                        .ok_or_else(|| invalid("TagKeys must be an array"))?;
                    for key in keys {
                        stream.tags.remove(
                            key.as_str()
                                .ok_or_else(|| invalid("Tag key must be a string"))?,
                        );
                    }
                    save(tx, &stream)?;
                    json!({})
                }
                "ListTagsForResource" => {
                    json!({"Tags":stream.tags.iter().map(|(k,v)|json!({"Key":k,"Value":v})).collect::<Vec<_>>()})
                }
                "ListTagsForStream" => {
                    let limit = number(input, "Limit", 10, 1, 10)? as usize;
                    let start = input["ExclusiveStartTagKey"].as_str().unwrap_or_default();
                    let mut tags: Vec<_> = stream
                        .tags
                        .iter()
                        .filter(|(k, _)| k.as_str() > start)
                        .take(limit + 1)
                        .map(|(k, v)| json!({"Key":k,"Value":v}))
                        .collect();
                    let more = tags.len() > limit;
                    if more {
                        tags.pop();
                    }
                    json!({"Tags":tags,"HasMoreTags":more})
                }
                "EnableEnhancedMonitoring" | "DisableEnhancedMonitoring" => metrics::configure(tx, &mut stream, input, action == "EnableEnhancedMonitoring")?,
                _ => return Err(Error::unsupported(&format!("Kinesis {action}"))),
            }
        }
    };
    Ok(result)
}
fn list_shards(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let limit = number(input, "MaxResults", 1000, 1, 10000)? as usize;
    let (stream, start, at, from) = if let Some(next) = input["NextToken"].as_str() {
        if [
            "StreamName",
            "StreamARN",
            "ExclusiveStartShardId",
            "ShardFilter",
            "StreamCreationTimestamp",
        ]
        .iter()
        .any(|k| input.get(k).is_some())
        {
            return Err(invalid("NextToken excludes stream and shard filters"));
        }
        let saved = untoken(db, ctx, "shards", next)?;
        let stream = load(db, ctx, &saved)?;
        if stream.id != saved["id"].as_i64().unwrap_or(-1) {
            return Err(invalid("Stream was replaced"));
        }
        (
            stream,
            required(&saved, "start")?.to_owned(),
            saved["at"].as_f64(),
            saved["from"].as_f64().unwrap_or(0.0),
        )
    } else {
        let stream = load(db, ctx, input)?;
        if let Some(timestamp) = input.get("StreamCreationTimestamp")
            && timestamp != &stream.doc["StreamCreationTimestamp"]
        {
            return Err(invalid("StreamCreationTimestamp does not match"));
        }
        let trim = (now() - stream.doc["RetentionPeriodHours"].as_f64().unwrap_or(24.0) * 3600.0)
            .max(
                stream.doc["StreamCreationTimestamp"]
                    .as_f64()
                    .unwrap_or(0.0),
            );
        let mut start = input["ExclusiveStartShardId"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        let mut at = None;
        let mut from = trim;
        if let Some(filter) = input.get("ShardFilter") {
            if input.get("ExclusiveStartShardId").is_some() {
                return Err(invalid("ShardFilter excludes ExclusiveStartShardId"));
            }
            match required(filter, "Type")? {
                "AT_TRIM_HORIZON" => at = Some(trim),
                "FROM_TRIM_HORIZON" => {}
                "AT_LATEST" => at = Some(now()),
                "AFTER_SHARD_ID" => start = required(filter, "ShardId")?.into(),
                kind @ ("AT_TIMESTAMP" | "FROM_TIMESTAMP") => {
                    let time = filter["Timestamp"]
                        .as_f64()
                        .filter(|t| t.is_finite() && *t >= 0.0 && *t <= now())
                        .ok_or_else(|| invalid("Invalid shard filter timestamp"))?;
                    from = time.max(trim);
                    if kind == "AT_TIMESTAMP" {
                        at = Some(from);
                    }
                }
                _ => return Err(invalid("Invalid shard filter type")),
            }
        }
        (stream, start, at, from)
    };
    let mut stmt=db.prepare("SELECT document FROM kinesis_shards WHERE stream=?1 AND shard>?2 AND (closed IS NULL OR closed>?3) AND (?4 IS NULL OR (created<=?4 AND (closed IS NULL OR closed>?4))) ORDER BY shard LIMIT ?5")?;
    let mut selected = stmt
        .query_map(
            params![stream.id, start, from, at, (limit + 1) as i64],
            |r| r.get::<_, String>(0),
        )?
        .map(|r| Ok(serde_json::from_str::<Value>(&r?)?))
        .collect::<Result<Vec<_>, Error>>()?;
    let more = selected.len() > limit;
    if more {
        selected.pop();
    }
    let mut result = json!({"Shards":selected});
    if more {
        result["NextToken"] = json!(token(
            db,
            ctx,
            "shards",
            json!({"StreamARN":stream.doc["StreamARN"],"id":stream.id,"start":selected.last().unwrap()["ShardId"],"at":at,"from":from})
        )?);
    }
    Ok(result)
}

#[cfg(feature = "discovery")]
pub async fn http_discovered(
    store: &std::sync::Arc<Store>,
    ctx: &Context,
    method: &axum::http::Method,
    uri: &axum::http::Uri,
    headers: &axum::http::HeaderMap,
    body: axum::body::Bytes,
    services: Option<&crate::discovery::Discovery>,
) -> axum::response::Response {
    if let Err(error) = crate::cloudtrail_capture::configure(store, services) {
        tracing::error!(%error, "CloudTrail Kinesis capture setup failed");
    }
    let binary = cbor::requested(headers);
    let target = headers
        .get("x-amz-target")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    let private = target.starts_with("AwsEmulatedKinesis.");
    let action = target
        .strip_prefix("Kinesis_20131202.")
        .or_else(|| target.strip_prefix("AwsEmulatedKinesis."))
        .unwrap_or_default();
    let result = async {
        if method != axum::http::Method::POST || action.is_empty() {
            return Err(invalid("Kinesis requires POST with an action"));
        }
        let input = if binary {
            cbor::decode(&body)?
        } else {
            serde_json::from_slice(&body)
                .map_err(|_| Error::new("SerializationException", "Invalid JSON"))?
        };
        let mut ctx = ctx.clone();
        ctx.resolve_credentials_discovered(store, services, headers, uri).await?;
        if private {
            let value = if matches!(action, "GetLambdaSource" | "ReadLambdaSource" | "GetPipeSource" | "ReleasePipeSource") {
                crate::stream_source::handle_discovered(
                    store, &ctx, "kinesis", action, &input, services,
                )
                .await
            } else {
                service_source_discovered(store, &ctx, action, &input, services).await
            };
            return Ok(respond(value));
        }
        if action == "SubscribeToShard" {
            return subscription::subscribe(store.clone(), &ctx, &input, binary, services.cloned());
        }
        let result = handle_discovered(store, &ctx, action, &input, services).await;
        if let Err(error) = crate::cloudtrail_capture::management(
            store, &ctx, "kinesis", action, result.as_ref().err(),
        ) {
            tracing::error!(%error, "CloudTrail Kinesis capture failed");
        }
        let value = result?;
        Ok(if binary {
            cbor::respond(action, Ok(value))
        } else {
            respond(Ok(value))
        })
    }
    .await;
    result.unwrap_or_else(|error| {
        if binary {
            cbor::respond(action, Err(error))
        } else {
            respond(Err(error))
        }
    })
}

fn attached(db: &Connection, stream: i64) -> Result<(), Error> {
    if db.query_row(
        "SELECT EXISTS(SELECT 1 FROM kinesis_queues WHERE stream=?1) OR EXISTS(SELECT 1 FROM kinesis_channels WHERE stream=?1)",
        [stream],
        |r| r.get::<_, bool>(0),
    )? {
        return Err(Error::new("ResourceInUseException", "Delete attached queues and channels first"));
    }
    Ok(())
}
