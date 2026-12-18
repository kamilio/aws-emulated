//! Persistent Firehose streams and buffered delivery to local S3.
mod delivery;
#[cfg(feature = "discovery")]
mod discovered;
#[cfg(feature = "discovery")]
pub use discovered::{handle as handle_discovered, http as http_discovered, tick as tick_discovered};
mod destination;
mod msk;
mod source;
pub use msk::poll as poll_msk;
#[cfg(feature = "discovery")]
pub use msk::poll_discovered as poll_msk_discovered;

use crate::{Context, Error, Store};
use axum::{
    body::Bytes,
    http::{HeaderMap, Method, Uri},
    response::{IntoResponse, Response},
};
use base64::{Engine, engine::general_purpose::STANDARD};
pub use delivery::tick;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::collections::BTreeMap;

pub fn http(
    store: &Store,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: Bytes,
) -> Response {
    let result = (|| {
        if *method != Method::POST {
            return Err(invalid("Firehose requires POST"));
        }
        let action = headers
            .get("x-amz-target")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Firehose_20150804."))
            .ok_or_else(|| invalid("Missing Firehose action"))?;
        let input = serde_json::from_slice(&body)
            .map_err(|_| Error::new("SerializationException", "Invalid JSON"))?;
        let mut ctx = ctx.clone();
        ctx.resolve_credentials(store, headers, uri)?;
        let result = handle(store, &ctx, action, &input);
        #[cfg(feature = "discovery")]
        if let Err(error) = crate::cloudtrail_capture::management(
            store, &ctx, "firehose", action, result.as_ref().err(),
        ) {
            tracing::error!(%error, "CloudTrail Firehose capture failed");
        }
        result
    })();
    response(result)
}

fn response(result: Result<Value, Error>) -> Response {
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
fn missing() -> Error {
    Error::new(
        "ResourceNotFoundException",
        "Delivery stream does not exist",
    )
}
fn required<'a>(input: &'a Value, field: &str) -> Result<&'a str, Error> {
    input[field]
        .as_str()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid(format!("{field} is required")))
}
fn number(input: &Value, key: &str, default: u64, min: u64, max: u64) -> Result<u64, Error> {
    input
        .get(key)
        .map(|v| {
            v.as_u64()
                .filter(|v| (min..=max).contains(v))
                .ok_or_else(|| invalid(format!("Invalid {key}")))
        })
        .unwrap_or(Ok(default))
}
fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs_f64()
}
fn name(value: &str) -> Result<(), Error> {
    if value.is_empty()
        || value.len() > 64
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
    {
        return Err(invalid("Invalid delivery stream name"));
    }
    Ok(())
}
fn tags(value: &Value) -> Result<BTreeMap<String, String>, Error> {
    let items = value
        .as_array()
        .ok_or_else(|| invalid("Tags must be an array"))?;
    if items.len() > 50 {
        return Err(invalid("At most 50 tags are allowed"));
    }
    let mut result = BTreeMap::new();
    for item in items {
        let key = required(item, "Key")?;
        let value = item
            .get("Value")
            .map(|v| v.as_str().ok_or_else(|| invalid("Invalid tag value")))
            .transpose()?
            .unwrap_or("");
        if key.chars().count() > 128
            || value.chars().count() > 256
            || key.to_ascii_lowercase().starts_with("aws:")
            || result.insert(key.into(), value.into()).is_some()
        {
            return Err(invalid("Invalid or duplicate tag"));
        }
    }
    Ok(result)
}
struct Stream {
    id: i64,
    doc: Value,
    tags: BTreeMap<String, String>,
}
fn load(db: &Connection, ctx: &Context, name: &str) -> Result<Stream, Error> {
    let row: Option<(i64,String,String)> = db.query_row("SELECT id,document,tags FROM firehose_streams WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,name],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    let (id, doc, tags) = row.ok_or_else(missing)?;
    Ok(Stream {
        id,
        doc: serde_json::from_str(&doc)?,
        tags: serde_json::from_str(&tags)?,
    })
}
fn save(db: &Connection, stream: &Stream) -> Result<(), Error> {
    db.execute(
        "UPDATE firehose_streams SET document=?2,tags=?3 WHERE id=?1",
        params![
            stream.id,
            stream.doc.to_string(),
            serde_json::to_string(&stream.tags)?
        ],
    )?;
    Ok(())
}
fn destination(doc: &Value) -> &Value {
    &doc["Destinations"][0]["ExtendedS3DestinationDescription"]
}
fn set_destination(doc: &mut Value, config: Value) {
    let mut legacy = config.clone();
    for field in [
        "ProcessingConfiguration",
        "S3BackupMode",
        "S3BackupDescription",
        "DataFormatConversionConfiguration",
        "DynamicPartitioningConfiguration",
        "FileExtension",
        "CustomTimeZone",
    ] {
        legacy.as_object_mut().expect("destination").remove(field);
    }
    doc["Destinations"] = json!([{"DestinationId":"destinationId-000000000001","S3DestinationDescription":legacy,"ExtendedS3DestinationDescription":config}]);
}

pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    if !input.is_object() {
        return Err(invalid("Expected a JSON object"));
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let output = dispatch(&tx, ctx, action, input)?;
    tx.commit()?;
    Ok(output)
}
pub(crate) fn dispatch(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    dispatch_validated(db, ctx, action, input, None, None, false)
}

#[allow(clippy::too_many_arguments)]
fn dispatch_validated(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    validated_bucket: Option<&str>,
    remote_source: Option<(&str, i64, f64)>,
    remote_msk: bool,
) -> Result<Value, Error> {
    if action == "ListDeliveryStreams" {
        let limit = number(input, "Limit", 10, 1, 10000)? as usize;
        if input.get("DeliveryStreamType").is_some_and(|v| {
            ![
                "DirectPut",
                "KinesisStreamAsSource",
                "MSKAsSource",
                "DatabaseAsSource",
            ]
            .iter()
            .any(|kind| v == kind)
        }) {
            return Err(invalid("Invalid DeliveryStreamType"));
        }
        let start = input
            .get("ExclusiveStartDeliveryStreamName")
            .map(|_| required(input, "ExclusiveStartDeliveryStreamName"))
            .transpose()?
            .unwrap_or("");
        let mut stmt=db.prepare("SELECT name FROM firehose_streams WHERE account=?1 AND region=?2 AND name>?3 AND (?4 IS NULL OR json_extract(document,'$.DeliveryStreamType')=?4) ORDER BY name LIMIT ?5")?;
        let mut names = stmt
            .query_map(
                params![
                    ctx.account,
                    ctx.region,
                    start,
                    input["DeliveryStreamType"].as_str(),
                    (limit + 1) as i64
                ],
                |r| r.get::<_, String>(0),
            )?
            .collect::<Result<Vec<_>, _>>()?;
        let more = names.len() > limit;
        names.truncate(limit);
        return Ok(json!({"DeliveryStreamNames":names,"HasMoreDeliveryStreams":more}));
    }
    let stream_name = required(input, "DeliveryStreamName")?;
    name(stream_name)?;
    if action == "CreateDeliveryStream" {
        let config = create_destination(ctx, input)?;
        check_bucket(db, ctx, &config, validated_bucket)?;
        let kind = input["DeliveryStreamType"].as_str().unwrap_or("DirectPut");
        let tag_map = tags(input.get("Tags").unwrap_or(&json!([])))?;
        if db.query_row("SELECT EXISTS(SELECT 1 FROM firehose_streams WHERE account=?1 AND region=?2 AND name=?3)",params![ctx.account,ctx.region,stream_name],|r|r.get::<_,bool>(0))? { return Err(Error::new("ResourceInUseException","Delivery stream already exists")); }
        let arn = format!(
            "arn:{}:firehose:{}:{}:deliverystream/{stream_name}",
            ctx.partition(),
            ctx.region,
            ctx.account
        );
        let mut doc = json!({"DeliveryStreamName":stream_name,"DeliveryStreamARN":arn,"DeliveryStreamStatus":"ACTIVE","DeliveryStreamType":kind,"VersionId":"1","CreateTimestamp":now(),"DeliveryStreamEncryptionConfiguration":{"Status":"DISABLED"},"HasMoreDestinations":false});
        set_destination(&mut doc, config);
        db.execute("INSERT INTO firehose_streams(account,region,name,document,tags) VALUES(?1,?2,?3,?4,?5)",params![ctx.account,ctx.region,stream_name,doc.to_string(),serde_json::to_string(&tag_map)?])?;
        if kind == "KinesisStreamAsSource" || kind == "MSKAsSource" {
            let id = db.last_insert_rowid();
            doc["Source"] = if kind == "MSKAsSource" {
                doc["DeliveryStreamStatus"] = json!("CREATING");
                msk::configure(db, ctx, id, &input["MSKSourceConfiguration"], remote_msk)?
            } else if let Some((identity, after, started)) = remote_source {
                let config = &input["KinesisStreamSourceConfiguration"];
                db.execute("INSERT INTO firehose_kinesis_sources(delivery,source,after_seq,remote_source) VALUES(?1,0,?2,?3)", params![id,after,identity])?;
                json!({"KinesisStreamSourceDescription":{"KinesisStreamARN":config["KinesisStreamARN"],"RoleARN":config["RoleARN"],"DeliveryStartTimestamp":started}})
            } else {
                source::configure(
                    db,
                    ctx,
                    id,
                    &input["KinesisStreamSourceConfiguration"],
                    doc["CreateTimestamp"].as_f64().expect("timestamp"),
                )?
            };
            db.execute(
                "UPDATE firehose_streams SET document=?2 WHERE id=?1",
                params![id, doc.to_string()],
            )?;
        }
        return Ok(json!({"DeliveryStreamARN":arn}));
    }
    let mut stream = load(db, ctx, stream_name)?;
    match action {
        "DescribeDeliveryStream" => {
            number(input, "Limit", 1, 1, 10000)?;
            if let Some(start) = input.get("ExclusiveStartDestinationId") {
                let start = start
                    .as_str()
                    .ok_or_else(|| invalid("Invalid destination cursor"))?;
                if start >= required(&stream.doc["Destinations"][0], "DestinationId")? {
                    stream.doc["Destinations"] = json!([]);
                }
            }
            Ok(json!({"DeliveryStreamDescription":stream.doc}))
        }
        "DeleteDeliveryStream" => {
            if input
                .get("AllowForceDelete")
                .is_some_and(|v| !v.is_boolean())
            {
                return Err(invalid("AllowForceDelete must be a boolean"));
            }
            db.execute("DELETE FROM firehose_streams WHERE id=?1", [stream.id])?;
            Ok(json!({}))
        }
        "UpdateDestination" => {
            let config = update_destination(ctx, &stream, input)?;
            check_bucket(db, ctx, &config, validated_bucket)?;
            set_destination(&mut stream.doc, config);
            let version = required(&stream.doc, "VersionId")?
                .parse::<u64>()
                .map_err(|_| Error::internal("Invalid stream version"))?
                + 1;
            stream.doc["VersionId"] = json!(version.to_string());
            stream.doc["LastUpdateTimestamp"] = json!(now());
            save(db, &stream)?;
            Ok(json!({}))
        }
        "TagDeliveryStream" => {
            stream.tags.extend(tags(&input["Tags"])?);
            if stream.tags.len() > 50 {
                return Err(Error::new(
                    "LimitExceededException",
                    "At most 50 tags are allowed",
                ));
            }
            save(db, &stream)?;
            Ok(json!({}))
        }
        "UntagDeliveryStream" => {
            let keys = input["TagKeys"]
                .as_array()
                .filter(|v| !v.is_empty() && v.len() <= 50)
                .ok_or_else(|| invalid("Invalid TagKeys"))?;
            for key in keys {
                let key = key
                    .as_str()
                    .filter(|v| !v.is_empty())
                    .ok_or_else(|| invalid("Invalid tag key"))?;
                stream.tags.remove(key);
            }
            save(db, &stream)?;
            Ok(json!({}))
        }
        "ListTagsForDeliveryStream" => {
            let limit = number(input, "Limit", 50, 1, 50)? as usize;
            let start = input
                .get("ExclusiveStartTagKey")
                .map(|_| required(input, "ExclusiveStartTagKey"))
                .transpose()?
                .unwrap_or("");
            let values = stream
                .tags
                .iter()
                .filter(|(key, _)| key.as_str() > start)
                .collect::<Vec<_>>();
            Ok(
                json!({"Tags":values.iter().take(limit).map(|(k,v)|json!({"Key":k,"Value":v})).collect::<Vec<_>>(),"HasMoreTags":values.len()>limit}),
            )
        }
        "PutRecord" | "PutRecordBatch" => {
            if stream.doc["DeliveryStreamType"] != "DirectPut" {
                return Err(invalid(
                    "PutRecord and PutRecordBatch require a DirectPut delivery stream",
                ));
            }
            let single = [input["Record"].clone()];
            let records = if action == "PutRecord" {
                single.as_slice()
            } else {
                input["Records"]
                    .as_array()
                    .filter(|v| !v.is_empty() && v.len() <= 500)
                    .ok_or_else(|| invalid("Records must contain 1–500 entries"))?
                    .as_slice()
            };
            let mut size = 0;
            let mut responses = vec![];
            for record in records {
                let encoded = record["Data"]
                    .as_str()
                    .ok_or_else(|| invalid("Record Data is required"))?;
                let data = STANDARD
                    .decode(encoded)
                    .map_err(|_| invalid("Invalid base64 record"))?;
                size += data.len();
                if size > 4 * 1024 * 1024 {
                    return Err(invalid("Batch exceeds 4 MiB"));
                }
                let id = uuid::Uuid::new_v4().to_string();
                buffer_record(db, &stream, &data)?;
                responses.push(json!({"RecordId":id}));
            }
            if action == "PutRecord" {
                Ok(json!({"RecordId":responses[0]["RecordId"],"Encrypted":false}))
            } else {
                Ok(json!({"FailedPutCount":0,"RequestResponses":responses,"Encrypted":false}))
            }
        }
        "StartDeliveryStreamEncryption" | "StopDeliveryStreamEncryption" => {
            Err(Error::unsupported("Firehose buffer encryption"))
        }
        _ => Err(Error::unsupported(action)),
    }
}

fn buffer_record(db: &Connection, stream: &Stream, body: &[u8]) -> Result<(), Error> {
    if stream.doc["DeliveryStreamType"] != "DirectPut" {
        return Err(invalid(
            "PutRecord and PutRecordBatch require a DirectPut delivery stream",
        ));
    }
    if body.len() > 1_024_000 {
        return Err(invalid("Record exceeds 1000 KiB"));
    }
    db.execute(
        "INSERT INTO firehose_records(stream,data,arrived) VALUES(?1,?2,?3)",
        params![stream.id, body, now()],
    )?;
    Ok(())
}

/// Append service-originated bytes in the caller's delivery/acknowledgement transaction.
#[cfg(any(feature = "sns", feature = "eventbridge", feature = "cloudwatch", feature = "route53resolver"))]
pub(crate) fn put_to_arn(
    db: &Connection,
    ctx: &Context,
    arn: &str,
    body: &[u8],
) -> Result<(), Error> {
    let prefix = format!(
        "arn:{}:firehose:{}:{}:deliverystream/",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let stream_name = arn
        .strip_prefix(&prefix)
        .ok_or_else(|| invalid("Firehose target must belong to this account and region"))?;
    name(stream_name)?;
    buffer_record(db, &load(db, ctx, stream_name)?, body)
}

/// MSK broker logs use only an explicitly opted-in DirectPut stream.
pub fn validate_msk_logs(db: &Connection, ctx: &Context, name: &str) -> Result<(), Error> {
    let stream = load(db, ctx, name)?;
    if stream.doc["DeliveryStreamType"] != "DirectPut"
        || stream.tags.get("LogDeliveryEnabled").map(String::as_str) != Some("true")
    {
        return Err(invalid(
            "MSK logging requires a DirectPut stream tagged LogDeliveryEnabled=true",
        ));
    }
    Ok(())
}

/// Buffer broker output atomically with its source checkpoint.
pub fn put_msk_logs(db: &Connection, ctx: &Context, name: &str, body: &[u8]) -> Result<(), Error> {
    validate_msk_logs(db, ctx, name)?;
    dispatch(
        db,
        ctx,
        "PutRecord",
        &json!({"DeliveryStreamName":name,"Record":{"Data":STANDARD.encode(body)}}),
    )?;
    Ok(())
}

/// Private local IPC: validate opt-in and admission in the same transaction.
pub fn service_msk_logs(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let name = required(input, "DeliveryStreamName")?;
    match action {
        "ValidateMskLogs" => validate_msk_logs(&tx, ctx, name)?,
        "PutMskLogs" => {
            let bytes = STANDARD
                .decode(required(input, "Data")?)
                .map_err(|_| invalid("Invalid broker log data"))?;
            put_msk_logs(&tx, ctx, name, &bytes)?;
        }
        _ => return Err(Error::unsupported(action)),
    }
    tx.commit()?;
    Ok(json!({}))
}

fn check_bucket(
    db: &Connection,
    ctx: &Context,
    config: &Value,
    validated: Option<&str>,
) -> Result<(), Error> {
    if validated == config["BucketARN"].as_str() {
        Ok(())
    } else {
        destination::bucket(db, ctx, config)
    }
}

fn create_destination(ctx: &Context, input: &Value) -> Result<Value, Error> {
    let kind = input
        .get("DeliveryStreamType")
        .map(|_| required(input, "DeliveryStreamType"))
        .transpose()?
        .unwrap_or("DirectPut");
    if !["DirectPut", "KinesisStreamAsSource", "MSKAsSource"].contains(&kind) {
        return Err(Error::unsupported("Firehose source type"));
    }
    if kind != "KinesisStreamAsSource"
        && input.get("KinesisStreamSourceConfiguration").is_some()
    {
        return Err(invalid(
            "Kinesis source configuration requires KinesisStreamAsSource",
        ));
    }
    if kind == "KinesisStreamAsSource" && !input["KinesisStreamSourceConfiguration"].is_object()
    {
        return Err(invalid("KinesisStreamSourceConfiguration is required"));
    }
    if kind != "MSKAsSource" && input.get("MSKSourceConfiguration").is_some() {
        return Err(invalid("MSK source configuration requires MSKAsSource"));
    }
    if kind == "MSKAsSource" && !input["MSKSourceConfiguration"].is_object() {
        return Err(invalid("MSKSourceConfiguration is required"));
    }
    for key in [
        "DirectPutSourceConfiguration",
        "DatabaseSourceConfiguration",
        "DeliveryStreamEncryptionConfigurationInput",
    ] {
        if input.get(key).is_some() {
            return Err(Error::unsupported(key));
        }
    }
    let configs = input
        .as_object()
        .expect("object")
        .keys()
        .filter(|k| k.ends_with("DestinationConfiguration"))
        .collect::<Vec<_>>();
    if configs.len() != 1 {
        return Err(invalid("Exactly one destination is required"));
    }
    if ![
        "S3DestinationConfiguration",
        "ExtendedS3DestinationConfiguration",
    ]
    .contains(&configs[0].as_str())
    {
        return Err(Error::unsupported(configs[0]));
    }
    destination::validate(ctx, &input[configs[0]])
}

fn update_destination(ctx: &Context, stream: &Stream, input: &Value) -> Result<Value, Error> {
    if input["CurrentDeliveryStreamVersionId"] != stream.doc["VersionId"] {
        return Err(Error::new(
            "ConcurrentModificationException",
            "Delivery stream version does not match",
        ));
    }
    if input["DestinationId"] != stream.doc["Destinations"][0]["DestinationId"] {
        return Err(invalid("DestinationId does not match"));
    }
    let updates = input
        .as_object()
        .expect("object")
        .keys()
        .filter(|k| k.ends_with("DestinationUpdate"))
        .collect::<Vec<_>>();
    if updates.len() != 1 {
        return Err(invalid("Exactly one destination update is required"));
    }
    if !["S3DestinationUpdate", "ExtendedS3DestinationUpdate"]
        .contains(&updates[0].as_str())
    {
        return Err(Error::unsupported(updates[0]));
    }
    let mut config = destination(&stream.doc).clone();
    let patch = input[updates[0]]
        .as_object()
        .ok_or_else(|| invalid("Invalid destination update"))?;
    for (key, value) in patch {
        if ["BufferingHints", "CloudWatchLoggingOptions"].contains(&key.as_str())
            && value.is_object()
        {
            if !config[key].is_object() {
                config[key] = json!({});
            }
            config[key]
                .as_object_mut()
                .expect("object")
                .extend(value.as_object().expect("object").clone());
        } else {
            config[key] = value.clone();
        }
    }
    destination::validate(ctx, &config)
}
