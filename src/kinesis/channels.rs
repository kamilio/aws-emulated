//! Durable, bounded delivery into the ordinary local S3 object path.
use super::*;

pub(super) fn handles(action: &str, input: &Value) -> bool {
    matches!(
        action,
        "CreateChannel" | "DescribeChannel" | "UpdateChannel" | "DeleteChannel" | "ListChannels"
    ) || matches!(
        action,
        "TagResource" | "UntagResource" | "ListTagsForResource"
    ) && input["ResourceARN"]
        .as_str()
        .is_some_and(|s| s.contains(":channel/"))
}
pub(super) fn settle(db: &Connection) -> Result<(), Error> {
    db.execute("DELETE FROM kinesis_channels WHERE ready<=?1 AND json_extract(document,'$.ChannelStatus')='DELETING'",[now()])?;
    db.execute("UPDATE kinesis_channels SET document=json_set(document,'$.ChannelStatus','ACTIVE') WHERE ready<=?1 AND json_extract(document,'$.ChannelStatus') IN ('CREATING','UPDATING')",[now()])?;
    Ok(())
}
fn logging(input: Option<&Value>, name: &str, id: &str) -> Result<Value, Error> {
    let config = input
        .cloned()
        .unwrap_or(json!({"CloudWatchLogs":{"Enabled":false}}));
    let logs = &config["CloudWatchLogs"];
    if !logs["Enabled"].is_boolean() {
        return Err(invalid("CloudWatchLogs.Enabled is required"));
    }
    if logs["Enabled"] == true && !cfg!(any(feature = "logs", feature = "discovery")) {
        return Err(Error::unsupported("Kinesis channel logging requires CloudWatch Logs"));
    }
    if let Some(group) = logs.get("LogGroupName")
        && !group.as_str().is_some_and(|name| (1..=512).contains(&name.len())
            && !name.starts_with("aws/")
            && name.bytes().all(|c| c.is_ascii_alphanumeric() || b".-_/#".contains(&c)))
    {
        return Err(invalid("Invalid CloudWatch Logs group name"));
    }
    if let Some(stream) = logs.get("LogStreamName")
        && !stream.as_str().is_some_and(|name| (1..=512).contains(&name.chars().count())
            && !name.contains([':', '*']))
    {
        return Err(invalid("Invalid CloudWatch Logs stream name"));
    }
    Ok(json!({"CloudWatchLogs":{
        "Enabled":logs["Enabled"],
        "LogGroupName":logs.get("LogGroupName").cloned().unwrap_or(json!(format!("/aws/kinesis/{name}/{id}"))),
        "LogStreamName":logs.get("LogStreamName").cloned().unwrap_or(json!("DestinationDelivery"))
    }}))
}
#[cfg(feature = "s3")]
fn bucket<'a>(ctx: &Context, config: &'a Value) -> Result<&'a str, Error> {
    if required(config, "ExpectedBucketOwner")? != ctx.account {
        return Err(invalid(
            "ExpectedBucketOwner must match the local destination owner",
        ));
    }
    required(config, "BucketARN")?
        .strip_prefix(&format!("arn:{}:s3:::", ctx.partition()))
        .filter(|s| !s.is_empty() && !s.contains('/'))
        .ok_or_else(|| invalid("Invalid destination BucketARN"))
}
#[cfg(feature = "s3")]
fn output_key(storage: &Value, name: &str, id: &str, stream: &str) -> Result<String, Error> {
    const DEFAULT: &str = concat!(
        "kinesis-channel/!{channel-name}/!{channel-id}/!{yyyy}/!{MM}/!{dd}/!{HH}/",
        "!{channel-name}-!{channel-id}-!{yyyy}-!{MM}-!{dd}-!{HH}-!{mm}!{extension}"
    );
    let mut template = match storage.get("OutputKeyTemplate") {
        None => DEFAULT,
        Some(value) => value.as_str().filter(|s| (1..=1024).contains(&s.len()))
            .ok_or_else(|| invalid("OutputKeyTemplate must contain 1 to 1024 characters"))?,
    };
    let compression = match required(storage, "CompressionType")? {
        "GZIP" => ".gz",
        "ZSTD" => ".zst",
        _ => "",
    };
    let now = chrono::Utc::now();
    let mut key = String::new();
    let mut extension = None;
    loop {
        let (literal, rest) = template.split_once("!{").unwrap_or((template, ""));
        if !literal.bytes().all(|c| c.is_ascii_alphanumeric() || b"!-_'.*()/=".contains(&c)) {
            return Err(invalid("Invalid OutputKeyTemplate literal"));
        }
        key.push_str(literal);
        if literal.len() == template.len() {
            break;
        }
        let (variable, tail) = rest.split_once('}')
            .ok_or_else(|| invalid("Unclosed OutputKeyTemplate variable"))?;
        match variable {
            "channel-name" => key.push_str(name),
            "channel-id" => key.push_str(id),
            "stream-name" => key.push_str(stream),
            "yyyy" => key.push_str(&now.format("%Y").to_string()),
            "yy" => key.push_str(&now.format("%y").to_string()),
            "MM" => key.push_str(&now.format("%m").to_string()),
            "dd" => key.push_str(&now.format("%d").to_string()),
            "HH" => key.push_str(&now.format("%H").to_string()),
            "mm" => key.push_str(&now.format("%M").to_string()),
            "extension" => extension = Some(compression),
            _ => {
                extension = Some(variable.strip_prefix("extension:")
                    .filter(|s| s.starts_with('.') && s.len() > 1
                        && s.bytes().all(|c| c.is_ascii_lowercase() || c == b'.'))
                    .ok_or_else(|| invalid("Invalid OutputKeyTemplate variable or extension"))?);
            }
        }
        if extension.is_some() && !tail.is_empty() {
            return Err(invalid("OutputKeyTemplate extension must be last"));
        }
        template = tail;
    }
    if extension.is_none() && !compression.is_empty() {
        return Err(invalid("Compressed output requires an extension placeholder"));
    }
    let suffix = extension.unwrap_or_default();
    // AWS reserves up to 38 characters for uniqueness, before the file extension.
    if key.len() + suffix.len() > 986 {
        return Err(invalid("Expanded OutputKeyTemplate exceeds 986 characters"));
    }
    if key.starts_with('/') || key.contains("//") || key.contains("..")
        || key.split('/').any(|part| part == ".") || suffix.contains("..")
    {
        return Err(invalid("Invalid OutputKeyTemplate path"));
    }
    Ok(format!("{key}-{}{suffix}", uuid::Uuid::new_v4()))
}

#[cfg(feature = "s3")]
fn destination(ctx: &Context, input: &Value) -> Result<Value, Error> {
    let mut dest = input.clone();
    let storage = &dest["StorageConfiguration"];
    bucket(ctx, storage)?;
    if !matches!(
        required(storage, "CompressionType")?,
        "NONE" | "GZIP" | "ZSTD"
    ) {
        return Err(invalid("Invalid CompressionType"));
    }
    if storage.get("StorageClass").is_some_and(|v| {
        !matches!(
            v.as_str(),
            Some("STANDARD" | "INTELLIGENT_TIERING" | "GLACIER_IR")
        )
    }) {
        return Err(invalid("Invalid channel StorageClass"));
    }
    let freshness = number(&dest, "DataFreshnessInSeconds", 300, 1, i32::MAX as u64)?;
    if let Some(dlq) = dest.get("DeadLetterQueueS3Configuration") {
        bucket(ctx, dlq)?;
        if dlq.get("ErrorOutputPrefix").is_some_and(|v| !v.is_string()) {
            return Err(invalid("ErrorOutputPrefix must be a string"));
        }
    } else {
        dest["DeadLetterQueueS3Configuration"] = json!({"BucketARN":storage["BucketARN"],"ExpectedBucketOwner":storage["ExpectedBucketOwner"],"ErrorOutputPrefix":"errors/"});
    }
    if dest["StorageConfiguration"].get("StorageClass").is_none() {
        dest["StorageConfiguration"]["StorageClass"] = json!("STANDARD");
    }
    dest["DataFreshnessInSeconds"] = json!(freshness);
    Ok(dest)
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    settle(db)?;
    if action == "CreateChannel" {
        #[cfg(not(feature = "s3"))]
        return Err(Error::unsupported(
            "Kinesis channels require local S3 support",
        ));
        #[cfg(feature = "s3")]
        {
            if input.get("S3TablesDestinationConfiguration").is_some() {
                return Err(Error::unsupported("Kinesis S3 Tables channels"));
            }
            if input.get("EncryptionConfiguration").is_some() {
                return Err(Error::unsupported(
                    "Kinesis channel destination encryption configuration",
                ));
            }
            let name = required(input, "ChannelName")?;
            if !valid_name(name) {
                return Err(invalid("Invalid ChannelName"));
            }
            let role = required(input, "ServiceExecutionRoleARN")?;
            if !role.starts_with("arn:") || !role.contains(":iam::") || !role.contains(":role/") {
                return Err(invalid("Invalid ServiceExecutionRoleARN"));
            }
            let configs = input["StreamConfigurationList"]
                .as_array()
                .filter(|v| v.len() == 1)
                .ok_or_else(|| invalid("A channel requires exactly one stream"))?;
            let stream = load(db, ctx, &configs[0])?;
            if stream.doc["StreamModeDetails"]["StreamMode"] != "ON_DEMAND" {
                return Err(invalid("Channels require an on-demand stream"));
            }
            if stream.kms_remote {
                return Err(Error::unsupported(
                    "Channel reads of independently encrypted streams",
                ));
            }
            let config = &configs[0]["RecordConfiguration"];
            if !matches!(
                required(config, "RecordFormatType")?,
                "JSON" | "STRING" | "BYTE_ARRAY"
            ) || config.get("GSRSchemaARN").is_some()
            {
                return Err(Error::unsupported(
                    "Kinesis channel schema-registry record format",
                ));
            }
            let dest = destination(ctx, &input["S3DestinationConfiguration"])?;
            if db.query_row("SELECT EXISTS(SELECT 1 FROM kinesis_channels WHERE account=?1 AND region=?2 AND name=?3)",params![ctx.account,ctx.region,name],|r|r.get::<_,bool>(0))?{return Err(Error::new("ResourceInUseException","Channel name already exists"));}
            let id = uuid::Uuid::new_v4().simple().to_string();
            output_key(&dest["StorageConfiguration"], name, &id, required(&stream.doc, "StreamName")?)?;
            let arn = format!(
                "arn:{}:kinesis:{}:{}:channel/{id}",
                ctx.partition(),
                ctx.region,
                ctx.account
            );
            let logs = logging(input.get("LoggingConfiguration"), name, &id)?;
            if db.query_row("SELECT EXISTS(SELECT 1 FROM kinesis_channels WHERE stream=?1)", [stream.id], |r| r.get::<_, bool>(0))? {
                return Err(Error::new("LimitExceededException", "A stream supports one general-purpose S3 delivery"));
            }
            let tags = input.get("Tags").cloned().unwrap_or(json!({}));
            validate_tags(
                tags.as_object()
                    .ok_or_else(|| invalid("Tags must be a map"))?,
            )?;
            let clock = now();
            let doc = json!({"ChannelName":name,"ChannelARN":arn,"ChannelId":id,"ChannelStatus":"CREATING","ChannelCreationTimestamp":clock,"ServiceExecutionRoleARN":role,"StreamConfigurationList":[{"StreamARN":stream.doc["StreamARN"],"StreamCreationTimestamp":stream.doc["StreamCreationTimestamp"],"RecordConfiguration":config}],"S3DestinationConfiguration":dest,"LoggingConfiguration":logs});
            let cursor: i64 = db.query_row(
                "SELECT COALESCE(MAX(seq),0) FROM kinesis_records WHERE stream=?1",
                [stream.id],
                |r| r.get(0),
            )?;
            db.execute("INSERT INTO kinesis_channels(arn,account,region,name,stream,document,tags,cursor,ready,next_delivery) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",params![arn,ctx.account,ctx.region,name,stream.id,doc.to_string(),tags.to_string(),cursor,clock+0.1,clock+dest["DataFreshnessInSeconds"].as_f64().unwrap()])?;
            return Ok(json!({"ChannelDescription":doc}));
        }
    }
    if action == "ListChannels" {
        let limit = number(input, "MaxResults", 100, 1, u64::MAX)?.min(100) as usize;
        let mut filters = input.get("StreamFilter").cloned().unwrap_or(json!([]));
        let after = if let Some(next) = input["NextToken"].as_str() {
            let saved = untoken(db, ctx, "channels", next)?;
            if input.get("StreamFilter").is_some() && filters != saved["filters"] {
                return Err(invalid("StreamFilter does not match token"));
            }
            filters = saved["filters"].clone();
            required(&saved, "after")?.to_owned()
        } else {
            String::new()
        };
        let filters = filters
            .as_array()
            .ok_or_else(|| invalid("StreamFilter must be an array"))?;
        if input.get("StreamFilter").is_some() && (filters.is_empty() || filters.len() > 10000) {
            return Err(invalid("StreamFilter requires 1 to 10000 streams"));
        }
        for filter in filters {
            required(filter, "StreamARN")?;
        }
        let mut stmt=db.prepare("SELECT document FROM kinesis_channels WHERE account=?1 AND region=?2 AND arn>?3 ORDER BY arn")?;
        let mut rows = vec![];
        for row in stmt.query_map(params![ctx.account, ctx.region, after], |r| {
            r.get::<_, String>(0)
        })? {
            let doc: Value = serde_json::from_str(&row?)?;
            let source = &doc["StreamConfigurationList"][0];
            if !filters.is_empty()
                && !filters.iter().any(|f| {
                    f["StreamARN"] == source["StreamARN"]
                        && f.get("StreamCreationTimestamp")
                            .is_none_or(|v| v == &source["StreamCreationTimestamp"])
                })
            {
                continue;
            }
            rows.push(json!({"ChannelName":doc["ChannelName"],"ChannelARN":doc["ChannelARN"],"ChannelStatus":doc["ChannelStatus"],"ChannelCreationTimestamp":doc["ChannelCreationTimestamp"],"ChannelDestinationType":"S3","Streams":[{"StreamARN":source["StreamARN"],"StreamCreationTimestamp":source["StreamCreationTimestamp"]}]}));
            if rows.len() > limit {
                break;
            }
        }
        let more = rows.len() > limit;
        if more {
            rows.pop();
        }
        let mut result = json!({"ChannelSummaries":rows});
        if more {
            result["NextToken"] = json!(token(
                db,
                ctx,
                "channels",
                json!({"after":rows.last().unwrap()["ChannelARN"],"filters":filters})
            )?);
        }
        return Ok(result);
    }
    let arn = input
        .get("ChannelARN")
        .or_else(|| input.get("ResourceARN"))
        .and_then(Value::as_str)
        .ok_or_else(|| invalid("ChannelARN is required"))?;
    let row: Option<(String, String)> = db
        .query_row(
            "SELECT document,tags FROM kinesis_channels WHERE arn=?1 AND account=?2 AND region=?3",
            params![arn, ctx.account, ctx.region],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let (raw, tags) =
        row.ok_or_else(|| Error::new("ResourceNotFoundException", "Channel does not exist"))?;
    let mut doc: Value = serde_json::from_str(&raw)?;
    let mut tags: Value = serde_json::from_str(&tags)?;
    match action {
        "DescribeChannel" => Ok(json!({"ChannelDescription":doc})),
        "DeleteChannel" => {
            doc["ChannelStatus"] = json!("DELETING");
            db.execute(
                "UPDATE kinesis_channels SET document=?2,ready=?3 WHERE arn=?1",
                params![arn, doc.to_string(), now() + 0.1],
            )?;
            Ok(json!({}))
        }
        "UpdateChannel" => {
            if !matches!(doc["ChannelStatus"].as_str(), Some("ACTIVE" | "FAILED")) {
                return Err(Error::new(
                    "ResourceInUseException",
                    "Channel is not active",
                ));
            }
            for field in input.as_object().unwrap().keys() {
                if !matches!(
                    field.as_str(),
                    "ChannelARN" | "S3DestinationConfiguration" | "LoggingConfiguration"
                ) {
                    return Err(Error::unsupported(&format!("Channel update {field}")));
                }
            }
            if let Some(dest) = input.get("S3DestinationConfiguration") {
                if dest
                    .as_object()
                    .is_none_or(|v| v.keys().any(|k| k != "DataFreshnessInSeconds"))
                {
                    return Err(invalid("Only channel freshness can be updated"));
                }
                doc["S3DestinationConfiguration"]["DataFreshnessInSeconds"] = json!(number(
                    dest,
                    "DataFreshnessInSeconds",
                    300,
                    1,
                    i32::MAX as u64
                )?);
            }
            if input.get("LoggingConfiguration").is_some() {
                doc["LoggingConfiguration"] = logging(
                    input.get("LoggingConfiguration"),
                    required(&doc, "ChannelName")?,
                    required(&doc, "ChannelId")?,
                )?;
            }
            doc["ChannelStatus"] = json!("UPDATING");
            doc.as_object_mut().unwrap().remove("ChannelStatusReason");
            db.execute(
                "UPDATE kinesis_channels SET document=?2,ready=?3,next_delivery=?3 WHERE arn=?1",
                params![arn, doc.to_string(), now() + 0.1],
            )?;
            Ok(json!({"ChannelDescription":doc}))
        }
        "ListTagsForResource" => Ok(
            json!({"Tags":tags.as_object().unwrap().iter().map(|(k,v)|json!({"Key":k,"Value":v})).collect::<Vec<_>>()}),
        ),
        "TagResource" | "UntagResource" => {
            if action == "TagResource" {
                tags.as_object_mut().unwrap().extend(
                    input["Tags"]
                        .as_object()
                        .ok_or_else(|| invalid("Tags must be a map"))?
                        .clone(),
                );
                validate_tags(tags.as_object().unwrap())?;
            } else {
                for key in input["TagKeys"]
                    .as_array()
                    .ok_or_else(|| invalid("TagKeys must be an array"))?
                {
                    tags.as_object_mut()
                        .unwrap()
                        .remove(key.as_str().ok_or_else(|| invalid("Invalid tag key"))?);
                }
            }
            db.execute(
                "UPDATE kinesis_channels SET tags=?2 WHERE arn=?1",
                params![arn, tags.to_string()],
            )?;
            Ok(json!({}))
        }
        _ => Err(Error::unsupported(action)),
    }
}

#[cfg(feature = "s3")]
#[derive(Default)]
struct Batch {
    count: usize,
    invalid: usize,
    bytes_in: usize,
    bytes_out: usize,
    oldest: Option<f64>,
    next: Option<f64>,
}

#[cfg(feature = "s3")]
fn publish(db: &Connection, ctx: &Context, doc: &Value, batch: &Batch) -> Result<(), Error> {
    let success = doc["ChannelStatus"] == "ACTIVE";
    let stream = required(&doc["StreamConfigurationList"][0], "StreamARN")?
        .rsplit('/').next().expect("stream name");
    let dimensions = json!([
        {"Name":"ChannelName","Value":doc["ChannelName"]},
        {"Name":"ChannelId","Value":doc["ChannelId"]},
        {"Name":"StreamName","Value":stream}
    ]);
    let timestamp = now();
    let oldest = if success { batch.next } else { batch.oldest };
    let failed = if success { batch.invalid } else { batch.count };
    let data: Vec<_> = [
        ("DataFreshness", "Seconds", oldest.map_or(0.0, |t| (timestamp - t).max(0.0))),
        ("BytesIn", "Bytes", batch.bytes_in as f64),
        ("BytesProcessed", "Bytes", batch.bytes_in as f64),
        ("BytesOut", "Bytes", if success { batch.bytes_out as f64 } else { 0.0 }),
        ("RecordCount", "Count", batch.count as f64),
        ("SuccessfulRecordCount", "Count", (batch.count - failed) as f64),
        ("FailedRecordCount", "Count", failed as f64),
        ("DeliverySuccess", "Count", if success && batch.count > batch.invalid { 1.0 } else { 0.0 }),
        ("DLQDeliverySuccess", "Count", if success { batch.invalid as f64 } else { 0.0 }),
    ].into_iter().map(|(name,unit,value)| json!({
        "MetricName":format!("DeliveryToS3.{name}"), "Dimensions":dimensions,
        "Unit":unit, "Value":value, "Timestamp":timestamp
    })).collect();
    crate::service_metrics::enqueue(db, ctx, &json!({"Namespace":"AWS/Kinesis","MetricData":data}))
}

#[cfg(feature = "s3")]
fn deliver(
    db: &Connection,
    ctx: &Context,
    arn: &str,
    doc: &Value,
    cursor: i64,
    batch: &mut Batch,
) -> Result<(), Error> {
    use base64::Engine;
    use std::io::Write;
    let stream = load(db, ctx, &doc["StreamConfigurationList"][0])?;
    if stream.kms_remote {
        return Err(Error::unsupported(
            "Channel reads of independently encrypted streams",
        ));
    }
    let mut stmt=db.prepare("SELECT seq,partition_key,data,arrival,kms_key,shard FROM kinesis_records WHERE stream=?1 AND seq>?2 AND arrival>=?3 ORDER BY seq LIMIT 1001")?;
    let rows = stmt.query_map(
        params![
            stream.id,
            cursor,
            now() - stream.doc["RetentionPeriodHours"].as_f64().unwrap_or(24.0) * 3600.0
        ],
        |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, Vec<u8>>(2)?,
                r.get::<_, f64>(3)?,
                r.get::<_, Option<String>>(4)?,
                r.get::<_, String>(5)?,
            ))
        },
    )?;
    let format = required(
        &doc["StreamConfigurationList"][0]["RecordConfiguration"],
        "RecordFormatType",
    )?;
    let mut body = vec![];
    let mut errors = vec![];
    let mut last = cursor;
    for row in rows {
        let (seq, partition, data, arrival, key, shard) = row?;
        if batch.count == 1000 || (batch.count > 0 && body.len() + errors.len() + data.len() > 5 * 1024 * 1024) {
            batch.next = Some(arrival);
            break;
        }
        batch.oldest.get_or_insert(arrival);
        batch.count += 1;
        let data = encryption::decrypt_prepared(
            db,
            ctx,
            required(&stream.doc, "StreamARN")?,
            &shard,
            seq,
            &partition,
            data,
            key.as_deref(),
            None,
        )?;
        batch.bytes_in += data.len();
        let valid = match format {
            "JSON" => serde_json::from_slice::<Value>(&data).is_ok(),
            "STRING" => std::str::from_utf8(&data).is_ok(),
            _ => true,
        };
        if valid {
            body.extend_from_slice(&data);
            if format != "BYTE_ARRAY" {
                body.push(b'\n');
            }
        } else {
            batch.invalid += 1;
            let record = json!({"errorCode":"InvalidRecord","errorMessage":format!("Record is not valid {format}"),"rawData":base64::engine::general_purpose::STANDARD.encode(&data),"arrivalTimestamp":arrival,"sequenceNumber":seq.to_string()});
            errors.extend_from_slice(record.to_string().as_bytes());
            errors.push(b'\n');
        }
        last = seq;
    }
    if batch.count == 0 {
        return Ok(());
    }
    let dest = &doc["S3DestinationConfiguration"];
    let id = required(doc, "ChannelId")?;
    if !errors.is_empty() {
        let dlq = &dest["DeadLetterQueueS3Configuration"];
        let key = format!(
            "{}{id}/{cursor}-{last}.json",
            dlq["ErrorOutputPrefix"].as_str().unwrap_or("errors/")
        );
        crate::s3::put_delivery_object(
            db,
            ctx,
            bucket(ctx, dlq)?,
            &key,
            &errors,
            None,
            None,
            None,
        )?;
    }
    if !body.is_empty() {
        let storage = &dest["StorageConfiguration"];
        let key = output_key(storage, required(doc, "ChannelName")?, id, required(&stream.doc, "StreamName")?)?;
        let body = match required(storage, "CompressionType")? {
            "GZIP" => {
                let mut encoder =
                    flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
                encoder
                    .write_all(&body)
                    .map_err(|e| Error::new("InternalFailure", e.to_string()))?;
                encoder.finish().map_err(|e| Error::new("InternalFailure", e.to_string()))?
            }
            "ZSTD" => zstd::stream::encode_all(body.as_slice(), 0)
                .map_err(|e| Error::new("InternalFailure", e.to_string()))?,
            _ => body,
        };
        batch.bytes_out = body.len();
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(
            "content-type",
            axum::http::HeaderValue::from_static("application/octet-stream"),
        );
        headers.insert(
            "x-amz-storage-class",
            axum::http::HeaderValue::from_str(
                storage["StorageClass"].as_str().unwrap_or("STANDARD"),
            )
            .map_err(|_| invalid("Invalid storage class"))?,
        );
        crate::s3::put_delivery_object_with_headers(
            db,
            ctx,
            bucket(ctx, storage)?,
            &key,
            &body,
            &headers,
            None,
        )?;
    }
    db.execute(
        "UPDATE kinesis_channels SET cursor=?2 WHERE arn=?1",
        params![arn, last],
    )?;
    Ok(())
}

#[cfg(feature = "s3")]
pub fn deliver_channels(store: &Store) -> Result<usize, Error> {
    let pending = {
        let db = store.lock()?;
        settle(&db)?;
        let mut stmt=db.prepare("SELECT arn FROM kinesis_channels WHERE next_delivery<=?1 AND json_extract(document,'$.ChannelStatus') IN ('ACTIVE','FAILED') ORDER BY next_delivery LIMIT 64")?;
        stmt.query_map([now()], |r| r.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?
    };
    let mut delivered = 0;
    for arn in pending {
        let mut db = store.lock()?;
        let row:Option<(String,String,String,i64)>=db.query_row("SELECT account,region,document,cursor FROM kinesis_channels WHERE arn=?1 AND next_delivery<=?2 AND json_extract(document,'$.ChannelStatus') IN ('ACTIVE','FAILED')",params![arn,now()],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
        let Some((account, region, raw, cursor)) = row else {
            continue;
        };
        let mut doc: Value = serde_json::from_str(&raw)?;
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let mut tx = db.transaction()?;
        // Keep the failure diagnostic when rolling back partial S3 writes.
        let mut batch = Batch::default();
        let delivery = tx.savepoint()?;
        let (delay, event) = match deliver(&delivery, &ctx, &arn, &doc, cursor, &mut batch) {
            Ok(()) => {
                delivery.commit()?;
                delivered += batch.count;
                doc["ChannelStatus"] = json!("ACTIVE");
                doc.as_object_mut().unwrap().remove("ChannelStatusReason");
                let delay = if batch.next.is_some() { 0.0 } else {
                    doc["S3DestinationConfiguration"]["DataFreshnessInSeconds"].as_f64().unwrap_or(300.0)
                };
                (delay, (batch.count > 0).then(|| json!({
                    "channelArn":arn, "status":"SUCCEEDED", "recordCount":batch.count,
                    "invalidRecordCount":batch.invalid
                })))
            }
            Err(error) => {
                drop(delivery);
                doc["ChannelStatus"] = json!("FAILED");
                doc["ChannelStatusReason"] = json!(format!("{}: {}", error.code, error.message));
                (1.0, Some(json!({
                    "channelArn":arn, "status":"FAILED","recordCount":batch.count,
                    "errorCode":error.code, "errorMessage":error.message
                })))
            }
        };
        tx.execute(
            "UPDATE kinesis_channels SET document=?2,next_delivery=?3 WHERE arn=?1",
            params![arn, doc.to_string(), now() + delay],
        )?;
        if batch.count > 0 {
            publish(&tx, &ctx, &doc, &batch)?;
        }
        #[cfg(any(feature = "logs", feature = "discovery"))]
        if let logs = &doc["LoggingConfiguration"]["CloudWatchLogs"]
            && logs["Enabled"] == true && let Some(event) = event
        {
            // Logging failures must not prevent data delivery or advance a failed batch.
            let log = tx.savepoint()?;
            match crate::native_logs::write(
                &log, &ctx, required(logs, "LogGroupName")?, required(logs, "LogStreamName")?,
                &[json!({"timestamp":(now() * 1000.0) as i64,"message":event.to_string()})],
                !cfg!(feature = "logs"),
            ) {
                Ok(()) => log.commit()?,
                Err(error) => tracing::warn!(%error, %arn, "Kinesis channel logging failed"),
            }
        }
        #[cfg(not(any(feature = "logs", feature = "discovery")))]
        let _ = event;
        tx.commit()?;
    }
    Ok(delivered)
}
