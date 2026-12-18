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
    if logs["Enabled"] == true {
        return Err(Error::unsupported("Kinesis channel CloudWatch logging"));
    }
    Ok(
        json!({"CloudWatchLogs":{"Enabled":false,"LogGroupName":logs.get("LogGroupName").cloned().unwrap_or(json!(format!("/aws/kinesis/{name}/{id}"))),"LogStreamName":logs.get("LogStreamName").cloned().unwrap_or(json!("DestinationDelivery"))}}),
    )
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
    if storage.get("OutputKeyTemplate").is_some() {
        return Err(Error::unsupported(
            "Kinesis channel OutputKeyTemplate interpolation",
        ));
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
fn deliver(
    db: &Connection,
    ctx: &Context,
    arn: &str,
    doc: &Value,
    cursor: i64,
) -> Result<(usize, bool), Error> {
    use base64::Engine;
    use std::io::Write;
    let stream = load(db, ctx, &doc["StreamConfigurationList"][0])?;
    if stream.kms_remote {
        return Err(Error::unsupported(
            "Channel reads of independently encrypted streams",
        ));
    }
    let mut stmt=db.prepare("SELECT seq,partition_key,data,arrival,kms_key,shard FROM kinesis_records WHERE stream=?1 AND seq>?2 AND arrival>=?3 ORDER BY seq LIMIT 1000")?;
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
    let mut count = 0;
    let mut full = false;
    for row in rows {
        let (seq, partition, data, arrival, key, shard) = row?;
        if count > 0 && body.len() + errors.len() + data.len() > 5 * 1024 * 1024 {
            full = true;
            break;
        }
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
            let record = json!({"errorCode":"InvalidRecord","errorMessage":format!("Record is not valid {format}"),"rawData":base64::engine::general_purpose::STANDARD.encode(&data),"arrivalTimestamp":arrival,"sequenceNumber":seq.to_string()});
            errors.extend_from_slice(record.to_string().as_bytes());
            errors.push(b'\n');
        }
        last = seq;
        count += 1;
    }
    if count == 0 {
        return Ok((0, false));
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
        let compression = required(storage, "CompressionType")?;
        let (body, suffix) = match compression {
            "GZIP" => {
                let mut encoder =
                    flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
                encoder
                    .write_all(&body)
                    .map_err(|e| Error::new("InternalFailure", e.to_string()))?;
                (
                    encoder
                        .finish()
                        .map_err(|e| Error::new("InternalFailure", e.to_string()))?,
                    ".gz",
                )
            }
            "ZSTD" => (
                zstd::stream::encode_all(body.as_slice(), 0)
                    .map_err(|e| Error::new("InternalFailure", e.to_string()))?,
                ".zst",
            ),
            _ => (body, ""),
        };
        let key = format!("{id}/{cursor}-{last}{suffix}");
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
    Ok((count, full || count == 1000))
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
        let tx = db.transaction()?;
        let outcome = deliver(&tx, &ctx, &arn, &doc, cursor);
        let delay = match outcome {
            Ok((count, more)) => {
                tx.commit()?;
                delivered += count;
                doc["ChannelStatus"] = json!("ACTIVE");
                doc.as_object_mut().unwrap().remove("ChannelStatusReason");
                if more {
                    0.0
                } else {
                    doc["S3DestinationConfiguration"]["DataFreshnessInSeconds"]
                        .as_f64()
                        .unwrap_or(300.0)
                }
            }
            Err(error) => {
                drop(tx);
                doc["ChannelStatus"] = json!("FAILED");
                doc["ChannelStatusReason"] = json!(format!("{}: {}", error.code, error.message));
                1.0
            }
        };
        db.execute(
            "UPDATE kinesis_channels SET document=?2,next_delivery=?3 WHERE arn=?1",
            params![arn, doc.to_string(), now() + delay],
        )?;
    }
    Ok(delivered)
}
