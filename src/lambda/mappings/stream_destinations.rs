//! Durable failure records for stream event-source mappings.
use super::*;
#[cfg(feature = "discovery")]
pub(super) mod discovered;

pub(super) fn configuration(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    doc: &mut Value,
    observed: Option<&Value>,
) -> Result<(), Error> {
    let Some(destinations) = input.get("DestinationConfig") else {
        return Ok(());
    };
    let destinations = destinations
        .as_object()
        .ok_or_else(|| invalid("DestinationConfig must be an object"))?;
    for (kind, value) in destinations {
        if !matches!(kind.as_str(), "OnSuccess" | "OnFailure") {
            return Err(invalid("Invalid destination type"));
        }
        let value = value
            .as_object()
            .ok_or_else(|| invalid("Destination must be an object"))?;
        if kind == "OnSuccess" {
            if !value.is_empty() {
                return Err(Error::unsupported("Stream OnSuccess destinations"));
            }
            continue;
        }
        let Some(arn) = value.get("Destination") else {
            continue;
        };
        let arn = arn
            .as_str()
            .ok_or_else(|| invalid("Destination ARN must be a string"))?;
        let kafka_topic = arn.starts_with("kafka://")
            && doc["EventSourceArn"]
                .as_str()
                .is_some_and(|v| v.contains(":kafka:"));
        if !kafka_topic && !arn.is_empty() && !observed.is_some_and(|v| v["Destination"] == arn) {
            validate(db, ctx, arn)?;
        }
        if doc.get("DestinationConfig").is_none() {
            doc["DestinationConfig"] = json!({"OnFailure":{}});
        }
        doc["DestinationConfig"]["OnFailure"] = if arn.is_empty() {
            json!({})
        } else {
            json!({"Destination":arn})
        };
    }
    Ok(())
}
fn validate(db: &Connection, ctx: &Context, arn: &str) -> Result<(), Error> {
    if arn.contains(":sqs:") {
        if !arn.starts_with(&format!(
            "arn:{}:sqs:{}:{}:",
            ctx.partition(),
            ctx.region,
            ctx.account
        )) {
            return Err(Error::unsupported(
                "Stream SQS destinations outside the function account and region",
            ));
        }
        return destinations::validate(db, ctx, arn);
    }
    if let Some(_bucket) = arn.strip_prefix(&format!("arn:{}:s3:::", ctx.partition())) {
        #[cfg(feature = "s3")]
        {
            crate::s3::destination_bucket(db, ctx, _bucket).map_err(|error| {
                if error.status.is_client_error() {
                    invalid(&error.message)
                } else {
                    error
                }
            })?;
            return Ok(());
        }
        #[cfg(not(feature = "s3"))]
        return Err(Error::unsupported(
            "Lambda S3 destinations require the s3 feature",
        ));
    }
    let prefix = format!(
        "arn:{}:sns:{}:{}:",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let name = arn.strip_prefix(&prefix).ok_or_else(|| {
        Error::unsupported(
            "Stream failure destinations other than SQS, SNS or S3 in the function account and region",
        )
    })?;
    if name.ends_with(".fifo") {
        return Err(invalid("Stream destinations cannot be FIFO topics"));
    }
    #[cfg(feature = "sns")]
    {
        let exists: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM sns_topics WHERE arn=?1)",
            [arn],
            |r| r.get(0),
        )?;
        if !exists {
            return Err(invalid("Destination topic does not exist"));
        }
        Ok(())
    }
    #[cfg(not(feature = "sns"))]
    Err(Error::unsupported(
        "Lambda SNS destinations require the sns feature",
    ))
}
pub(super) fn configured(job: &Mapping) -> bool {
    job.document["DestinationConfig"]["OnFailure"]["Destination"]
        .as_str()
        .is_some_and(|v| !v.is_empty())
}
pub(super) fn is_s3(job: &Mapping) -> bool {
    job.document["DestinationConfig"]["OnFailure"]["Destination"]
        .as_str()
        .is_some_and(|v| v.split(':').nth(2) == Some("s3"))
}
pub(super) fn record(
    job: &Mapping,
    shard: &str,
    records: &[(i64, f64)],
    condition: &str,
    attempts: i64,
) -> Value {
    let first = records.first().expect("discarded records");
    let last = records.last().expect("discarded records");
    let timestamp = |time: f64| {
        chrono::DateTime::from_timestamp_millis((time * 1000.0) as i64)
            .expect("record timestamp")
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
    };
    let dynamodb = job.document["EventSourceArn"]
        .as_str()
        .is_some_and(|v| v.contains(":dynamodb:"));
    let batch_info = if dynamodb {
        "DDBStreamBatchInfo"
    } else {
        "KinesisBatchInfo"
    };
    let width = if dynamodb { 21 } else { 56 };
    json!({"version":"1.0","timestamp":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis,true),"requestContext":{"requestId":uuid::Uuid::new_v4().to_string(),"functionArn":job.document["FunctionArn"],"condition":condition,"approximateInvokeCount":attempts},(batch_info):{"streamArn":job.document["EventSourceArn"].as_str().unwrap_or_default().split("/consumer/").next().unwrap_or_default(),"shardId":shard,"startSequenceNumber":format!("{:0width$}",first.0),"endSequenceNumber":format!("{:0width$}",last.0),"approximateArrivalOfFirstRecord":timestamp(first.1),"approximateArrivalOfLastRecord":timestamp(last.1),"batchSize":records.len()}})
}
pub(super) fn save(
    db: &Connection,
    job: &Mapping,
    shard: &str,
    mut progress: Value,
    record: Value,
) -> Result<(), Error> {
    if event_counts(&job.document) {
        let info = record
            .get("KafkaBatchInfo")
            .or_else(|| record.get("KinesisBatchInfo"))
            .unwrap_or(&record["DDBStreamBatchInfo"]);
        progress["eventCount"] = info["batchSize"].clone();
    }
    if metric_enabled(&job.document, "ErrorCount") {
        progress["errorCount"] = json!(true);
    }
    progress["record"] = record;
    progress["remote"] = json!(job.stream_destination_remote);
    if is_s3(job) {
        let at = chrono::Utc::now();
        progress["key"] = json!(format!(
            "aws/lambda/{}/{}/{}/{}-{}",
            job.id,
            shard,
            at.format("%Y/%m/%d"),
            at.format("%Y-%m-%dT%H.%M.%S"),
            uuid::Uuid::new_v4()
        ));
    }
    progress["destination"] = job.document["DestinationConfig"]["OnFailure"]["Destination"].clone();
    let kafka = job.document["EventSourceArn"]
        .as_str()
        .is_some_and(|arn| arn.contains(":kafka:"));
    db.execute(
        if kafka {
            "UPDATE lambda_kafka_partitions SET discard=?3 WHERE mapping=?1 AND partition=?2"
        } else {
            "UPDATE lambda_stream_shards SET discard=?3 WHERE mapping=?1 AND shard=?2"
        },
        params![job.id, shard, progress.to_string()],
    )?;
    if !kafka {
        db.execute(
            "UPDATE lambda_mappings SET claimed=0,next_poll=?2 WHERE id=?1",
            params![job.id, now() + 0.1],
        )?;
    }
    Ok(())
}
pub(super) fn saved_delivery(
    db: &Connection,
    job: &Mapping,
) -> Result<Option<(String, String)>, Error> {
    let sql = if job.document["EventSourceArn"]
        .as_str()
        .is_some_and(|arn| arn.contains(":kafka:"))
    {
        "SELECT CAST(partition AS TEXT),discard FROM lambda_kafka_partitions WHERE mapping=?1 AND discard IS NOT NULL ORDER BY partition LIMIT 1"
    } else {
        "SELECT shard,discard FROM lambda_stream_shards WHERE mapping=?1 AND discard IS NOT NULL ORDER BY shard LIMIT 1"
    };
    Ok(db
        .query_row(sql, [&job.id], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?)
}

/// Delivery and checkpoint advancement share a transaction; a failed commit sends neither.
pub(super) fn finish(db: &Connection, job: &Mapping) -> Result<bool, Error> {
    let Some((shard, document)) = saved_delivery(db, job)? else {
        return Ok(false);
    };
    let document: Value = serde_json::from_str(&document)?;
    if document["remote"] == true {
        return Err(Error::new(
            "ServiceDisabled",
            "Independent failure destination requires discovery",
        ));
    }
    let arn = required(&document, "destination")?;
    db.execute_batch("SAVEPOINT stream_destination")?;
    let result = send(db, job, arn, &document["record"], &document["key"]);
    complete(db, job, &shard, &document, result)
}

fn complete(
    db: &Connection,
    job: &Mapping,
    shard: &str,
    document: &Value,
    result: Result<(), Error>,
) -> Result<bool, Error> {
    let arn = required(document, "destination")?;
    let delivered = result.is_ok();
    let mut status = required(document, "result")?.to_owned();
    if let Err(error) = result {
        db.execute_batch("ROLLBACK TO stream_destination")?;
        if error.status.is_server_error()
            || matches!(error.code.as_str(), "ServiceDisabled" | "OperationAborted")
        {
            return Err(error);
        }
        tracing::error!(mapping=%job.id,destination=%arn,%error,"Stream failure destination delivery failed");
        status = format!(
            "PROBLEM: Failure destination delivery failed: {}",
            error.message
        );
    }
    db.execute_batch("RELEASE stream_destination")?;
    advance(db, job, shard, document, &status, delivered)?;
    Ok(true)
}
pub(super) fn advance(
    db: &Connection,
    job: &Mapping,
    shard: &str,
    document: &Value,
    status: &str,
    delivered: bool,
) -> Result<(), Error> {
    if !delivered && document["errorCount"] == true {
        metric(
            db,
            &job.ctx,
            &job.id,
            "OnFailureDestinationDeliveryErrorCount",
            1,
        )?;
    }
    if let Some(count) = document["eventCount"].as_u64() {
        let name = if delivered {
            "OnFailureDestinationDeliveredEventCount"
        } else {
            metric(db, &job.ctx, &job.id, "DestinationDeliveryFailures", 1)?;
            "DroppedEventCount"
        };
        metric(db, &job.ctx, &job.id, name, count as usize)?;
    }
    if job.document["EventSourceArn"]
        .as_str()
        .is_some_and(|arn| arn.contains(":kafka:"))
    {
        db.execute("UPDATE lambda_kafka_partitions SET discard=NULL,next_poll=?3 WHERE mapping=?1 AND partition=?2", params![job.id, shard, now()+0.1])?;
    } else {
        db.execute("UPDATE lambda_stream_shards SET checkpoint=max(checkpoint,?3),batch_end=?4,pending=?5,failures=?6,window_started=NULL,discard=NULL,next_poll=?7 WHERE mapping=?1 AND shard=?2",params![job.id,shard,document["checkpoint"].as_i64(),document["end"].as_i64(),document["pending"].to_string(),document["failures"].as_i64(),now()+0.1])?;
    }
    db.execute("UPDATE lambda_mappings SET claimed=0,next_poll=?2,document=json_set(document,'$.LastProcessingResult',?3) WHERE id=?1",params![job.id,now()+0.1,status])?;
    Ok(())
}
fn send(
    _db: &Connection,
    _job: &Mapping,
    arn: &str,
    _record: &Value,
    _key: &Value,
) -> Result<(), Error> {
    match arn.split(':').nth(2) {
        #[cfg(feature = "sqs")]
        Some("sqs") => {
            crate::sqs::send_to_arn(_db, arn, &json!({"MessageBody":_record.to_string()}))?;
            Ok(())
        }
        #[cfg(feature = "sns")]
        Some("sns") => {
            crate::sns::publish(
                _db,
                &_job.ctx,
                &json!({"TopicArn":arn,"Message":_record.to_string()}),
                0,
            )?;
            Ok(())
        }
        #[cfg(feature = "s3")]
        Some("s3") => {
            let bucket = arn
                .strip_prefix(&format!("arn:{}:s3:::", _job.ctx.partition()))
                .ok_or_else(|| invalid("Invalid S3 destination ARN"))?;
            let key = _key
                .as_str()
                .ok_or_else(|| Error::internal("Missing S3 failure object key"))?;
            crate::s3::put_lambda_failure(
                _db,
                &_job.ctx,
                bucket,
                key,
                _record.to_string().as_bytes(),
                None,
            )?;
            Ok(())
        }
        _ => Err(Error::unsupported("Stream destination service is disabled")),
    }
}

pub(super) fn bind(
    db: &Connection,
    id: &str,
    input: &Value,
    observed: Option<&Value>,
) -> Result<(), Error> {
    if let Some(arn) = input["DestinationConfig"]["OnFailure"].get("Destination") {
        db.execute(
            "UPDATE lambda_kafka_sources SET remote_destination=?2 WHERE mapping=?1",
            params![id, observed.is_some_and(|v| &v["Destination"] == arn)],
        )?;
        db.execute(
            "UPDATE lambda_stream_sources SET remote_destination=?2 WHERE mapping=?1",
            params![id, observed.is_some_and(|v| &v["Destination"] == arn)],
        )?;
    }
    Ok(())
}
