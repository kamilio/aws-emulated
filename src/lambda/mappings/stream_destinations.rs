//! Durable failure records for Kinesis event-source mappings.
use super::*;

pub(super) fn configuration(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    doc: &mut Value,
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
                return Err(Error::unsupported("Kinesis OnSuccess destinations"));
            }
            continue;
        }
        let Some(arn) = value.get("Destination") else {
            continue;
        };
        let arn = arn
            .as_str()
            .ok_or_else(|| invalid("Destination ARN must be a string"))?;
        if !arn.is_empty() {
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
        return events::validate_destination(db, ctx, arn);
    }
    let prefix = format!(
        "arn:{}:sns:{}:{}:",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let name = arn.strip_prefix(&prefix).ok_or_else(|| {
        Error::unsupported(
            "Stream failure destinations other than SQS or SNS in the function account and region",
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
    json!({"version":"1.0","timestamp":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis,true),"requestContext":{"requestId":uuid::Uuid::new_v4().to_string(),"functionArn":job.document["FunctionArn"],"condition":condition,"approximateInvokeCount":attempts},"KinesisBatchInfo":{"streamArn":job.document["EventSourceArn"],"shardId":shard,"startSequenceNumber":format!("{:056}",first.0),"endSequenceNumber":format!("{:056}",last.0),"approximateArrivalOfFirstRecord":timestamp(first.1),"approximateArrivalOfLastRecord":timestamp(last.1),"batchSize":records.len()}})
}
pub(super) fn save(
    db: &Connection,
    job: &Mapping,
    shard: &str,
    mut progress: Value,
    record: Value,
) -> Result<(), Error> {
    progress["record"] = record;
    progress["destination"] = job.document["DestinationConfig"]["OnFailure"]["Destination"].clone();
    db.execute(
        "UPDATE lambda_stream_shards SET discard=?3 WHERE mapping=?1 AND shard=?2",
        params![job.id, shard, progress.to_string()],
    )?;
    db.execute(
        "UPDATE lambda_mappings SET claimed=0,next_poll=?2 WHERE id=?1",
        params![job.id, now() + 0.1],
    )?;
    Ok(())
}
/// Delivery and checkpoint advancement share a transaction; a failed commit sends neither.
pub(super) fn finish(db: &Connection, job: &Mapping) -> Result<bool, Error> {
    let row:Option<(String,String)>=db.query_row("SELECT shard,discard FROM lambda_stream_shards WHERE mapping=?1 AND discard IS NOT NULL ORDER BY shard LIMIT 1",[&job.id],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let Some((shard, document)) = row else {
        return Ok(false);
    };
    let document: Value = serde_json::from_str(&document)?;
    let arn = required(&document, "destination")?;
    db.execute_batch("SAVEPOINT stream_destination")?;
    let result = send(db, job, arn, &document["record"]);
    let mut status = required(&document, "result")?.to_owned();
    if let Err(error) = result {
        db.execute_batch("ROLLBACK TO stream_destination")?;
        if error.status.is_server_error() {
            return Err(error);
        }
        tracing::error!(mapping=%job.id,destination=%arn,%error,"Stream failure destination delivery failed");
        status = format!(
            "PROBLEM: Failure destination delivery failed: {}",
            error.message
        );
    }
    db.execute_batch("RELEASE stream_destination")?;
    db.execute("UPDATE lambda_stream_shards SET checkpoint=max(checkpoint,?3),batch_end=?4,pending=?5,failures=?6,window_started=NULL,discard=NULL,next_poll=?7 WHERE mapping=?1 AND shard=?2",params![job.id,shard,document["checkpoint"].as_i64(),document["end"].as_i64(),document["pending"].to_string(),document["failures"].as_i64(),now()+0.1])?;
    db.execute("UPDATE lambda_mappings SET claimed=0,next_poll=?2,document=json_set(document,'$.LastProcessingResult',?3) WHERE id=?1",params![job.id,now()+0.1,status])?;
    Ok(true)
}
fn send(_db: &Connection, _job: &Mapping, arn: &str, _record: &Value) -> Result<(), Error> {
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
            )?;
            Ok(())
        }
        _ => Err(Error::unsupported("Stream destination service is disabled")),
    }
}
