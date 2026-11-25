//! Kinesis shard checkpoints and real Lambda batch execution.
use super::stream_destinations as destinations;
use super::*;

fn source(db: &Connection, ctx: &Context, arn: &str) -> Result<(i64, Value), Error> {
    let prefix = format!(
        "arn:{}:kinesis:{}:{}:stream/",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let name = arn
        .strip_prefix(&prefix)
        .ok_or_else(|| invalid("Kinesis source must belong to the function account and region"))?;
    let row: Option<(i64, String)> = db
        .query_row(
            "SELECT id,document FROM kinesis_streams WHERE account=?1 AND region=?2 AND name=?3",
            params![ctx.account, ctx.region, name],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let (id, doc) = row.ok_or_else(|| invalid("Source stream does not exist"))?;
    Ok((id, serde_json::from_str(&doc)?))
}
pub(super) fn configuration(
    db: &Connection,
    ctx: &Context,
    id: &str,
    input: &Value,
    previous: Option<&Value>,
) -> Result<(Value, String, String), Error> {
    for key in [
        "Topics",
        "Queues",
        "SelfManagedEventSource",
        "AmazonManagedKafkaEventSourceConfig",
        "SelfManagedKafkaEventSourceConfig",
        "DocumentDBEventSourceConfig",
        "ProvisionedPollerConfig",
        "LoggingConfig",
        "ScalingConfig",
    ] {
        if input.get(key).is_some() {
            return Err(Error::unsupported(&format!(
                "Kinesis event-source mapping {key}"
            )));
        }
    }
    for (key, field) in [
        ("FilterCriteria", "Filters"),
        ("MetricsConfig", "Metrics"),
        ("SourceAccessConfigurations", ""),
    ] {
        if let Some(value) = input.get(key) {
            let value = if field.is_empty() {
                value
            } else {
                &value[field]
            };
            if !value.is_null() && value.as_array().is_none_or(|v| !v.is_empty()) {
                return Err(Error::unsupported(&format!(
                    "Kinesis event-source mapping {key}"
                )));
            }
        }
    }
    if input.get("KMSKeyArn").is_some_and(|v| v != "") {
        return Err(Error::unsupported("Event-source filter encryption"));
    }
    let mut doc=previous.cloned().unwrap_or_else(||json!({"UUID":id,"EventSourceMappingArn":format!("arn:{}:lambda:{}:{}:event-source-mapping:{id}",ctx.partition(),ctx.region,ctx.account),"BatchSize":100,"MaximumBatchingWindowInSeconds":0,"State":"Enabled","StateTransitionReason":"USER_INITIATED","LastProcessingResult":"OK","FunctionResponseTypes":[],"ParallelizationFactor":1,"MaximumRetryAttempts":-1,"MaximumRecordAgeInSeconds":-1,"BisectBatchOnFunctionError":false,"TumblingWindowInSeconds":0}));
    for key in [
        "EventSourceArn",
        "BatchSize",
        "MaximumBatchingWindowInSeconds",
        "FunctionResponseTypes",
        "ParallelizationFactor",
        "MaximumRetryAttempts",
        "MaximumRecordAgeInSeconds",
        "BisectBatchOnFunctionError",
        "TumblingWindowInSeconds",
    ] {
        if let Some(value) = input.get(key) {
            doc[key] = value.clone();
        }
    }
    destinations::configuration(db, ctx, input, &mut doc)?;
    if previous.is_none() {
        let position = required(input, "StartingPosition")?;
        if !matches!(position, "TRIM_HORIZON" | "LATEST" | "AT_TIMESTAMP") {
            return Err(invalid("Invalid StartingPosition"));
        }
        doc["StartingPosition"] = json!(position);
        if position == "AT_TIMESTAMP" {
            let timestamp = input["StartingPositionTimestamp"]
                .as_f64()
                .filter(|v| v.is_finite() && *v >= 0.0 && *v <= now())
                .ok_or_else(|| invalid("StartingPositionTimestamp must not be in the future"))?;
            doc["StartingPositionTimestamp"] = json!(timestamp);
        } else if input.get("StartingPositionTimestamp").is_some() {
            return Err(invalid("StartingPositionTimestamp requires AT_TIMESTAMP"));
        }
    } else if input.get("StartingPosition").is_some()
        || input.get("StartingPositionTimestamp").is_some()
    {
        return Err(invalid("Starting position cannot be updated"));
    }
    for (key, expected) in [
        ("ParallelizationFactor", json!(1)),
        ("TumblingWindowInSeconds", json!(0)),
    ] {
        if doc[key] != expected {
            return Err(Error::unsupported(&format!(
                "Kinesis event-source mapping {key}"
            )));
        }
    }
    if !doc["BisectBatchOnFunctionError"].is_boolean() {
        return Err(invalid("BisectBatchOnFunctionError must be a boolean"));
    }
    if !doc["MaximumRetryAttempts"]
        .as_i64()
        .is_some_and(|v| (-1..=10000).contains(&v))
    {
        return Err(invalid("MaximumRetryAttempts must be between -1 and 10000"));
    }
    if !doc["MaximumRecordAgeInSeconds"]
        .as_i64()
        .is_some_and(|v| v == -1 || (60..=604800).contains(&v))
    {
        return Err(invalid(
            "MaximumRecordAgeInSeconds must be -1 or between 60 and 604800",
        ));
    }
    if !doc["BatchSize"]
        .as_u64()
        .is_some_and(|v| (1..=10000).contains(&v))
    {
        return Err(invalid("Kinesis BatchSize must be between 1 and 10000"));
    }
    if !doc["MaximumBatchingWindowInSeconds"]
        .as_u64()
        .is_some_and(|v| v <= 300)
    {
        return Err(invalid(
            "Batching window must be between zero and 300 seconds",
        ));
    }
    if doc["FunctionResponseTypes"]
        .as_array()
        .is_none_or(|v| v.len() > 1 || v.iter().any(|v| v != "ReportBatchItemFailures"))
    {
        return Err(invalid("Invalid FunctionResponseTypes"));
    }
    if let Some(enabled) = input.get("Enabled") {
        doc["State"] = json!(if enabled
            .as_bool()
            .ok_or_else(|| invalid("Enabled must be a boolean"))?
        {
            "Enabled"
        } else {
            "Disabled"
        });
    }
    source(db, ctx, required(&doc, "EventSourceArn")?)?;
    let target = input["FunctionName"]
        .as_str()
        .or_else(|| previous.and_then(|v| v["FunctionArn"].as_str()))
        .ok_or_else(|| invalid("FunctionName is required"))?;
    let (name, version) = resolve(ctx, target, None)?;
    let (function, _, _) = load(db, ctx, &name, &version, false)?;
    doc["FunctionArn"] = function["FunctionArn"].clone();
    doc["LastModified"] = json!(now());
    doc["StateTransitionReason"] = json!("USER_INITIATED");
    Ok((doc, name, version))
}
pub(super) fn initialize(
    db: &Connection,
    ctx: &Context,
    id: &str,
    doc: &Value,
) -> Result<(), Error> {
    let (stream, _) = source(db, ctx, required(doc, "EventSourceArn")?)?;
    db.execute(
        "INSERT INTO lambda_stream_sources(mapping,stream) VALUES(?1,?2)",
        params![id, stream],
    )?;
    let mut stmt =
        db.prepare("SELECT shard,closed IS NOT NULL FROM kinesis_shards WHERE stream=?1")?;
    let shards = stmt
        .query_map([stream], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    for (shard, closed) in shards {
        let checkpoint=match required(doc,"StartingPosition")? {
            "LATEST"=>db.query_row("SELECT COALESCE(max(seq),0) FROM kinesis_records WHERE stream=?1 AND shard=?2",params![stream,shard],|r|r.get::<_,i64>(0))?,
            "AT_TIMESTAMP"=>db.query_row("SELECT COALESCE(max(seq),0) FROM kinesis_records WHERE stream=?1 AND shard=?2 AND arrival<?3",params![stream,shard,doc["StartingPositionTimestamp"].as_f64()],|r|r.get::<_,i64>(0))?,
            _=>0,
        };
        db.execute(
            "INSERT INTO lambda_stream_shards(mapping,shard,checkpoint,done) VALUES(?1,?2,?3,?4)",
            params![
                id,
                shard,
                checkpoint,
                closed && doc["StartingPosition"] == "LATEST"
            ],
        )?;
    }
    Ok(())
}
fn sequence(value: i64) -> String {
    format!("{value:056}")
}
fn record(
    seq: i64,
    key: String,
    data: Vec<u8>,
    arrival: f64,
    shard: &str,
    job: &Mapping,
    role: &Value,
) -> Value {
    json!({"kinesis":{"kinesisSchemaVersion":"1.0","partitionKey":key,"sequenceNumber":sequence(seq),"data":base64::engine::general_purpose::STANDARD.encode(data),"approximateArrivalTimestamp":arrival},"eventSource":"aws:kinesis","eventVersion":"1.0","eventID":format!("{shard}:{}",sequence(seq)),"eventName":"aws:kinesis:record","invokeIdentityArn":role,"awsRegion":job.ctx.region,"eventSourceARN":job.document["EventSourceArn"]})
}
fn expired_payload(
    db: &Connection,
    job: &Mapping,
    stream: i64,
    shard: &str,
    expired: &[(i64, f64)],
) -> Result<(usize, String), Error> {
    let version = match aliases::version(db, &job.ctx, &job.name, &job.version, false) {
        Ok(version) => version,
        Err(error) if error.code == "ResourceNotFoundException" => job.version.clone(),
        Err(error) => return Err(error),
    };
    let role:Option<String>=db.query_row("SELECT json_extract(configuration,'$.Role') FROM lambda_functions WHERE account=?1 AND region=?2 AND name=?3 AND version=?4",params![job.ctx.account,job.ctx.region,job.name,version],|r|r.get(0)).optional()?;
    let role = json!(role);
    let mut stmt=db.prepare("SELECT seq,partition_key,data,arrival FROM kinesis_records WHERE stream=?1 AND shard=?2 AND seq>=?3 AND seq<=?4 ORDER BY seq")?;
    let mut rows = stmt.query(params![
        stream,
        shard,
        expired.first().expect("expired records").0,
        expired.last().expect("expired records").0
    ])?;
    let mut records = Vec::new();
    let mut size = 14;
    while let Some(row) = rows.next()? {
        let value = record(
            row.get(0)?,
            row.get(1)?,
            row.get(2)?,
            row.get(3)?,
            shard,
            job,
            &role,
        );
        size += serde_json::to_vec(&value)?.len() + 1;
        // Even a single record too large for invocation can be retained in S3.
        if size > 6 * 1024 * 1024 && !records.is_empty() {
            break;
        }
        records.push(value);
    }
    Ok((records.len(), json!({"Records":records}).to_string()))
}
fn acknowledged(
    records: &[(i64, Value)],
    body: &[u8],
    enabled: bool,
    failed: bool,
    previous: i64,
) -> i64 {
    if failed {
        return previous;
    }
    let end = records.last().expect("nonempty batch").0;
    if !enabled || body.is_empty() {
        return end;
    }
    let Ok(value) = serde_json::from_slice::<Value>(body) else {
        return previous;
    };
    let Some(failures) = value.get("batchItemFailures").filter(|v| !v.is_null()) else {
        return end;
    };
    let Some(failures) = failures.as_array() else {
        return previous;
    };
    let mut first = records.len();
    for item in failures {
        let Some(id) = item["itemIdentifier"].as_str() else {
            return previous;
        };
        let Some(index) = records.iter().position(|(seq, _)| sequence(*seq) == id) else {
            return previous;
        };
        first = first.min(index);
    }
    if first == 0 {
        previous
    } else {
        records[first - 1].0
    }
}
pub(super) async fn run(job: &Mapping, store: &Store, runtimes: &Runtimes) -> Result<(), Error> {
    let source = required(&job.document, "EventSourceArn")?;
    let (shard, checkpoint, failures, mut pending, records, function, code) = {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let revision: Option<i64> = tx
            .query_row(
                "SELECT revision FROM lambda_mappings WHERE id=?1",
                [&job.id],
                |r| r.get(0),
            )
            .optional()?;
        if revision != Some(job.revision) {
            tx.execute(
                "UPDATE lambda_mappings SET claimed=0 WHERE id=?1",
                [&job.id],
            )?;
            tx.commit()?;
            return Ok(());
        }
        if destinations::finish(&tx, job)? {
            tx.commit()?;
            return Ok(());
        }
        let stream: i64 = tx.query_row(
            "SELECT stream FROM lambda_stream_sources WHERE mapping=?1",
            [&job.id],
            |r| r.get(0),
        )?;
        let (current, description) = self::source(&tx, &job.ctx, source)?;
        if current != stream {
            return Err(invalid(
                "Source stream was replaced; recreate the event-source mapping",
            ));
        }
        let cutoff = now() - description["RetentionPeriodHours"].as_f64().unwrap_or(24.0) * 3600.0;
        tx.execute(
            "DELETE FROM kinesis_records WHERE stream=?1 AND arrival<?2",
            params![stream, cutoff],
        )?;
        tx.execute("INSERT OR IGNORE INTO lambda_stream_shards(mapping,shard) SELECT ?1,shard FROM kinesis_shards WHERE stream=?2",params![job.id,stream])?;
        let mut stmt=tx.prepare("SELECT p.shard,p.checkpoint,p.window_started,p.batch_end,s.document,s.closed IS NOT NULL FROM lambda_stream_shards p JOIN kinesis_shards s ON s.stream=?2 AND s.shard=p.shard WHERE p.mapping=?1 AND p.done=0 AND p.next_poll<=?3 ORDER BY p.next_poll,p.shard")?;
        let candidates = stmt
            .query_map(params![job.id, stream, now()], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, Option<f64>>(2)?,
                    r.get::<_, Option<i64>>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, bool>(5)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        drop(stmt);
        let mut selected = None;
        for candidate in candidates {
            let doc: Value = serde_json::from_str(&candidate.4)?;
            let mut blocked = false;
            for key in ["ParentShardId", "AdjacentParentShardId"] {
                if let Some(parent) = doc[key].as_str() {
                    let done:bool=tx.query_row("SELECT COALESCE((SELECT done FROM lambda_stream_shards WHERE mapping=?1 AND shard=?2),0)",params![job.id,parent],|r|r.get(0))?;
                    if !done {
                        blocked = true;
                        break;
                    }
                }
            }
            if !blocked {
                selected = Some(candidate);
                break;
            }
        }
        let Some((shard, checkpoint, window, batch_end, _, closed)) = selected else {
            tx.execute(
                "UPDATE lambda_mappings SET claimed=0,next_poll=?2 WHERE id=?1",
                params![job.id, now() + 0.2],
            )?;
            tx.commit()?;
            return Ok(());
        };
        let (failures, pending): (i64, String) = tx.query_row(
            "SELECT failures,pending FROM lambda_stream_shards WHERE mapping=?1 AND shard=?2",
            params![job.id, shard],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        let mut pending: Vec<i64> = serde_json::from_str(&pending)?;
        let has_data:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM kinesis_records WHERE stream=?1 AND shard=?2 AND seq>?3 AND (?4 IS NULL OR seq<=?4))",params![stream,shard,checkpoint,batch_end],|r|r.get(0))?;
        if !has_data {
            let checkpoint = batch_end.unwrap_or(checkpoint).max(checkpoint);
            let remaining:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM kinesis_records WHERE stream=?1 AND shard=?2 AND seq>?3)",params![stream,shard,checkpoint],|r|r.get(0))?;
            if !remaining {
                pending.clear();
            }
            let end = pending.pop();
            tx.execute("UPDATE lambda_stream_shards SET checkpoint=?3,done=?4,window_started=NULL,batch_end=?6,failures=0,next_poll=?5,pending=?7 WHERE mapping=?1 AND shard=?2",params![job.id,shard,checkpoint,closed&&!remaining,now()+0.2,end,serde_json::to_string(&pending)?])?;
            tx.execute(
                "UPDATE lambda_mappings SET claimed=0,next_poll=?2 WHERE id=?1",
                params![job.id, now() + 0.1],
            )?;
            tx.commit()?;
            return Ok(());
        }
        let batch = job.document["BatchSize"].as_i64().expect("batch size");
        let age = job.document["MaximumRecordAgeInSeconds"]
            .as_i64()
            .unwrap_or(-1);
        let cutoff = now() - age as f64;
        if age >= 0 {
            let mut stmt = tx.prepare("SELECT seq,arrival FROM kinesis_records WHERE stream=?1 AND shard=?2 AND seq>?3 AND (?4 IS NULL OR seq<=?4) ORDER BY seq LIMIT ?5")?;
            let rows = stmt
                .query_map(params![stream, shard, checkpoint, batch_end, batch], |r| {
                    Ok((r.get::<_, i64>(0)?, r.get::<_, f64>(1)?))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            drop(stmt);
            let mut expired = &rows[..rows
                .iter()
                .take_while(|(_, arrival)| *arrival < cutoff)
                .count()];
            let payload = if !expired.is_empty() && destinations::is_s3(job) {
                let (count, payload) = expired_payload(&tx, job, stream, &shard, expired)?;
                expired = &expired[..count];
                Some(payload)
            } else {
                None
            };
            if let Some((last, _)) = expired.last() {
                let finished = batch_end.is_none_or(|end| end <= *last);
                let end = if finished { pending.pop() } else { batch_end };
                if destinations::configured(job) {
                    let mut record = destinations::record(
                        job,
                        &shard,
                        expired,
                        "MaximumRecordAgeExceeded",
                        failures,
                    );
                    if let Some(payload) = payload {
                        record["payload"] = json!(payload);
                    }
                    destinations::save(
                        &tx,
                        job,
                        &shard,
                        json!({"checkpoint":last,"end":end,"pending":pending,"failures":if finished{0}else{failures},"result":"Discarded records exceeding MaximumRecordAgeInSeconds"}),
                        record,
                    )?;
                    tx.commit()?;
                    return Ok(());
                }
                tx.execute("UPDATE lambda_stream_shards SET checkpoint=?3,window_started=NULL,batch_end=?4,failures=?5,next_poll=?6,pending=?7 WHERE mapping=?1 AND shard=?2",params![job.id,shard,last,end,if finished{0}else{failures},now()+0.1,serde_json::to_string(&pending)?])?;
                tx.execute("UPDATE lambda_mappings SET claimed=0,next_poll=?2,document=json_set(document,'$.LastProcessingResult','Discarded records exceeding MaximumRecordAgeInSeconds') WHERE id=?1",params![job.id,now()+0.1])?;
                tx.commit()?;
                return Ok(());
            }
        }
        let version = aliases::version(&tx, &job.ctx, &job.name, &job.version, true)?;
        let config:String=tx.query_row("SELECT configuration FROM lambda_functions WHERE account=?1 AND region=?2 AND name=?3 AND version=?4",params![job.ctx.account,job.ctx.region,job.name,version],|r|r.get(0)).optional()?.ok_or_else(||not_found("Function not found"))?;
        let mut function: Value = serde_json::from_str(&config)?;
        if version != job.version {
            function["FunctionArn"] = json!(function_arn(&job.ctx, &job.name, &job.version));
        }
        let mut stmt=tx.prepare("SELECT seq,partition_key,data,arrival FROM kinesis_records WHERE stream=?1 AND shard=?2 AND seq>?3 AND (?4 IS NULL OR seq<=?4) ORDER BY seq LIMIT ?5")?;
        let mut rows = stmt.query(params![stream, shard, checkpoint, batch_end, batch])?;
        let mut records = Vec::new();
        let mut size = 14;
        let mut full = false;
        while let Some(row) = rows.next()? {
            // Preserve order even if the wall clock moved backwards between writes.
            if age >= 0 && row.get::<_, f64>(3)? < cutoff {
                full = true;
                break;
            }
            let seq: i64 = row.get(0)?;
            let record = record(
                seq,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                &shard,
                job,
                &function["Role"],
            );
            size += serde_json::to_vec(&record)?.len() + 1;
            if size > 6 * 1024 * 1024 {
                full = true;
                break;
            }
            records.push((seq, record));
        }
        drop(rows);
        drop(stmt);
        if records.is_empty() {
            tx.execute(
                "UPDATE lambda_stream_shards SET next_poll=?3 WHERE mapping=?1 AND shard=?2",
                params![job.id, shard, now() + 1.0],
            )?;
            tx.execute("UPDATE lambda_mappings SET claimed=0,next_poll=?2,document=json_set(document,'$.LastProcessingResult',?3) WHERE id=?1",params![job.id,now()+0.1,"PROBLEM: Record exceeds the 6 MiB Lambda event payload limit"])?;
            tx.commit()?;
            return Ok(());
        }
        let started = window.unwrap_or_else(now);
        let ready = batch_end.is_some()
            || full
            || closed
            || records.len() == batch as usize
            || now() - started
                >= job.document["MaximumBatchingWindowInSeconds"]
                    .as_f64()
                    .unwrap_or(0.0);
        let end = records.last().expect("records").0;
        if ready && let Some(previous) = batch_end.filter(|previous| *previous > end) {
            pending.push(previous);
        }
        tx.execute("UPDATE lambda_stream_shards SET window_started=?3,next_poll=?4,batch_end=?5,pending=?6 WHERE mapping=?1 AND shard=?2",params![job.id,shard,started,now()+0.2,if ready {Some(end)}else{batch_end},serde_json::to_string(&pending)?])?;
        if !ready {
            tx.execute(
                "UPDATE lambda_mappings SET claimed=0,next_poll=?2 WHERE id=?1",
                params![job.id, now() + 0.1],
            )?;
            tx.commit()?;
            return Ok(());
        }
        let code:Vec<u8>=tx.query_row("SELECT code FROM lambda_functions WHERE account=?1 AND region=?2 AND name=?3 AND version=?4",params![job.ctx.account,job.ctx.region,job.name,version],|r|r.get(0))?;
        tx.commit()?;
        (
            shard, checkpoint, failures, pending, records, function, code,
        )
    };
    let payload =
        serde_json::to_vec(&json!({"Records":records.iter().map(|(_,v)|v).collect::<Vec<_>>()}))?;
    let request_id = uuid::Uuid::new_v4().to_string();
    let result = runtimes
        .invoke(
            &job.ctx,
            &function,
            &code,
            payload.into(),
            None,
            false,
            &request_id,
        )
        .await?;
    let mut acknowledged = acknowledged(
        &records,
        &result.body,
        job.document["FunctionResponseTypes"]
            .as_array()
            .is_some_and(|v| !v.is_empty()),
        result.failed,
        checkpoint,
    );
    let success = acknowledged == records.last().expect("records").0;
    let bisect =
        result.failed && job.document["BisectBatchOnFunctionError"] == true && records.len() > 1;
    let failures = if success || bisect {
        0
    } else {
        failures.saturating_add(1)
    };
    let retries = job.document["MaximumRetryAttempts"].as_i64().unwrap_or(-1);
    let exhausted = !success && !bisect && retries >= 0 && failures > retries;
    let processed = acknowledged;
    if exhausted {
        acknowledged = records.last().expect("records").0;
    }
    let finished = success || exhausted;
    let end = if bisect {
        pending.push(records.last().expect("records").0);
        Some(records[records.len() / 2 - 1].0)
    } else if finished {
        pending.pop()
    } else {
        Some(records.last().expect("records").0)
    };
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    if exhausted && destinations::configured(job) {
        let failed: Vec<_> = records
            .iter()
            .filter(|(seq, _)| *seq > processed)
            .map(|(seq, record)| {
                (
                    *seq,
                    record["kinesis"]["approximateArrivalTimestamp"]
                        .as_f64()
                        .expect("arrival"),
                )
            })
            .collect();
        let mut record =
            destinations::record(job, &shard, &failed, "RetryAttemptsExhausted", failures);
        if destinations::is_s3(job) {
            record["payload"] = json!(
                json!({"Records":records.iter().map(|(_,record)|record).collect::<Vec<_>>()} )
                    .to_string()
            );
        }
        record["requestContext"]["requestId"] = json!(request_id);
        record["responseContext"] = json!({"statusCode":200,"executedVersion":function["Version"]});
        if result.failed {
            record["responseContext"]["functionError"] = json!("Unhandled");
        }
        destinations::save(
            &tx,
            job,
            &shard,
            json!({"checkpoint":acknowledged,"end":end,"pending":pending,"failures":0,"result":"Discarded records exceeding MaximumRetryAttempts"}),
            record,
        )?;
        tx.commit()?;
        return Ok(());
    }
    tx.execute("UPDATE lambda_stream_shards SET checkpoint=max(checkpoint,?3),window_started=NULL,batch_end=?4,next_poll=?5,failures=?6,pending=?7 WHERE mapping=?1 AND shard=?2",params![job.id,shard,acknowledged,end,now()+if finished{0.1}else{1.0},if finished{0}else{failures},serde_json::to_string(&pending)?])?;
    tx.execute("UPDATE lambda_mappings SET claimed=0,next_poll=?2,document=json_set(document,'$.LastProcessingResult',?3) WHERE id=?1",params![job.id,now()+0.1,if success{"OK"}else if exhausted{"Discarded records exceeding MaximumRetryAttempts"}else{"PROBLEM: Function call failed"}])?;
    tx.commit()?;
    Ok(())
}
