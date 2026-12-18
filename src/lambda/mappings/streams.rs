//! Stream shard checkpoints and real Lambda batch execution.
use super::stream_destinations as destinations;
use super::stream_sources::Source;
use super::*;

pub(super) fn configuration(
    db: &Connection,
    ctx: &Context,
    id: &str,
    input: &Value,
    previous: Option<&Value>,
    observed: Option<&Value>,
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
                "Stream event-source mapping {key}"
            )));
        }
    }
    if input.get("SourceAccessConfigurations")
        .is_some_and(|v| v.as_array().is_none_or(|a| !a.is_empty()))
    {
        return Err(Error::unsupported("Stream event-source mapping SourceAccessConfigurations"));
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
        "MetricsConfig",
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
    filters::configure(input, &mut doc)?;
    destinations::configuration(db, ctx, input, &mut doc, observed)?;
    if previous.is_none() {
        let position = required(input, "StartingPosition")?;
        if !matches!(position, "TRIM_HORIZON" | "LATEST" | "AT_TIMESTAMP")
            || (doc["EventSourceArn"]
                .as_str()
                .is_some_and(|v| v.contains(":dynamodb:"))
                && position == "AT_TIMESTAMP")
        {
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
                "Stream event-source mapping {key}"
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
        return Err(invalid("Stream BatchSize must be between 1 and 10000"));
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
    let (_, description) = Source::load(
        db,
        ctx,
        required(&doc, "EventSourceArn")?,
        observed.filter(|v| v.get("Source").is_some()),
    )?;
    if previous.is_none() && description["StreamStatus"] == "DISABLED" {
        return Err(invalid("Source stream is disabled"));
    }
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
    observed: Option<&Value>,
) -> Result<(), Error> {
    let (source, description) = Source::load(
        db,
        ctx,
        required(doc, "EventSourceArn")?,
        observed.filter(|v| v.get("Source").is_some()),
    )?;
    source.initialize(db, id, doc, &description)?;
    destinations::bind(db, id, doc, observed)
}
fn expired_payload(
    db: &Connection,
    job: &Mapping,
    source: &Source,
    shard: &str,
    expired: &[(i64, f64)],
    prepared: Option<&crate::stream_source::Decryption>,
) -> Result<(usize, String), Error> {
    let version = match aliases::version(db, &job.ctx, &job.name, &job.version, false) {
        Ok(version) => version,
        Err(error) if error.code == "ResourceNotFoundException" => job.version.clone(),
        Err(error) => return Err(error),
    };
    let role:Option<String>=db.query_row("SELECT json_extract(configuration,'$.Role') FROM lambda_functions WHERE account=?1 AND region=?2 AND name=?3 AND version=?4",params![job.ctx.account,job.ctx.region,job.name,version],|r|r.get(0)).optional()?;
    let role = json!(role);
    let mut records = Vec::new();
    let mut size = 14;
    for (_, _, value) in source.records(
        db,
        job,
        shard,
        expired.first().expect("expired records").0 - 1,
        Some(expired.last().expect("expired records").0),
        expired.len() as i64,
        Some(&job.id),
        &role,
        prepared,
    )? {
        size += serde_json::to_vec(&value)?.len() + 1;
        if size > 6 * 1024 * 1024 && !records.is_empty() {
            break;
        }
        records.push(value);
    }
    Ok((records.len(), json!({"Records":records}).to_string()))
}
// Persist filter decisions before invocation. A later filter update cannot resurrect a
// rejected record behind a retry, or remove records already selected for that batch.
fn screen(
    db: &Connection,
    job: &Mapping,
    source: &Source,
    shard: &str,
    checkpoint: i64,
    end: Option<i64>,
    prepared: Option<&crate::stream_source::Decryption>,
) -> Result<i64, Error> {
    let mut through:i64=db.query_row("SELECT max(filter_checkpoint,checkpoint) FROM lambda_stream_shards WHERE mapping=?1 AND shard=?2",params![job.id,shard],|r|r.get(0))?;
    let batch = job.document["BatchSize"].as_i64().expect("batch");
    let selected = source
        .positions(
            db,
            shard,
            checkpoint,
            Some(end.unwrap_or(through).min(through)),
            batch,
            Some(&job.id),
        )?
        .len() as i64;
    if selected >= batch {
        return Ok(through);
    }
    let patterns = filters::parse(&job.document)?;
    let age = job.document["MaximumRecordAgeInSeconds"]
        .as_i64()
        .unwrap_or(-1);
    let cutoff = now() - age as f64;
    let mut admitted: Vec<i64> = if let Source::Remote(value) = source {
        serde_json::from_value(value["Batch"]["Admitted"].clone())?
    } else {
        Vec::new()
    };
    admitted.retain(|seq| *seq > checkpoint);
    let mut bytes = 0;
    let mut polled = 0;
    let mut rejected = 0;
    for (seq, arrival, record) in source.records(
        db,
        job,
        shard,
        through,
        end,
        batch - selected,
        None,
        &Value::Null,
        prepared,
    )? {
        polled += 1;
        through = seq;
        // Age limits apply before filtering, without consuming an invocation attempt.
        if !(age >= 0 && arrival < cutoff) && !filters::stream(&patterns, &record) {
            rejected += 1;
            db.execute(
                "INSERT OR IGNORE INTO lambda_stream_filtered(mapping,shard,seq) VALUES(?1,?2,?3)",
                params![job.id, shard, through],
            )?;
        } else if source.remote().is_some() {
            admitted.push(through);
        }
        bytes += serde_json::to_vec(&record)?.len();
        if bytes >= 6 * 1024 * 1024 {
            break;
        }
    }
    // Only new reads count as polls. A retry reuses the screened range.
    if event_counts(&job.document) {
        metric(db, &job.ctx, &job.id, "PolledEventCount", polled)?;
        if polled > 0 && job.document.get("FilterCriteria").is_some() {
            metric(db, &job.ctx, &job.id, "FilteredOutEventCount", rejected)?;
        }
    }
    if source.remote().is_some() {
        db.execute(
            "UPDATE lambda_stream_shards SET admitted=?3 WHERE mapping=?1 AND shard=?2",
            params![job.id, shard, serde_json::to_string(&admitted)?],
        )?;
    }
    db.execute(
        "UPDATE lambda_stream_shards SET filter_checkpoint=?3 WHERE mapping=?1 AND shard=?2",
        params![job.id, shard, through],
    )?;
    Ok(through)
}
fn acknowledged(
    records: &[(i64, Value)],
    body: &[u8],
    enabled: bool,
    failed: bool,
    previous: i64,
) -> (i64, usize) {
    if failed {
        return (previous, records.len());
    }
    let end = records.last().expect("nonempty batch").0;
    if !enabled || body.is_empty() {
        return (end, 0);
    }
    let Ok(value) = serde_json::from_slice::<Value>(body) else {
        return (previous, records.len());
    };
    let Some(failures) = value.get("batchItemFailures").filter(|v| !v.is_null()) else {
        return (end, 0);
    };
    let Some(failures) = failures.as_array() else {
        return (previous, records.len());
    };
    // A single reported failure can replay a whole suffix of the batch.
    // Count distinct failures separately from the checkpoint boundary.
    if failures.is_empty() { return (end, 0); }
    let mut ids = HashSet::new();
    for item in failures {
        let Some(id) = item["itemIdentifier"].as_str() else {
            return (previous, records.len());
        };
        ids.insert(id);
    }
    let count = ids.len();
    let mut checkpoint = previous;
    for (seq, record) in records {
        let id = record["kinesis"]["sequenceNumber"].as_str()
            .or_else(|| record["dynamodb"]["SequenceNumber"].as_str());
        if id.is_some_and(|id| ids.remove(id)) {
            continue;
        }
        if ids.len() == count {
            checkpoint = *seq;
        }
    }
    if ids.is_empty() { (checkpoint, count) } else { (previous, records.len()) }
}
pub(super) fn select_shard(
    db: &Connection,
    job: &Mapping,
    source: &Source,
) -> Result<Option<super::stream_sources::Shard>, Error> {
    for candidate in source.shards(db, &job.id)? {
        let doc: Value = serde_json::from_str(&candidate.4)?;
        let mut blocked = false;
        for key in ["ParentShardId", "AdjacentParentShardId"] {
            if let Some(parent) = doc[key].as_str() {
                let done:bool=db.query_row("SELECT COALESCE((SELECT done FROM lambda_stream_shards WHERE mapping=?1 AND shard=?2),0)",params![job.id,parent],|r|r.get(0))?;
                if !done {
                    blocked = true;
                    break;
                }
            }
        }
        #[cfg(feature = "kinesis")]
        if !blocked
            && source.remote().is_none()
            && let Some(consumer) = job.document["EventSourceArn"]
                .as_str()
                .filter(|v| v.contains(":kinesis:") && v.contains("/consumer/"))
        {
            match crate::kinesis::claim_subscription(
                db,
                consumer,
                source.id(),
                &candidate.0,
                &format!("lambda:{}", job.id),
            ) {
                Ok(()) => {}
                Err(error) if error.code == "ResourceInUseException" => {
                    db.execute("UPDATE lambda_stream_shards SET next_poll=?3 WHERE mapping=?1 AND shard=?2",params![job.id,candidate.0,now()+1.0])?;
                    db.execute("UPDATE lambda_mappings SET document=json_set(document,'$.LastProcessingResult',?2) WHERE id=?1",params![job.id,format!("PROBLEM: {}",error.message)])?;
                    blocked = true;
                }
                Err(error) => return Err(error),
            }
        }
        if !blocked {
            return Ok(Some(candidate));
        }
    }
    Ok(None)
}

pub(super) async fn run(job: &mut Mapping, store: &Store, runtimes: &Runtimes) -> Result<(), Error> {
    let source = required(&job.document, "EventSourceArn")?;
    // Finish already-persisted failure deliveries even if the function or source was deleted.
    #[cfg(feature = "discovery")]
    if destinations::discovered::finish(store, job, runtimes.services.as_ref()).await? {
        return Ok(());
    }
    let function = {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        if !queue::current(&tx, job)? {
            tx.execute("UPDATE lambda_mappings SET claimed=0 WHERE id=?1", [&job.id])?;
            tx.commit()?;
            return Ok(());
        }
        if destinations::finish(&tx, job)? {
            tx.commit()?;
            return Ok(());
        }
        let version = aliases::version(&tx, &job.ctx, &job.name, &job.version, true)?;
        let raw: String = tx.query_row("SELECT configuration FROM lambda_functions WHERE account=?1 AND region=?2 AND name=?3 AND version=?4", params![job.ctx.account,job.ctx.region,job.name,version], |r| r.get(0)).optional()?.ok_or_else(|| not_found("Function not found"))?;
        let mut config: Value = serde_json::from_str(&raw)?;
        if version != job.version { config["FunctionArn"] = json!(function_arn(&job.ctx, &job.name, &job.version)); }
        tx.commit()?;
        config
    };
    let access = if source.contains(":dynamodb:") {
        Some(runtimes.poller_access(&job.ctx, &function, "dynamodb").await?)
    } else { None };
    if let Some(access) = &access { job.ctx = access.ctx.clone(); }
    #[cfg(feature = "discovery")]
    let observed =
        super::stream_sources::discovered::read(job, store, runtimes.services.as_ref(), access.as_ref().map(|v| &v.headers)).await?;
    #[cfg(not(feature = "discovery"))]
    let observed: Option<Value> = None;
    #[cfg(all(feature = "discovery", feature = "kinesis"))]
    let prepared =
        super::stream_sources::discovered::local_decryption(job, store, runtimes.services.as_ref())
            .await?;
    #[cfg(not(all(feature = "discovery", feature = "kinesis")))]
    let prepared: Option<crate::stream_source::Decryption> = None;
    let prepared = prepared.as_ref();
    let (shard, checkpoint, failures, mut pending, records, function, code) = {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        if !queue::current(&tx, job)? {
            tx.execute(
                "UPDATE lambda_mappings SET claimed=0 WHERE id=?1",
                [&job.id],
            )?;
            tx.commit()?;
            return Ok(());
        }
        runtime::credentials::current(&tx, &job.ctx, &function)?;
        let stream: i64 = tx.query_row(
            "SELECT stream FROM lambda_stream_sources WHERE mapping=?1",
            [&job.id],
            |r| r.get(0),
        )?;
        let (source, description) = Source::load(&tx, &job.ctx, source, observed.as_ref())?;
        let owner: Option<String> = tx.query_row(
            "SELECT remote_source FROM lambda_stream_sources WHERE mapping=?1",
            [&job.id],
            |r| r.get(0),
        )?;
        if source.id() != stream || source.remote() != owner.as_deref() {
            return Err(invalid(
                "Source stream was replaced; recreate the event-source mapping",
            ));
        }
        source.refresh(&tx, &job.id, &description)?;
        let selected = select_shard(&tx, job, &source)?;
        let Some((shard, checkpoint, window, batch_end, _, closed)) = selected else {
            tx.execute(
                "UPDATE lambda_mappings SET claimed=0,next_poll=?2 WHERE id=?1",
                params![job.id, now() + 0.2],
            )?;
            tx.commit()?;
            return Ok(());
        };
        tx.execute(
            "DELETE FROM lambda_stream_filtered WHERE mapping=?1 AND shard=?2 AND seq<=?3",
            params![job.id, shard, checkpoint],
        )?;
        let filtered = screen(&tx, job, &source, &shard, checkpoint, batch_end, prepared)?;
        let read_end = batch_end.unwrap_or(filtered).min(filtered);
        let (failures, pending): (i64, String) = tx.query_row(
            "SELECT failures,pending FROM lambda_stream_shards WHERE mapping=?1 AND shard=?2",
            params![job.id, shard],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        let mut pending: Vec<i64> = serde_json::from_str(&pending)?;
        let has_data = !source
            .positions(&tx, &shard, checkpoint, Some(read_end), 1, Some(&job.id))?
            .is_empty();
        if !has_data {
            let checkpoint = read_end.max(checkpoint);
            let remaining = !source
                .positions(&tx, &shard, checkpoint, None, 1, Some(&job.id))?
                .is_empty();
            if !remaining {
                pending.clear();
            }
            let end = pending.pop();
            #[cfg(feature = "kinesis")]
            if closed && !remaining && source.remote().is_none() {
                tx.execute(
                    "DELETE FROM kinesis_subscriptions WHERE token=?1 AND shard=?2",
                    params![format!("lambda:{}", job.id), shard],
                )?;
            }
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
            let rows = source.positions(
                &tx,
                &shard,
                checkpoint,
                Some(read_end),
                batch,
                Some(&job.id),
            )?;
            let mut expired = &rows[..rows
                .iter()
                .take_while(|(_, arrival)| *arrival < cutoff)
                .count()];
            let payload = if !expired.is_empty() && destinations::is_s3(job) {
                let (count, payload) =
                    expired_payload(&tx, job, &source, &shard, expired, prepared)?;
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
                if event_counts(&job.document) {
                    metric(&tx, &job.ctx, &job.id, "DroppedEventCount", expired.len())?;
                }
                tx.execute("UPDATE lambda_stream_shards SET checkpoint=?3,window_started=NULL,batch_end=?4,failures=?5,next_poll=?6,pending=?7 WHERE mapping=?1 AND shard=?2",params![job.id,shard,last,end,if finished{0}else{failures},now()+0.1,serde_json::to_string(&pending)?])?;
                tx.execute("UPDATE lambda_mappings SET claimed=0,next_poll=?2,document=json_set(document,'$.LastProcessingResult','Discarded records exceeding MaximumRecordAgeInSeconds') WHERE id=?1",params![job.id,now()+0.1])?;
                tx.commit()?;
                return Ok(());
            }
        }
        let mut records = Vec::new();
        let mut size = 14;
        let mut full = false;
        for (seq, arrival, record) in source.records(
            &tx,
            job,
            &shard,
            checkpoint,
            Some(read_end),
            batch,
            Some(&job.id),
            &function["Role"],
            prepared,
        )? {
            // Preserve order even if the wall clock moved backwards between writes.
            if age >= 0 && arrival < cutoff {
                full = true;
                break;
            }
            size += serde_json::to_vec(&record)?.len() + 1;
            if size > 6 * 1024 * 1024 {
                full = true;
                break;
            }
            records.push((seq, record));
        }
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
        let code: Vec<u8> = tx.query_row("SELECT code FROM lambda_functions WHERE account=?1 AND region=?2 AND name=?3 AND version=?4", params![job.ctx.account,job.ctx.region,job.name,function["Version"].as_str()], |r| r.get(0))?;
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
            None,
            || {
                if event_counts(&job.document) {
                    metric(&*store.lock()?, &job.ctx, &job.id, "InvokedEventCount", records.len())?;
                }
                Ok(())
            },
        )
        .await;
    let result = match result {
        Ok(output) => output,
        Err(error) => {
            if event_counts(&job.document) {
                metric(&*store.lock()?, &job.ctx, &job.id, "FailedInvokeEventCount", records.len())?;
            }
            return Err(error);
        }
    };
    let (mut acknowledged, failed_count) = acknowledged(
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
    if event_counts(&job.document) && failed_count > 0 {
        metric(&tx, &job.ctx, &job.id, "FailedInvokeEventCount", failed_count)?;
        if exhausted && !destinations::configured(job) {
            let dropped = records.iter().filter(|(seq, _)| *seq > processed).count();
            metric(&tx, &job.ctx, &job.id, "DroppedEventCount", dropped)?;
        }
    }
    if exhausted && destinations::configured(job) {
        let failed: Vec<_> = records
            .iter()
            .filter(|(seq, _)| *seq > processed)
            .map(|(seq, record)| {
                (
                    *seq,
                    record["kinesis"]["approximateArrivalTimestamp"]
                        .as_f64()
                        .or_else(|| record["dynamodb"]["ApproximateCreationDateTime"].as_f64())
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
