use super::*;

use super::super::{queue::current, stream_destinations as destinations};

fn report(store: &Store, job: &Mapping, name: &str) {
    if metric_enabled(&job.document, "ErrorCount")
        && let Err(error) = store
            .lock()
            .and_then(|db| metric(&db, &job.ctx, &job.id, name, 1))
    {
        tracing::warn!(%error, "Kafka mapping metric unavailable");
    }
}

fn finish(
    db: &Connection,
    job: &Mapping,
    partition: i32,
    next: f64,
    result: &str,
) -> Result<(), Error> {
    db.execute(
        "UPDATE lambda_kafka_partitions SET next_poll=?3 WHERE mapping=?1 AND partition=?2",
        params![job.id, partition, next],
    )?;
    db.execute("UPDATE lambda_mappings SET document=json_set(document,'$.LastProcessingResult',?2) WHERE id=?1",params![job.id,result])?;
    Ok(())
}
fn payload(job: &Mapping, bootstrap: &str, topic: &str, partition: i32, records: &Value) -> Value {
    json!({"eventSource":"aws:kafka","eventSourceArn":job.document["EventSourceArn"],"bootstrapServers":bootstrap,"records":{format!("{topic}-{partition}"):records}})
}

#[allow(clippy::too_many_arguments)]
fn failure_record(
    job: &Mapping,
    bootstrap: &str,
    topic: &str,
    partition: i32,
    records: &[Value],
    condition: &str,
    attempts: i64,
    request_id: &str,
) -> Value {
    let payload = payload(job, bootstrap, topic, partition, &json!(records));
    let encoded = payload.to_string();
    let timestamp = |record: &Value| {
        chrono::DateTime::from_timestamp_millis(record["timestamp"].as_i64().unwrap_or(0))
            .unwrap_or_default()
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
    };
    let first = records.first().expect("discarded records");
    let last = records.last().expect("discarded records");
    let mut record = json!({
        "version":"1.0",
        "timestamp":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis,true),
        "requestContext":{
            "requestId":request_id,
            "functionArn":job.document["FunctionArn"],
            "condition":condition,
            "approximateInvokeCount":attempts
        },
        "KafkaBatchInfo":{
            "eventSourceArn":job.document["EventSourceArn"],
            "bootstrapServers":bootstrap,
            "payloadSize":encoded.len(),
            "batchSize":records.len(),
            "recordsInfo":{format!("{topic}-{partition}"):{
                "firstRecordOffset":first["offset"].to_string(),
                "lastRecordOffset":last["offset"].to_string(),
                "firstRecordTimestamp":timestamp(first),
                "lastRecordTimestamp":timestamp(last)
            }}
        }
    });
    if job.document["DestinationConfig"]["OnFailure"]["Destination"]
        .as_str()
        .is_some_and(|v| v.starts_with("kafka://"))
    {
        record["payload"] = payload;
    } else if destinations::is_s3(job) {
        record["payload"] = json!(encoded);
    }
    record
}

fn polled(
    db: &Connection,
    job: &Mapping,
    partition: i32,
    watermark: i64,
    count: usize,
    rejected: usize,
) -> Result<(), Error> {
    if event_counts(&job.document) {
        metric(db, &job.ctx, &job.id, "PolledEventCount", count)?;
        if count > 0 && job.document.get("FilterCriteria").is_some() {
            metric(db, &job.ctx, &job.id, "FilteredOutEventCount", rejected)?;
        }
    }
    let lag_metrics = metric_enabled(&job.document, "KafkaMetrics");
    if lag_metrics || job.document["ProvisionedPollerConfig"]["PollerGroupName"].is_string() {
        // Use the latest fetch for each partition, without extra broker requests.
        db.execute(
            "UPDATE lambda_kafka_partitions SET high_watermark=?3 WHERE mapping=?1 AND partition=?2",
            params![job.id, partition, watermark],
        )?;
    }
    if lag_metrics {
        let (max, sum): (i64, i64) = db.query_row(
            "SELECT MAX(lag),SUM(lag) FROM (SELECT MAX(high_watermark-checkpoint,0) AS lag
             FROM lambda_kafka_partitions WHERE mapping=?1)",
            [&job.id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        metric(db, &job.ctx, &job.id, "MaxOffsetLag", max as usize)?;
        metric(db, &job.ctx, &job.id, "SumOffsetLag", sum as usize)?;
    }
    Ok(())
}

fn invoke_failure(db: &Connection, job: &Mapping, count: usize) -> Result<(), Error> {
    if event_counts(&job.document) {
        metric(db, &job.ctx, &job.id, "FailedInvokeEventCount", count)?;
    }
    if metric_enabled(&job.document, "ErrorCount") {
        metric(db, &job.ctx, &job.id, "InvokeErrorCount", 1)?;
    }
    Ok(())
}

// Unknown identifiers invalidate the entire response. Keep the original
// records intact until every reported partition and offset has been checked.
fn partial(records: &mut Vec<Value>, partition: &str, body: &[u8]) -> bool {
    let Ok(response) = serde_json::from_slice::<Value>(body) else {
        return false;
    };
    if response.is_null()
        || response.as_object().is_some_and(|v| v.is_empty())
        || response
            .get("batchItemFailures")
            .is_some_and(Value::is_null)
    {
        records.clear();
        return true;
    }
    let Some(failures) = response["batchItemFailures"].as_array() else {
        return false;
    };
    let mut offsets = HashSet::new();
    for failure in failures {
        let id = &failure["itemIdentifier"];
        let Some(offset) = id["offset"].as_i64() else {
            return false;
        };
        if id["partition"] != partition
            || records
                .binary_search_by_key(&offset, |v| v["offset"].as_i64().expect("offset"))
                .is_err()
        {
            return false;
        }
        offsets.insert(offset);
    }
    records.retain(|v| offsets.contains(&v["offset"].as_i64().expect("offset")));
    true
}

pub(in crate::lambda::mappings) async fn run(
    job: &Mapping,
    store: &Store,
    runtimes: &Runtimes,
) -> Result<(), Error> {
    let saved = destinations::saved_delivery(&*store.lock()?, job)?;
    if let Some((partition, raw)) = saved {
        let document: Value = serde_json::from_str(&raw)?;
        if let Some(target) = required(&document, "destination")?.strip_prefix("kafka://") {
            return poll(job, store, runtimes, Some((target, &partition, &document))).await;
        }
        #[cfg(feature = "discovery")]
        if destinations::discovered::finish(store, job, runtimes.services.as_ref()).await? {
            return Ok(());
        }
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        destinations::finish(&tx, job)?;
        tx.commit()?;
        return Ok(());
    }
    poll(job, store, runtimes, None).await?;
    store.lock()?.execute(
        "UPDATE lambda_mappings SET claimed=0,next_poll=?2 WHERE id=?1",
        params![job.id, now() + 0.1],
    )?;
    Ok(())
}

async fn poll(
    job: &Mapping,
    store: &Store,
    runtimes: &Runtimes,
    delivery: Option<(&str, &str, &Value)>,
) -> Result<(), Error> {
    let topic = job.document["Topics"][0].as_str().expect("topic");
    {
        let db = store.lock()?;
        if !current(&db, job)? {
            if delivery.is_some() {
                db.execute(
                    "UPDATE lambda_mappings SET claimed=0 WHERE id=?1",
                    [&job.id],
                )?;
            }
            return Ok(());
        }
    }
    let polling = |_: &Error| report(store, job, "PollingErrorCount");
    let source = super::source(store, &job.ctx, &job.id, &job.document, runtimes)
        .await
        .inspect_err(polling)?;
    let info = &source["Info"];
    let brokers = source["Brokers"]
        .as_array()
        .ok_or_else(|| Error::internal("Invalid MSK brokers"))?;
    let credentials = auth::credentials(store, &job.ctx, &job.id, &job.document, runtimes)
        .await
        .inspect_err(polling)?;
    let fields: &[&str] = if credentials.is_some() {
        &["backend_scram"]
    } else {
        &["backend", "backend_tls", "backend_iam"]
    };
    let ports = brokers
        .iter()
        .map(|broker| {
            fields
                .iter()
                .find_map(|field| broker[field].as_u64().and_then(|v| u16::try_from(v).ok()))
                .ok_or_else(|| invalid("Cluster has no listener for the mapping authentication"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let client = wire::Client {
        ports: &ports,
        credentials,
    };
    if let Some((target, partition, document)) = delivery {
        return deliver_topic(store, job, &client, target, partition, document).await;
    }
    let metadata = client.metadata(topic).await.inspect_err(polling)?;
    let url = url::Url::parse(required(&source, "Endpoint")?)
        .map_err(|e| Error::internal(e.to_string()))?;
    let host = url.host_str().unwrap_or("127.0.0.1");
    let host = if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]")
    } else {
        host.to_owned()
    };
    let count = if info["clusterType"] == "SERVERLESS" {
        1
    } else {
        info["brokerNodeGroupInfo"]["clientSubnets"]
            .as_array()
            .map_or(brokers.len(), Vec::len)
    };
    let bootstrap = brokers
        .iter()
        .take(count)
        .filter_map(|broker| {
            let fields: &[&str] = if client.credentials.is_some() {
                &["kafka_scram"]
            } else {
                &["kafka", "kafka_tls", "kafka_iam"]
            };
            fields.iter().find_map(|k| broker[*k].as_u64())
        })
        .map(|port| format!("{host}:{port}"))
        .collect::<Vec<_>>()
        .join(",");
    let (selected, window) = {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        if !current(&tx, job)? {
            tx.commit()?;
            return Ok(());
        }
        let (id, window): (Option<String>, f64) = tx.query_row(
            "SELECT topic_id,window FROM lambda_kafka_sources WHERE mapping=?1",
            [&job.id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        if id
            .as_ref()
            .is_some_and(|v| *v != metadata.topic_id.to_string())
        {
            return Err(invalid(
                "Kafka source topic was replaced; recreate the mapping",
            ));
        }
        tx.execute(
            "UPDATE lambda_kafka_sources SET topic_id=?2 WHERE mapping=?1",
            params![job.id, metadata.topic_id.to_string()],
        )?;
        for partition in &metadata.partitions {
            tx.execute(
                "INSERT OR IGNORE INTO lambda_kafka_partitions(mapping,partition) VALUES(?1,?2)",
                params![job.id, partition.partition_index],
            )?;
        }
        // Keep one owner per partition, bounded by the native delivery worker budget.
        let pollers = job.document["ProvisionedPollerConfig"]["MaximumPollers"]
            .as_i64()
            .unwrap_or(1)
            .min(8);
        let grouped = job.document["ProvisionedPollerConfig"]["PollerGroupName"].is_string();
        let pollers = if grouped {
            // Ten pollers share one EPU by default. Grow the pool on observed partition lag.
            tx.execute("UPDATE lambda_kafka_groups SET demand=min(?2,(SELECT count(*) FROM lambda_kafka_partitions
                        WHERE mapping=?1 AND high_watermark>checkpoint)) WHERE mapping=?1",
                        params![job.id,pollers])?;
            let (demand,busy): (i64,i64) = tx.query_row(
                "SELECT sum(max(g.demand,json_extract(m.document,'$.ProvisionedPollerConfig.MinimumPollers'))),
                        sum(CASE WHEN m.claimed AND m.id<>?1 THEN g.busy ELSE 0 END)
                 FROM lambda_kafka_groups g JOIN lambda_mappings m ON m.id=g.mapping
                 WHERE g.pool=(SELECT pool FROM lambda_kafka_groups WHERE mapping=?1)
                   AND json_extract(m.document,'$.State')='Enabled'",
                 [&job.id], |r| Ok((r.get(0)?,r.get(1)?)))?;
            pollers.min((((demand + 9) / 10) * 10 - busy).max(0))
        } else {
            pollers
        };
        let selected = {
            let mut stmt = tx.prepare("SELECT partition,checkpoint,pending FROM lambda_kafka_partitions WHERE mapping=?1 AND next_poll<=?2 ORDER BY next_poll,partition LIMIT ?3")?;
            stmt.query_map(params![job.id, now(), pollers], |r| {
                Ok((
                    r.get::<_, i32>(0)?,
                    r.get::<_, Option<i64>>(1)?,
                    r.get::<_, String>(2)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
        };
        if grouped {
            tx.execute(
                "UPDATE lambda_kafka_groups SET busy=?2 WHERE mapping=?1",
                params![job.id, selected.len() as i64],
            )?;
        }
        for (partition, _, _) in &selected {
            tx.execute(
                "UPDATE lambda_kafka_partitions SET next_poll=?3 WHERE mapping=?1 AND partition=?2",
                params![job.id, partition, now() + 1.0],
            )?;
        }
        tx.commit()?;
        (selected, window)
    };
    // Resolve new partitions in one coordinator request before invoking any
    // handler. A transient coordinator election then retries the whole lookup.
    let missing: Vec<_> = selected
        .iter()
        .filter(|row| row.1.is_none())
        .map(|row| row.0)
        .collect();
    let offsets = if missing.is_empty() {
        BTreeMap::new()
    } else {
        let group = required(
            &job.document["AmazonManagedKafkaEventSourceConfig"],
            "ConsumerGroupId",
        )?;
        client
            .committed_offsets(group, topic, missing)
            .await
            .inspect_err(polling)?
    };
    // Drain every in-flight invocation even if another partition failed.
    let tasks = selected.into_iter().map(|(index, checkpoint, raw)| {
        process(
            job,
            store,
            runtimes,
            &client,
            &metadata,
            &bootstrap,
            window,
            (index, checkpoint, raw, offsets.get(&index).copied()),
        )
    });
    for result in futures_util::future::join_all(tasks).await {
        result?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn process(
    job: &Mapping,
    store: &Store,
    runtimes: &Runtimes,
    client: &wire::Client<'_>,
    metadata: &kafka_protocol::messages::metadata_response::MetadataResponseTopic,
    bootstrap: &str,
    window: f64,
    (index, mut checkpoint, raw, committed): (i32, Option<i64>, String, Option<i64>),
) -> Result<(), Error> {
    let topic = job.document["Topics"][0].as_str().expect("topic");
    let group = required(
        &job.document["AmazonManagedKafkaEventSourceConfig"],
        "ConsumerGroupId",
    )?;
    let mut pending: Value = serde_json::from_str(&raw)?;
    let partition = metadata
        .partitions
        .iter()
        .find(|v| v.partition_index == index)
        .ok_or_else(|| invalid("Kafka partition no longer exists"))?;
    let polling = |_: &Error| report(store, job, "PollingErrorCount");
    if checkpoint.is_none() {
        let committed =
            committed.ok_or_else(|| invalid("Partition missing from offset response"))?;
        let offset = if committed >= 0 {
            committed
        } else {
            let stamp = match required(&job.document, "StartingPosition")? {
                "TRIM_HORIZON" => -2,
                "AT_TIMESTAMP" => {
                    (job.document["StartingPositionTimestamp"]
                        .as_f64()
                        .expect("timestamp")
                        * 1000.0) as i64
                }
                _ => -1,
            };
            let offset = client
                .offset(topic, partition, stamp)
                .await
                .inspect_err(polling)?;
            if offset < 0 {
                client
                    .offset(topic, partition, -1)
                    .await
                    .inspect_err(polling)?
            } else {
                offset
            }
        };
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        if !current(&tx, job)? {
            tx.commit()?;
            return Ok(());
        }
        tx.execute("UPDATE lambda_kafka_partitions SET checkpoint=?3 WHERE mapping=?1 AND partition=?2 AND checkpoint IS NULL",params![job.id,partition.partition_index,offset])?;
        tx.commit()?;
        checkpoint = Some(offset);
    }
    let checkpoint = checkpoint.expect("checkpoint");
    let earliest = client
        .offset(topic, partition, -2)
        .await
        .inspect_err(polling)?;
    if !pending.is_object() || pending.get("next").is_none() {
        pending = json!({"records":[],"next":checkpoint.max(earliest),"started":now(),"ready":false,"completed":false});
    }
    let next = pending["next"]
        .as_i64()
        .expect("pending offset")
        .max(earliest);
    pending["next"] = json!(next);
    pending["records"]
        .as_array_mut()
        .expect("records")
        .retain(|v| v["offset"].as_i64().is_some_and(|v| v >= earliest));
    let age = job.document["MaximumRecordAgeInSeconds"]
        .as_i64()
        .unwrap_or(-1);
    let cutoff = ((now() - age as f64) * 1000.0) as i64;
    let expired =
        |record: &Value| age >= 0 && record["timestamp"].as_i64().is_some_and(|v| v < cutoff);
    let batch = job.document["BatchSize"].as_u64().expect("batch") as usize;
    if pending["completed"] != true && pending["ready"] != true {
        let response = client
            .fetch(topic, partition, next)
            .await
            .inspect_err(polling)?;
        let (records, end) = records::decode(
            &response,
            topic,
            next,
            batch.saturating_sub(pending["records"].as_array().expect("records").len()),
        )
        .inspect_err(polling)?;
        let patterns = filters::parse(&job.document)?;
        let mut accepted = pending["records"].as_array().expect("records").clone();
        let mut size = serde_json::to_vec(&payload(
            job,
            bootstrap,
            topic,
            partition.partition_index,
            &pending["records"],
        ))?
        .len();
        let mut end = end;
        let mut count = 0;
        let mut rejected = 0;
        let mut discarded = Vec::new();
        let mut condition = "MaximumRecordAgeExceeded";
        let mut dropped = 0;
        for record in records {
            if expired(&record) {
                dropped += 1;
                count += 1;
                discarded.push(record);
                continue;
            }
            if !filters::kafka(&patterns, &record) {
                count += 1;
                rejected += 1;
                continue;
            }
            let length = serde_json::to_vec(&record)?.len() + usize::from(!accepted.is_empty());
            if size + length > 6 * 1024 * 1024 {
                if accepted.is_empty() {
                    if !destinations::configured(job) {
                        return Err(invalid(
                            "Kafka record exceeds the 6 MiB Lambda event payload limit",
                        ));
                    }
                    if !discarded.is_empty() {
                        end = record["offset"].as_i64().expect("offset");
                        break;
                    }
                    end = record["offset"].as_i64().expect("offset") + 1;
                    discarded.push(record);
                    condition = "MaximumPayloadSizeExceeded";
                    dropped += 1;
                    count += 1;
                    break;
                }
                end = record["offset"].as_i64().expect("offset");
                pending["ready"] = json!(true);
                break;
            }
            size += length;
            count += 1;
            accepted.push(record);
        }
        pending["records"] = json!(accepted);
        pending["next"] = json!(end);
        if pending["records"].as_array().expect("records").is_empty() {
            if end == checkpoint {
                let mut db = store.lock()?;
                let tx = db.transaction()?;
                if current(&tx, job)? {
                    polled(
                        &tx,
                        job,
                        partition.partition_index,
                        response.high_watermark,
                        0,
                        0,
                    )?;
                    finish(&tx, job, partition.partition_index, now() + 0.2, "OK")?;
                }
                tx.commit()?;
                return Ok(());
            }
            pending["completed"] = json!(true);
        }
        if pending["records"].as_array().expect("records").len() >= batch
            || now() - pending["started"].as_f64().expect("window") >= window
        {
            pending["ready"] = json!(true);
        }
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        if !current(&tx, job)? {
            tx.commit()?;
            return Ok(());
        }
        polled(
            &tx,
            job,
            partition.partition_index,
            response.high_watermark,
            count,
            rejected,
        )?;
        if dropped > 0 && !destinations::configured(job) && event_counts(&job.document) {
            metric(&tx, &job.ctx, &job.id, "DroppedEventCount", dropped)?;
        }
        tx.execute(
            "UPDATE lambda_kafka_partitions SET pending=?3 WHERE mapping=?1 AND partition=?2",
            params![job.id, partition.partition_index, pending.to_string()],
        )?;
        if !discarded.is_empty() && destinations::configured(job) {
            destinations::save(
                &tx,
                job,
                &index.to_string(),
                json!({"result":"Discarded Kafka records"}),
                failure_record(
                    job,
                    bootstrap,
                    topic,
                    index,
                    &discarded,
                    condition,
                    0,
                    &uuid::Uuid::new_v4().to_string(),
                ),
            )?;
            tx.commit()?;
            return Ok(());
        }
        if pending["ready"] != true && pending["completed"] != true {
            finish(&tx, job, partition.partition_index, now() + 0.1, "OK")?;
            tx.commit()?;
            return Ok(());
        }
        tx.commit()?;
    }
    let mut dropped = 0;
    let mut failed = 0;
    let mut delay = 0.0;
    let mut discard = None;
    if pending["completed"] != true && age >= 0 {
        let records = pending["records"].as_array_mut().expect("records");
        let expired_records: Vec<_> = records.iter().filter(|r| expired(r)).cloned().collect();
        records.retain(|r| !expired(r));
        dropped = expired_records.len();
        if dropped > 0 && destinations::configured(job) {
            discard = Some(failure_record(
                job,
                bootstrap,
                topic,
                index,
                &expired_records,
                "MaximumRecordAgeExceeded",
                pending["retries"].as_i64().unwrap_or(0),
                &uuid::Uuid::new_v4().to_string(),
            ));
        }
    }
    if discard.is_none()
        && pending["completed"] != true
        && !pending["records"].as_array().expect("records").is_empty()
    {
        let (mut function, code, _) = {
            let db = store.lock()?;
            if !current(&db, job)? {
                return Ok(());
            }
            let version = aliases::version(&db, &job.ctx, &job.name, &job.version, true)?;
            load(&db, &job.ctx, &job.name, &version, false)?
        };
        function["FunctionArn"] = json!(function_arn(&job.ctx, &job.name, &job.version));
        let count = pending["records"].as_array().expect("records").len();
        let request_id = uuid::Uuid::new_v4().to_string();
        let result = runtimes
            .invoke(
                &job.ctx,
                &function,
                &code,
                serde_json::to_vec(&payload(
                    job,
                    bootstrap,
                    topic,
                    partition.partition_index,
                    &pending["records"],
                ))?
                .into(),
                None,
                false,
                &request_id,
                None,
                || {
                    if event_counts(&job.document) {
                        metric(
                            &*store.lock()?,
                            &job.ctx,
                            &job.id,
                            "InvokedEventCount",
                            count,
                        )?;
                    }
                    Ok(())
                },
            )
            .await;
        let result = match result {
            Ok(output) => output,
            Err(error) => {
                invoke_failure(&*store.lock()?, job, count)?;
                return Err(error);
            }
        };
        let records = pending["records"].as_array_mut().expect("records");
        let whole = result.failed
            || (job.document["FunctionResponseTypes"][0] == "ReportBatchItemFailures"
                && !partial(
                    records,
                    &format!("{topic}-{}", partition.partition_index),
                    &result.body,
                ));
        if !whole && job.document["FunctionResponseTypes"][0] != "ReportBatchItemFailures" {
            records.clear();
        }
        failed = records.len();
        if whole && failed > 1 && job.document["BisectBatchOnFunctionError"] == true {
            let right = records.split_off(failed / 2);
            if pending.get("deferred").is_none() {
                pending["deferred"] = json!([]);
            }
            pending["deferred"]
                .as_array_mut()
                .unwrap()
                .push(Value::Array(right));
            pending["retries"] = json!(0);
        } else if failed > 0 {
            let retries = pending["retries"].as_i64().unwrap_or(0);
            let mut limit = job.document["MaximumRetryAttempts"].as_i64().unwrap_or(-1);
            if limit == -1 && destinations::configured(job) {
                limit = 10;
            }
            if limit >= 0 && retries >= limit {
                dropped += failed;
                if destinations::configured(job) {
                    let mut record = failure_record(
                        job,
                        bootstrap,
                        topic,
                        index,
                        pending["records"].as_array().expect("records"),
                        "RetryAttemptsExhausted",
                        retries + 1,
                        &request_id,
                    );
                    record["responseContext"] =
                        json!({"statusCode":200,"executedVersion":function["Version"]});
                    if result.failed {
                        record["responseContext"]["functionError"] = json!("Unhandled");
                    }
                    discard = Some(record);
                }
                pending["records"] = json!([]);
            } else {
                pending["retries"] = json!(retries.saturating_add(1));
                delay = 1.0;
            }
        }
    }
    // The partition offset covers the original batch. Commit it only after
    // every deferred half and every selected retry has finished.
    if pending["records"].as_array().expect("records").is_empty()
        && let Some(right) = pending
            .get_mut("deferred")
            .and_then(Value::as_array_mut)
            .and_then(Vec::pop)
    {
        pending["records"] = right;
        pending["retries"] = json!(0);
    }
    let completed =
        pending["completed"] == true || pending["records"].as_array().expect("records").is_empty();
    pending["completed"] = json!(completed);
    {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        if tx.execute(
            "UPDATE lambda_kafka_partitions SET pending=?3 WHERE mapping=?1 AND partition=?2",
            params![job.id, partition.partition_index, pending.to_string()],
        )? == 0
        {
            return Ok(());
        }
        if failed > 0 {
            invoke_failure(&tx, job, failed)?;
        }
        if dropped > 0 && !destinations::configured(job) && event_counts(&job.document) {
            metric(&tx, &job.ctx, &job.id, "DroppedEventCount", dropped)?;
        }
        if let Some(record) = discard {
            destinations::save(
                &tx,
                job,
                &index.to_string(),
                json!({"result":"Discarded Kafka records"}),
                record,
            )?;
            tx.commit()?;
            return Ok(());
        }
        if !completed {
            finish(
                &tx,
                job,
                partition.partition_index,
                now() + delay,
                if delay > 0.0 {
                    "Function error; Kafka batch will retry"
                } else {
                    "Processing split Kafka batch"
                },
            )?;
            tx.commit()?;
            return Ok(());
        }
        tx.commit()?;
    }
    let next = pending["next"].as_i64().expect("offset");
    // A durable completed batch retries only the native offset commit after a crash.
    let commit_error = |_: &Error| report(store, job, "CommitErrorCount");
    let committed = client
        .committed(group, topic, partition.partition_index)
        .await
        .inspect_err(commit_error)?;
    if committed < next {
        client
            .commit(group, topic, partition.partition_index, next)
            .await
            .inspect_err(commit_error)?;
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let changed = tx.execute("UPDATE lambda_kafka_partitions SET checkpoint=?3,pending='{}' WHERE mapping=?1 AND partition=?2",params![job.id,partition.partition_index,next.max(committed)])?;
    if changed > 0 && event_counts(&job.document) && next > checkpoint {
        metric(
            &tx,
            &job.ctx,
            &job.id,
            "CommittedEventCount",
            (next - checkpoint) as usize,
        )?;
    }
    finish(&tx, job, partition.partition_index, now() + 0.1, "OK")?;
    tx.commit()?;
    Ok(())
}

async fn deliver_topic(
    store: &Store,
    job: &Mapping,
    client: &wire::Client<'_>,
    target: &str,
    partition: &str,
    document: &Value,
) -> Result<(), Error> {
    use base64::{Engine, engine::general_purpose::STANDARD};
    let cursor: i64 = store.lock()?.query_row(
        "SELECT destination_cursor FROM lambda_kafka_sources WHERE mapping=?1",
        [&job.id],
        |r| r.get(0),
    )?;
    let mut envelope = document["record"].clone();
    let source = format!(
        "{}-{partition}",
        job.document["Topics"][0].as_str().expect("topic")
    );
    let records = envelope["payload"]["records"][&source].take();
    let records = records
        .as_array()
        .ok_or_else(|| Error::internal("Missing failed Kafka records"))?;
    if envelope["requestContext"]["condition"] == "RetryAttemptsExhausted" {
        envelope["requestContext"]["condition"] = json!("RetriesExhausted");
    }
    let batch = &mut envelope["KafkaBatchInfo"];
    batch
        .as_object_mut()
        .expect("Kafka batch")
        .remove("recordsInfo");
    batch["batchSize"] = json!(1);
    let mut messages = Vec::with_capacity(records.len());
    let mut unkeyed = 0;
    for record in records {
        let key = record["key"]
            .as_str()
            .map(|v| STANDARD.decode(v))
            .transpose()
            .map_err(|e| Error::internal(e.to_string()))?;
        unkeyed += i64::from(key.is_none());
        envelope["payload"]["records"][&source] = json!([record]);
        envelope["KafkaBatchInfo"]["payloadSize"] =
            json!(serde_json::to_vec(&envelope["payload"])?.len());
        envelope["KafkaBatchInfo"]["recordInfo"] = json!({
            "offset":record["offset"].to_string(),
            "timestamp":chrono::DateTime::from_timestamp_millis(record["timestamp"].as_i64().unwrap_or(0))
                .unwrap_or_default().to_rfc3339_opts(chrono::SecondsFormat::Millis,true)
        });
        messages.push((key, serde_json::to_vec(&envelope)?));
    }
    client
        .produce(target, messages, cursor as usize)
        .await
        .inspect_err(|_| report(store, job, "OnFailureDestinationDeliveryErrorCount"))?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    tx.execute(
        "UPDATE lambda_kafka_sources SET destination_cursor=destination_cursor+?2 WHERE mapping=?1",
        params![job.id, unkeyed],
    )?;
    destinations::advance(
        &tx,
        job,
        partition,
        document,
        required(document, "result")?,
        true,
    )?;
    tx.commit()?;
    Ok(())
}
