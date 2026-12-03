//! Stream-owned records and independent, durable per-shard consumer checkpoints.
use super::delivery::{Batch, Client, active, batched, payloads, remove};
use super::*;

fn exists(db: &Connection, b: &Batch) -> Result<bool, Error> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM pipes WHERE id=?1)",
        [&b.pipe],
        |r| r.get(0),
    )?)
}
fn save(store: &Store, b: &Batch, shard: &str, doc: &Value) -> Result<(), Error> {
    store.lock()?.execute(
        "UPDATE pipe_stream_shards SET document=?3 WHERE pipe=?1 AND shard=?2",
        params![b.pipe, shard, doc.to_string()],
    )?;
    Ok(())
}
fn add_shards(db: &Connection, b: &Batch, metadata: &Value, initial: bool) -> Result<(), Error> {
    let shards = metadata["Shards"]
        .as_array()
        .ok_or_else(|| Error::internal("Invalid stream shard response"))?;
    for shard in shards {
        let description = &shard["Document"];
        let name = required(description, "ShardId")?;
        let parents: Vec<_> = ["ParentShardId", "AdjacentParentShardId"]
            .into_iter()
            .filter_map(|k| description.get(k))
            .cloned()
            .collect();
        let after = if initial {
            shard["Checkpoint"]
                .as_i64()
                .ok_or_else(|| Error::internal("Invalid initial checkpoint"))?
        } else {
            0
        };
        db.execute(
            "INSERT OR IGNORE INTO pipe_stream_shards(pipe,shard,document) VALUES(?1,?2,?3)",
            params![
                b.pipe,
                name,
                json!({"after":after,"finished":false,"parents":parents,"pending":null})
                    .to_string()
            ],
        )?;
    }
    Ok(())
}
async fn cleanup(store: &Store, client: &Client<'_>, b: &Batch) -> Result<(), Error> {
    if b.document["config"]["Source"]
        .as_str()
        .is_some_and(|s| s.contains(":kafka:"))
    {
        let saved: Option<String> = store
            .lock()?
            .query_row(
                "SELECT document FROM pipe_batches WHERE id=?1",
                [&b.id],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(saved) = saved {
            let saved: Value = serde_json::from_str(&saved)?;
            for position in saved["positions"].as_array().into_iter().flatten() {
                client
                    .stream(b, "CommitPipeSource", position.clone())
                    .await?;
            }
        }
    }
    client.stream(b, "ReleasePipeSource", json!({})).await?;
    remove(store, b)
}
// Test existence and remove the driver under the same lock as deletion. A later
// deletion creates a new cleanup driver; an earlier one retains this driver.
async fn retire(store: &Store, client: &Client<'_>, b: &Batch) -> Result<(), Error> {
    let live = {
        let db = store.lock()?;
        let live = exists(&db, b)?;
        if live {
            db.execute("DELETE FROM pipe_batches WHERE id=?1", [&b.id])?;
        }
        live
    };
    if live {
        Ok(())
    } else {
        cleanup(store, client, b).await
    }
}
pub(super) async fn run(store: &Store, client: &Client<'_>, b: &mut Batch) -> Result<(), Error> {
    let current = {
        let db = store.lock()?;
        db.query_row(
            "SELECT document,bindings FROM pipes WHERE id=?1",
            [&b.pipe],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
        )
        .optional()?
    };
    let Some((config, bindings)) = current else {
        return cleanup(store, client, b).await;
    };
    b.document["config"] = serde_json::from_str(&config)?;
    b.document["bindings"] = serde_json::from_str(&bindings)?;
    if b.document["config"]["Source"]
        .as_str()
        .is_some_and(|s| s.contains(":kafka:"))
    {
        acknowledge(store, client, b).await?;
    }
    if !active(store, b)? {
        return retire(store, client, b).await;
    }
    if b.document["bindings"].get("SourceIdentity").is_none() {
        let p = source_parameters(&b.document["config"]);
        let mut request =
            json!({"StartingPosition":p["StartingPosition"].as_str().unwrap_or("TRIM_HORIZON")});
        if let Some(timestamp) = p.get("StartingPositionTimestamp") {
            request["StartingPositionTimestamp"] = timestamp.clone();
        }
        let metadata = client.stream(b, "GetPipeSource", request).await?;
        let identity = required(&metadata, "Source")?;
        b.document["bindings"]["SourceIdentity"] = json!(identity);
        let saved = {
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            let live = exists(&tx, b)?;
            if live {
                tx.execute("UPDATE pipes SET bindings=json_set(bindings,'$.SourceIdentity',?2) WHERE id=?1",params![b.pipe,identity])?;
                add_shards(&tx, b, &metadata, true)?;
            }
            tx.commit()?;
            live
        };
        if !saved {
            return cleanup(store, client, b).await;
        }
    }
    if !active(store, b)? {
        return retire(store, client, b).await;
    }
    let metadata = client.stream(b, "GetLambdaSource", json!({})).await?;
    let rows = {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        if exists(&tx, b)? {
            add_shards(
                &tx,
                b,
                &metadata,
                b.document["config"]["Source"]
                    .as_str()
                    .is_some_and(|s| s.contains(":kafka:")),
            )?;
        }
        let rows = {
            let mut q=tx.prepare("SELECT shard,document FROM pipe_stream_shards WHERE pipe=?1 AND json_extract(document,'$.finished')=0 ORDER BY shard")?;
            q.query_map([&b.pipe], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })?
            .collect::<Result<Vec<_>, _>>()?
        };
        tx.commit()?;
        rows
    };
    let mut failure = None;
    for (shard, document) in rows {
        if !active(store, b)? {
            break;
        }
        let mut doc: Value = serde_json::from_str(&document)?;
        if doc["pending"]["retry_at"]
            .as_f64()
            .is_some_and(|t| t > now())
        {
            continue;
        }
        let ready = {
            let db = store.lock()?;
            let mut ready = true;
            for parent in doc["parents"].as_array().unwrap() {
                let finished:Option<bool>=db.query_row("SELECT json_extract(document,'$.finished') FROM pipe_stream_shards WHERE pipe=?1 AND shard=?2",params![b.pipe,parent.as_str()],|r|r.get(0)).optional()?;
                if finished == Some(false) {
                    ready = false;
                }
            }
            ready
        };
        if !ready {
            continue;
        }
        if let Err(error) = shard_tick(store, client, b, &shard, &mut doc).await {
            if failure.is_none() {
                failure = Some(error);
            }
        }
    }
    if let Some(error) = failure {
        return Err(error);
    }
    if b.document["config"]["Source"]
        .as_str()
        .is_some_and(|s| s.contains(":kafka:"))
    {
        acknowledge(store, client, b).await?;
    }
    retire(store, client, b).await
}
async fn acknowledge(store: &Store, client: &Client<'_>, b: &Batch) -> Result<(), Error> {
    let positions = {
        let db = store.lock()?;
        let mut q = db.prepare(
            "SELECT shard,json_extract(document,'$.after') FROM pipe_stream_shards WHERE pipe=?1",
        )?;
        q.query_map([&b.pipe], |r| {
            Ok(json!({"ShardId":r.get::<_,String>(0)?,"After":r.get::<_,i64>(1)?}))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for position in positions {
        client.stream(b, "CommitPipeSource", position).await?;
    }
    Ok(())
}
fn event(record: &Value, config: &Value) -> Value {
    let mut event = record["Record"].clone();
    if event["eventSource"] == "aws:kinesis" {
        if let Some(kinesis) = event.as_object_mut().unwrap().remove("kinesis") {
            for (k, v) in kinesis.as_object().unwrap() {
                event[k] = v.clone();
            }
        }
        event["invokeIdentityArn"] = config["RoleArn"].clone();
    }
    event
}
fn advance(doc: &mut Value, sequence: i64) {
    doc["after"] = json!(sequence);
    if let Some(ids) = doc["pending"]["admitted"].as_array_mut() {
        ids.retain(|s| s.as_i64().unwrap() > sequence);
    }
}
fn finish(doc: &mut Value) {
    let end = doc["pending"]["end"].as_i64().unwrap();
    doc["after"] = json!(end);
    doc["pending"] = Value::Null;
}
async fn shard_tick(
    store: &Store,
    client: &Client<'_>,
    driver: &Batch,
    shard: &str,
    doc: &mut Value,
) -> Result<(), Error> {
    let after = doc["after"].as_i64().unwrap();
    let fresh = doc["pending"].is_null();
    if fresh {
        doc["pending"] = json!({"config":driver.document["config"],"bindings":driver.document["bindings"],"through":after,"admitted":[],"end":null,"started":null,"attempts":0,"retry_at":0});
    }
    let config = doc["pending"]["config"].clone();
    let parameters = source_parameters(&config);
    let batch = parameters["BatchSize"].as_u64().unwrap_or(10) as usize;
    let window = parameters["MaximumBatchingWindowInSeconds"]
        .as_f64()
        .unwrap_or(0.0);
    let mut b = driver.clone();
    b.document["config"] = config.clone();
    b.document["bindings"] = doc["pending"]["bindings"].clone();
    // Authentication follows the current source configuration; delivery keeps
    // the admitted batch's original target, filters and transformation settings.
    let source = if config["Source"]
        .as_str()
        .is_some_and(|s| s.contains(":kafka:"))
    {
        driver
    } else {
        &b
    };
    let result=client.stream(source,"ReadLambdaSource",json!({"After":after,"ShardId":shard,"Limit":batch,"FilterThrough":doc["pending"]["through"],"Admitted":doc["pending"]["admitted"],"End":doc["pending"]["end"]})).await?;
    if fresh {
        // Reads can span a configuration update. A batch with no admitted
        // records must retry with that configuration before advancing offsets
        // or saving a target/filter snapshot. Existing batches keep their owner.
        let revision: Option<f64> = store
            .lock()?
            .query_row(
                "SELECT json_extract(document,'$.LastModifiedTime') FROM pipes WHERE id=?1",
                [&driver.pipe],
                |r| r.get(0),
            )
            .optional()?;
        if revision != driver.document["config"]["LastModifiedTime"].as_f64() {
            return Ok(());
        }
    }
    let records = result["Records"]
        .as_array()
        .ok_or_else(|| Error::internal("Invalid source records"))?;
    let previous = doc["pending"]["through"].as_i64().unwrap();
    let live = result["Admitted"]
        .as_array()
        .ok_or_else(|| Error::internal("Invalid live sequences"))?;
    doc["pending"]["admitted"] = json!(live);
    let mut selected = Vec::new();
    let mut bytes = 14usize;
    let mut full = false;
    for record in records {
        let seq = record["Sequence"]
            .as_i64()
            .ok_or_else(|| Error::internal("Invalid record sequence"))?;
        let value = event(record, &config);
        let size = value.to_string().len() + 1;
        if selected.is_empty() && size + 14 > 6 * 1024 * 1024 {
            return Err(invalid("Stream record exceeds the 6 MiB Pipes event limit"));
        }
        if !selected.is_empty() && bytes + size > 6 * 1024 * 1024 {
            full = true;
            break;
        }
        if seq > previous {
            if transform::matches(&config, &value)? {
                doc["pending"]["admitted"]
                    .as_array_mut()
                    .unwrap()
                    .push(json!(seq));
            }
            doc["pending"]["through"] = json!(seq);
        }
        if doc["pending"]["admitted"]
            .as_array()
            .unwrap()
            .contains(&json!(seq))
        {
            bytes += size;
            selected.push((seq, record["Arrival"].as_f64().unwrap_or_else(now), value));
        }
    }
    if !full {
        if let Some(scanned) = result["ScannedThrough"].as_i64() {
            doc["pending"]["through"] =
                json!(doc["pending"]["through"].as_i64().unwrap().max(scanned));
        }
    }
    if selected.is_empty() {
        if doc["pending"]["end"].is_number() {
            finish(doc);
        } else {
            doc["after"] = doc["pending"]["through"].clone();
            doc["pending"] = Value::Null;
        }
        if records.is_empty() && result["Closed"] == true {
            doc["finished"] = json!(true);
        }
        return save(store, driver, shard, doc);
    }
    if doc["pending"]["started"].is_null() {
        doc["pending"]["started"] = json!(now());
    }
    let started = doc["pending"]["started"].as_f64().unwrap();
    b.document["started"] = json!(started);
    if doc["pending"]["end"].is_null() {
        let ready = full
            || selected.len() >= batch
            || now() - started >= window
            || result["Closed"] == true;
        if ready {
            doc["pending"]["end"] = doc["pending"]["through"].clone();
        }
        save(store, driver, shard, doc)?;
        if !ready {
            return Ok(());
        }
    }
    if !active(store, driver)? {
        return Ok(());
    }
    // A persisted disposition must finish before retrying the original target.
    // Only sequence identifiers are saved; source retention remains authoritative.
    if doc["pending"]["discard"].is_array() {
        discard(store, client, &b, shard, doc, &mut selected).await?;
    }
    let age = parameters["MaximumRecordAgeInSeconds"]
        .as_i64()
        .unwrap_or(-1);
    let expired: Vec<_> = selected
        .iter()
        .filter(|(_, arrival, _)| age >= 0 && now() - arrival >= age as f64)
        .map(|(seq, _, _)| *seq)
        .collect();
    for seq in expired {
        if !active(store, driver)? {
            return Ok(());
        }
        doc["pending"]["discard"] = json!([seq]);
        doc["pending"]["discard_batch"] = json!(false);
        save(store, driver, shard, doc)?;
        discard(store, client, &b, shard, doc, &mut selected).await?;
    }
    if selected.is_empty() {
        finish(doc);
        return save(store, driver, shard, doc);
    }
    let events: Vec<_> = selected.iter().map(|(_, _, event)| event.clone()).collect();
    logging::begin(store, &mut b, &json!(events))?;
    if batched(&config) {
        let delivered = match payloads(client, &b, &events).await {
            Err(error) => Err(error),
            Ok(payloads) => {
                logging::record(
                    store,
                    &b,
                    if payloads.is_empty() {
                        "TargetStageSkipped"
                    } else {
                        "TargetStageEntered"
                    },
                    &json!({}),
                )?;
                let mut result = Ok(());
                for value in &payloads {
                    if !active(store, driver)? {
                        return Ok(());
                    }
                    if let Err(error) = client.target(&b, value).await {
                        logging::record(
                            store,
                            &b,
                            if b.document["partial"] == true {
                                "TargetStagePartiallyFailed"
                            } else {
                                "TargetStageFailed"
                            },
                            &logging::failure(&error, "pipes"),
                        )?;
                        result = Err(error);
                        break;
                    }
                    b.document["partial"] = json!(true);
                }
                if result.is_ok() && !payloads.is_empty() {
                    logging::record(
                        store,
                        &b,
                        "TargetStageSucceeded",
                        &json!({"payload":json!(payloads).to_string()}),
                    )?;
                }
                result
            }
        };
        if let Err(error) = delivered {
            logging::record(
                store,
                &b,
                if b.document["partial"] == true {
                    "ExecutionPartiallyFailed"
                } else {
                    "ExecutionFailed"
                },
                &logging::failure(&error, "pipes"),
            )?;
            failed(
                store,
                &b,
                shard,
                doc,
                &selected.iter().map(|r| r.0).collect::<Vec<_>>(),
                true,
            )?;
            return Err(error);
        }
    } else {
        logging::record(store, &b, "TargetStageEntered", &json!({}))?;
        for (seq, _, value) in &selected {
            if !active(store, driver)? {
                return Ok(());
            }
            if let Err(error) = client.target(&b, value).await {
                for kind in if b.document["partial"] == true {
                    ["TargetStagePartiallyFailed", "ExecutionPartiallyFailed"]
                } else {
                    ["TargetStageFailed", "ExecutionFailed"]
                } {
                    logging::record(store, &b, kind, &logging::failure(&error, "pipes"))?;
                }
                failed(store, &b, shard, doc, &[*seq], false)?;
                return Err(error);
            }
            b.document["partial"] = json!(true);
            advance(doc, *seq);
            doc["pending"]["attempts"] = json!(0);
            doc["pending"]["retry_at"] = json!(0);
            save(store, driver, shard, doc)?;
        }
        logging::record(
            store,
            &b,
            "TargetStageSucceeded",
            &json!({"payload":json!(events).to_string()}),
        )?;
    }
    logging::record(store, &b, "ExecutionSucceeded", &json!({}))?;
    finish(doc);
    save(store, driver, shard, doc)
}

fn failed(
    store: &Store,
    b: &Batch,
    shard: &str,
    doc: &mut Value,
    sequences: &[i64],
    batch: bool,
) -> Result<(), Error> {
    let attempts = doc["pending"]["attempts"].as_u64().unwrap() + 1;
    doc["pending"]["attempts"] = json!(attempts);
    doc["pending"]["retry_at"] = json!(now() + 1.0);
    let config = &b.document["config"];
    let retries = source_parameters(config)["MaximumRetryAttempts"]
        .as_i64()
        .unwrap_or(if dead_letter(config).is_some() { 0 } else { -1 });
    if retries >= 0 && attempts > retries as u64 {
        doc["pending"]["discard"] = json!(sequences);
        doc["pending"]["discard_batch"] = json!(batch);
    }
    save(store, b, shard, doc)
}

async fn discard(
    store: &Store,
    client: &Client<'_>,
    b: &Batch,
    shard: &str,
    doc: &mut Value,
    selected: &mut Vec<(i64, f64, Value)>,
) -> Result<(), Error> {
    let ids = doc["pending"]["discard"].as_array().unwrap().clone();
    let events: Vec<_> = selected
        .iter()
        .filter(|(seq, _, _)| ids.contains(&json!(seq)))
        .map(|(_, _, event)| event.clone())
        .collect();
    if dead_letter(&b.document["config"]).is_some() && !events.is_empty() {
        let payload = if doc["pending"]["discard_batch"] == true {
            if b.document["config"]["Enrichment"]
                .as_str()
                .is_some_and(|s| !s.is_empty())
            {
                json!(events)
            } else {
                json!({"Records":events})
            }
        } else {
            events[0].clone()
        };
        client.dead_letter(b, &payload).await?;
    }
    doc["pending"]["admitted"]
        .as_array_mut()
        .unwrap()
        .retain(|seq| !ids.contains(seq));
    doc["pending"].as_object_mut().unwrap().remove("discard");
    doc["pending"]
        .as_object_mut()
        .unwrap()
        .remove("discard_batch");
    doc["pending"]["attempts"] = json!(0);
    doc["pending"]["retry_at"] = json!(0);
    save(store, b, shard, doc)?;
    selected.retain(|(seq, _, _)| !ids.contains(&json!(seq)));
    Ok(())
}
