use super::*;
#[cfg(feature = "msk")]
use crate::kafka_wire::client::Client;

pub(super) fn configure(
    db: &Connection,
    ctx: &Context,
    id: i64,
    config: &Value,
) -> Result<Value, Error> {
    if !cfg!(feature = "msk") {
        return Err(Error::unsupported(
            "Firehose MSK sources require the MSK module",
        ));
    }
    let arn = required(config, "MSKClusterARN")?;
    let prefix = format!(
        "arn:{}:kafka:{}:{}:cluster/",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    if arn
        .strip_prefix(&prefix)
        .is_none_or(|v| v.split('/').count() != 2 || v.split('/').any(str::is_empty))
    {
        return Err(invalid("MSK source must belong to this account and region"));
    }
    let topic = required(config, "TopicName")?;
    if topic.len() > 249
        || matches!(topic, "." | "..")
        || !topic
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
    {
        return Err(invalid("Invalid MSK topic name"));
    }
    let auth = &config["AuthenticationConfiguration"];
    let role = required(auth, "RoleARN")?;
    if !role.starts_with(&format!(
        "arn:{}:iam::{}:role/",
        ctx.partition(),
        ctx.account
    )) || role.ends_with('/')
    {
        return Err(invalid("Source role must belong to this account"));
    }
    match required(auth, "Connectivity")? {
        "PRIVATE" => (),
        "PUBLIC" => return Err(Error::unsupported("Public MSK connectivity")),
        _ => return Err(invalid("Invalid MSK connectivity")),
    }
    if let Some(timestamp) = config.get("ReadFromTimestamp") {
        if timestamp
            .as_f64()
            .is_none_or(|n| !n.is_finite() || n < 0.0 || n > now())
        {
            return Err(invalid(
                "ReadFromTimestamp must be a nonnegative timestamp at or before now",
            ));
        }
    }
    let info: Option<String> = db
        .query_row(
            "SELECT info FROM msk_clusters WHERE arn=?1 AND account=?2 AND region=?3",
            params![arn, ctx.account, ctx.region],
            |r| r.get(0),
        )
        .optional()?;
    let info: Value =
        serde_json::from_str(&info.ok_or_else(|| invalid("Create an active MSK cluster first"))?)?;
    if info["state"] != "ACTIVE" {
        return Err(invalid("The MSK cluster must be active"));
    }
    let auth = if info["clusterType"] == "SERVERLESS" {
        &info["serverless"]["clientAuthentication"]
    } else {
        &info["clientAuthentication"]
    };
    if auth["sasl"]["iam"]["enabled"] != true {
        return Err(invalid("Firehose MSK sources require IAM authentication"));
    }
    db.execute(
        "INSERT INTO firehose_msk_sources(delivery,cluster_arn,topic) VALUES(?1,?2,?3)",
        params![id, arn, topic],
    )?;
    Ok(json!({"MSKSourceDescription":config}))
}

/// Ingest Kafka independently of the synchronous S3/Kinesis delivery worker.
/// No SQLite lock is held during native network requests.
pub async fn poll(store: &Store) -> Result<(), Error> {
    let ids = {
        let db = store.lock()?;
        let mut stmt = db.prepare("SELECT delivery FROM firehose_msk_sources WHERE next_poll<=?1 ORDER BY next_poll,delivery")?;
        stmt.query_map([now()], |r| r.get::<_, i64>(0))?
            .collect::<Result<Vec<_>, _>>()?
    };
    for id in ids {
        let result = ingest(store, id).await;
        store.lock()?.execute(
            "UPDATE firehose_msk_sources SET next_poll=?2,last_error=?3 WHERE delivery=?1",
            params![
                id,
                now() + if result.is_ok() { 0.1 } else { 1.0 },
                result.err().map(|e| e.to_string())
            ],
        )?;
    }
    Ok(())
}

#[cfg(not(feature = "msk"))]
async fn ingest(_store: &Store, _id: i64) -> Result<(), Error> {
    Err(Error::unsupported(
        "Firehose MSK sources require the MSK module",
    ))
}

#[cfg(feature = "msk")]
async fn ingest(store: &Store, id: i64) -> Result<(), Error> {
    let (topic, document, brokers, saved_topic, started) = {
        let db = store.lock()?;
        let row: Option<(String,String,Option<String>,Option<f64>,Option<String>,Option<String>)> = db.query_row(
            "SELECT s.topic,f.document,s.topic_id,s.started,c.info,c.brokers FROM firehose_msk_sources s JOIN firehose_streams f ON f.id=s.delivery LEFT JOIN msk_clusters c ON c.arn=s.cluster_arn AND c.account=f.account AND c.region=f.region WHERE s.delivery=?1", [id],
            |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?))).optional()?;
        let Some((topic, doc, topic_id, started, info, brokers)) = row else {
            return Ok(());
        };
        let info: Value = serde_json::from_str(
            &info.ok_or_else(|| invalid("MSK source cluster was deleted or replaced"))?,
        )?;
        if !matches!(info["state"].as_str(), Some("ACTIVE" | "UPDATING")) {
            return Err(invalid("MSK source cluster is unavailable"));
        }
        (
            topic,
            serde_json::from_str::<Value>(&doc)?,
            serde_json::from_str::<Vec<Value>>(
                &brokers.ok_or_else(|| invalid("MSK brokers are unavailable"))?,
            )?,
            topic_id,
            started,
        )
    };
    // The IAM listener's native backend is loopback-only. Application clients
    // authenticate through the public Rust proxy; local service workers use it directly.
    let ports = brokers
        .iter()
        .map(|b| {
            b["backend_iam"]
                .as_u64()
                .and_then(|p| u16::try_from(p).ok())
                .ok_or_else(|| invalid("MSK source requires an IAM listener"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let client = Client {
        ports: &ports,
        credentials: None,
    };
    let metadata = client.metadata(&topic).await?;
    let topic_id = metadata.topic_id.to_string();
    if saved_topic.as_ref().is_some_and(|v| *v != topic_id) {
        return Err(invalid(
            "MSK source topic was replaced; recreate the delivery stream",
        ));
    }
    if metadata.partitions.is_empty() || metadata.partitions.iter().any(|p| p.leader_id.0 < 0) {
        return Err(invalid("MSK topic leaders are unavailable"));
    }
    let config = &document["Source"]["MSKSourceDescription"];
    if started.is_none() {
        let mut offsets = Vec::new();
        for partition in &metadata.partitions {
            let stamp = config["ReadFromTimestamp"]
                .as_f64()
                .map(timestamp)
                .unwrap_or(-1);
            let offset = initial_offset(&client, &topic, partition, stamp).await?;
            offsets.push((partition.partition_index, offset));
        }
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let activated = now();
        if tx.execute("UPDATE firehose_msk_sources SET topic_id=?2,started=?3 WHERE delivery=?1 AND started IS NULL", params![id,topic_id,activated])? == 1 {
            for (partition,offset) in offsets {
                tx.execute("INSERT INTO firehose_msk_partitions(delivery,partition,checkpoint) VALUES(?1,?2,?3)",params![id,partition,offset])?;
            }
            tx.execute("UPDATE firehose_streams SET document=json_set(document,'$.DeliveryStreamStatus','ACTIVE','$.Source.MSKSourceDescription.DeliveryStartTimestamp',?2) WHERE id=?1",params![id,activated])?;
        }
        tx.commit()?;
        return Ok(());
    }
    let selected = {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        if !tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM firehose_msk_sources WHERE delivery=?1)",
            [id],
            |r| r.get::<_, bool>(0),
        )? {
            return Ok(());
        }
        for partition in &metadata.partitions {
            tx.execute(
                "INSERT OR IGNORE INTO firehose_msk_partitions(delivery,partition) VALUES(?1,?2)",
                params![id, partition.partition_index],
            )?;
        }
        let selected:Option<(i32,Option<i64>)>=tx.query_row("SELECT partition,checkpoint FROM firehose_msk_partitions WHERE delivery=?1 AND next_poll<=?2 ORDER BY next_poll,partition LIMIT 1",params![id,now()],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
        if let Some((partition, _)) = selected {
            tx.execute("UPDATE firehose_msk_partitions SET next_poll=?3 WHERE delivery=?1 AND partition=?2",params![id,partition,now()+1.0])?;
        }
        tx.commit()?;
        selected
    };
    let Some((index, checkpoint)) = selected else {
        return Ok(());
    };
    let partition = metadata
        .partitions
        .iter()
        .find(|p| p.partition_index == index)
        .ok_or_else(|| invalid("MSK source partition disappeared"))?;
    let offset = match checkpoint {
        Some(offset) => offset,
        None => {
            initial_offset(
                &client,
                &topic,
                partition,
                timestamp(
                    config["ReadFromTimestamp"]
                        .as_f64()
                        .unwrap_or(started.expect("active source")),
                ),
            )
            .await?
        }
    };
    let group = format!(
        "firehose-{}-{id}",
        required(&document, "DeliveryStreamName")?
    );
    // Repeat the native commit from durable state before fetching. A crash between
    // buffering and this acknowledgement cannot cause records to be buffered twice.
    client.commit(&group, &topic, index, offset).await?;
    let earliest = client.offset(&topic, partition, -2).await?;
    let offset = offset.max(earliest);
    let fetched = client.fetch(&topic, partition, offset).await?;
    let (records, next) = records(&fetched, offset)?;
    {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        // Compare with the fetched checkpoint so overlapping polls and deletion
        // cannot append stale records or overwrite newer progress.
        if tx.execute("UPDATE firehose_msk_partitions SET checkpoint=?4,next_poll=?5 WHERE delivery=?1 AND partition=?2 AND checkpoint IS ?3",params![id,index,checkpoint,next,now()+0.1])? != 1 { return Ok(()); }
        for data in records {
            tx.execute(
                "INSERT INTO firehose_records(stream,data,arrived) VALUES(?1,?2,?3)",
                params![id, data.as_ref(), now()],
            )?;
        }
        tx.commit()?;
    }
    client.commit(&group, &topic, index, next).await?;
    Ok(())
}

#[cfg(feature = "msk")]
fn timestamp(value: f64) -> i64 {
    if value == 0.0 {
        -2
    } else {
        (value * 1000.0) as i64
    }
}

#[cfg(feature = "msk")]
async fn initial_offset(
    client: &Client<'_>,
    topic: &str,
    partition: &kafka_protocol::messages::metadata_response::MetadataResponsePartition,
    stamp: i64,
) -> Result<i64, Error> {
    let offset = client.offset(topic, partition, stamp).await?;
    if offset < 0 {
        client.offset(topic, partition, -1).await
    } else {
        Ok(offset)
    }
}

#[cfg(feature = "msk")]
fn records(
    partition: &kafka_protocol::messages::fetch_response::PartitionData,
    start: i64,
) -> Result<(Vec<bytes::Bytes>, i64), Error> {
    use bytes::Buf;
    use kafka_protocol::records::RecordBatchDecoder;
    let mut data = partition.records.clone().unwrap_or_default();
    let mut aborted = partition.aborted_transactions.clone().unwrap_or_default();
    aborted.sort_by_key(|t| t.first_offset);
    let mut aborted = aborted.into_iter().peekable();
    let mut active = std::collections::HashSet::new();
    let mut output = Vec::new();
    let mut next = start;
    let mut size = 0;
    while data.has_remaining() {
        let batch = RecordBatchDecoder::decode_with_custom_compression(
            &mut data,
            Some(|data: &mut bytes::Bytes, compression| {
                Ok(crate::kafka_wire::codec::expand(
                    data.clone(),
                    compression,
                    128 * 1024 * 1024,
                )?)
            }),
        )
        .map_err(|e| invalid(format!("Invalid native Kafka records: {e}")))?;
        for record in batch.records {
            while aborted
                .peek()
                .is_some_and(|a| a.first_offset <= record.offset)
            {
                active.insert(aborted.next().expect("aborted").producer_id);
            }
            let discarded =
                record.control || (record.transactional && active.contains(&record.producer_id));
            if record.control {
                active.remove(&record.producer_id);
            }
            if record.offset < start {
                continue;
            }
            if record.offset >= partition.last_stable_offset {
                return Ok((output, next));
            }
            if !discarded && let Some(value) = record.value {
                if value.len() > 10 * 1024 * 1024 {
                    // Deliver valid records preceding the oversized value before
                    // retrying at that value's offset on the next poll.
                    if !output.is_empty() {
                        return Ok((output, next));
                    }
                    return Err(invalid("MSK record exceeds the Firehose 10 MiB limit"));
                }
                if !output.is_empty()
                    && (output.len() >= 1000 || size + value.len() > 10 * 1024 * 1024)
                {
                    return Ok((output, next));
                }
                size += value.len();
                output.push(value);
            }
            next = record
                .offset
                .checked_add(1)
                .ok_or_else(|| invalid("MSK offset overflow"))?;
        }
    }
    Ok((output, next))
}
