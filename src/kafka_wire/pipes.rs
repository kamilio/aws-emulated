//! Scoped, durable Pipes readers over the native broker's committed data plane.
use super::{client::Client, records, source};
use crate::{Context, Error, Store};
use rusqlite::{OptionalExtension, params};
use serde_json::{Value, json};

fn invalid(message: impl Into<String>) -> Error {
    Error::new("ValidationException", message)
}
fn text<'a>(v: &'a Value, key: &str) -> Result<&'a str, Error> {
    v[key]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| invalid(format!("{key} is required")))
}
struct Claim<'a> {
    store: &'a Store,
    reader: String,
}
impl Drop for Claim<'_> {
    fn drop(&mut self) {
        if let Ok(mut claims) = self.store.msk_pipe_inflight.lock() {
            claims.remove(&self.reader);
        }
    }
}
fn save(store: &Store, reader: &str, document: &Value) -> Result<(), Error> {
    if store.lock()?.execute(
        "UPDATE msk_pipe_sources SET document=?2 WHERE reader=?1 AND document IS NOT NULL",
        params![reader, document.to_string()],
    )? != 1
    {
        return Err(invalid("Pipe source reader was released"));
    }
    Ok(())
}

pub async fn handle(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let arn = text(input, "SourceARN")?;
    let reader = text(input, "Reader")?;
    uuid::Uuid::parse_str(reader).map_err(|_| invalid("Invalid pipe reader"))?;
    let prefix = format!(
        "arn:{}:kafka:{}:{}:cluster/",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    if arn
        .strip_prefix(&prefix)
        .is_none_or(|s| s.split('/').count() != 2 || s.split('/').any(str::is_empty))
    {
        return Err(invalid("Invalid MSK pipe source scope"));
    }
    let topic = text(input, "TopicName")?;
    if topic.len() > 249
        || matches!(topic, "." | "..")
        || !topic
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
    {
        return Err(invalid("Invalid Kafka topic"));
    }
    let group = text(input, "ConsumerGroupID")?;
    if group.len() > 200 || group.chars().any(char::is_control) {
        return Err(invalid("Invalid Kafka consumer group"));
    }
    let position = input["StartingPosition"].as_str().unwrap_or("LATEST");
    if !matches!(position, "LATEST" | "TRIM_HORIZON") {
        return Err(invalid("Invalid Kafka starting position"));
    }
    let request = json!({"TopicName":topic,"ConsumerGroupID":group,"StartingPosition":position});
    // Release does not require an extant cluster or broker. The tombstone also
    // prevents a late network response from resurrecting a deleted reader.
    {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let previous: Option<(String, String, String, String)> = tx
            .query_row(
                "SELECT account,region,arn,request FROM msk_pipe_sources WHERE reader=?1",
                [reader],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()?;
        if let Some((account, region, source, old)) = previous {
            if account != ctx.account
                || region != ctx.region
                || source != arn
                || old != request.to_string()
            {
                return Err(invalid(
                    "Pipe reader belongs to a different source configuration",
                ));
            }
        }
        if action == "ReleasePipeSource" {
            tx.execute("INSERT INTO msk_pipe_sources(reader,account,region,arn,request,document) VALUES(?1,?2,?3,?4,?5,NULL) ON CONFLICT(reader) DO UPDATE SET document=NULL",params![reader,ctx.account,ctx.region,arn,request.to_string()])?;
            tx.commit()?;
            return Ok(json!({}));
        }
        tx.commit()?;
    }
    let _claim = {
        let mut claims = store
            .msk_pipe_inflight
            .lock()
            .map_err(|_| Error::internal("Kafka reader lock poisoned"))?;
        let claim_key = json!([arn, topic, group]).to_string();
        if !claims.insert(claim_key.clone()) {
            return Err(invalid("Kafka pipe reader is busy"));
        }
        Claim {
            store,
            reader: claim_key,
        }
    };
    if action == "CommitPipeSource"
        && !store.lock()?.query_row(
            "SELECT EXISTS(SELECT 1 FROM msk_clusters WHERE arn=?1 AND account=?2 AND region=?3)",
            params![arn, ctx.account, ctx.region],
            |r| r.get::<_, bool>(0),
        )?
    {
        return Ok(json!({}));
    }
    let credentials = input
        .get("Credentials")
        .map(|v| {
            Ok::<_, Error>((
                text(v, "Username")?.to_owned(),
                text(v, "Password")?.to_owned(),
            ))
        })
        .transpose()?;
    let fields: &[&str] = if credentials.is_some() {
        &["backend_scram"]
    } else {
        &["backend", "backend_tls", "backend_iam"]
    };
    let source = source::lambda_source(&*store.lock()?, ctx, arn)?;
    let ports = source["Brokers"]
        .as_array()
        .ok_or_else(|| invalid("Invalid MSK brokers"))?
        .iter()
        .map(|broker| {
            fields
                .iter()
                .find_map(|field| {
                    broker[*field]
                        .as_u64()
                        .and_then(|v| u16::try_from(v).ok())
                        .filter(|v| *v != 0)
                })
                .ok_or_else(|| invalid("MSK cluster has no listener for the pipe authentication"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let client = Client {
        ports: &ports,
        credentials,
    };
    let metadata = match client.metadata_optional(topic).await? {
        Some(metadata) => metadata,
        None if action == "CommitPipeSource" => return Ok(json!({})),
        None => return Err(invalid("Kafka source topic does not exist")),
    };
    let identity = metadata.topic_id.to_string();
    if input.get("Source").is_some_and(|v| v != &json!(identity)) {
        if action == "CommitPipeSource" {
            return Ok(json!({}));
        }
        return Err(invalid(
            "Kafka source topic was replaced; recreate the pipe",
        ));
    }
    let mut document = {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let previous: Option<Option<String>> = tx
            .query_row(
                "SELECT document FROM msk_pipe_sources WHERE reader=?1",
                [reader],
                |r| r.get(0),
            )
            .optional()?;
        let document = match previous {
            Some(None) => return Err(invalid("Pipe source reader was released")),
            Some(Some(document)) => serde_json::from_str::<Value>(&document)?,
            None => {
                if action != "GetPipeSource" {
                    return Err(invalid("Pipe source reader is not initialized"));
                }
                let busy: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM msk_pipe_sources WHERE arn=?1 AND document IS NOT NULL AND json_extract(request,'$.TopicName')=?2 AND json_extract(request,'$.ConsumerGroupID')=?3)",params![arn,topic,group],|r|r.get(0))?;
                if busy {
                    return Err(invalid(
                        "Kafka topic and consumer group already belong to another pipe",
                    ));
                }
                let document =
                    json!({"Source":identity,"StreamId":topic,"Description":{},"Shards":[]});
                tx.execute("INSERT INTO msk_pipe_sources(reader,account,region,arn,request,document) VALUES(?1,?2,?3,?4,?5,?6)",params![reader,ctx.account,ctx.region,arn,request.to_string(),document.to_string()])?;
                document
            }
        };
        if document["Source"] != identity {
            if action == "CommitPipeSource" {
                return Ok(json!({}));
            }
            return Err(invalid(
                "Kafka source topic was replaced; recreate the pipe",
            ));
        }
        tx.commit()?;
        document
    };
    if action == "GetPipeSource" && document["Initialized"] == true {
        return Ok(document);
    }
    if matches!(action, "GetPipeSource" | "DescribePipeSource") {
        for partition in &metadata.partitions {
            let shard = partition.partition_index.to_string();
            if document["Shards"]
                .as_array()
                .unwrap()
                .iter()
                .any(|v| v["Document"]["ShardId"] == shard)
            {
                continue;
            }
            let committed = client
                .committed(group, topic, partition.partition_index)
                .await?;
            let checkpoint = if committed >= 0 {
                committed
            } else {
                client
                    .offset(
                        topic,
                        partition,
                        if position == "LATEST" && action == "GetPipeSource" {
                            -1
                        } else {
                            -2
                        },
                    )
                    .await?
            };
            // Broker acknowledgement precedes the local snapshot. If its local
            // write fails, retry reads the same committed offset, including LATEST.
            client
                .commit(group, topic, partition.partition_index, checkpoint)
                .await?;
            document["Shards"]
                .as_array_mut()
                .unwrap()
                .push(json!({"Document":{"ShardId":shard},"Closed":false,"Checkpoint":checkpoint}));
            save(store, reader, &document)?;
        }
        document["Initialized"] = json!(true);
        save(store, reader, &document)?;
        return Ok(document);
    }
    let shard = text(input, "ShardId")?;
    let index = shard
        .parse::<i32>()
        .map_err(|_| invalid("Invalid Kafka partition"))?;
    let partition = metadata
        .partitions
        .iter()
        .find(|p| p.partition_index == index)
        .ok_or_else(|| invalid("Kafka partition does not exist"))?;
    let after = input["After"]
        .as_i64()
        .filter(|n| *n >= 0)
        .ok_or_else(|| invalid("Invalid Kafka offset"))?;
    if action == "CommitPipeSource" {
        let committed = client.committed(group, topic, index).await?;
        if after > committed {
            if after > client.offset(topic, partition, -1).await? {
                return Err(invalid("Kafka checkpoint exceeds the source end"));
            }
            client.commit(group, topic, index, after).await?;
        }
        return Ok(json!({}));
    }
    if action != "ReadPipeSource" {
        return Err(Error::unsupported("Kafka pipe source operation"));
    }
    let limit = input["Limit"]
        .as_u64()
        .filter(|n| (1..=10000).contains(n))
        .ok_or_else(|| invalid("Invalid source batch size"))? as usize;
    let through = input["FilterThrough"]
        .as_i64()
        .filter(|n| *n >= after)
        .ok_or_else(|| invalid("Invalid source filter position"))?;
    let admitted = input["Admitted"]
        .as_array()
        .ok_or_else(|| invalid("Invalid admitted sequences"))?;
    if admitted
        .iter()
        .any(|v| v.as_i64().is_none_or(|n| n <= after || n > through))
    {
        return Err(invalid("Invalid admitted sequence"));
    }
    let end = if input["End"].is_null() {
        None
    } else {
        Some(
            input["End"]
                .as_i64()
                .filter(|n| *n >= after)
                .ok_or_else(|| invalid("Invalid source batch end"))?,
        )
    };
    let earliest = client.offset(topic, partition, -2).await?;
    let mut offset = after.max(earliest);
    let mut output = Vec::new();
    let mut size = 0;
    let mut next = Value::Null;
    // Bounded fetches walk old filtered positions as well as compacted/control
    // records. The scanned offset lets the caller advance without a payload copy.
    for _ in 0..8 {
        if end.is_some_and(|end| offset >= end) {
            break;
        }
        let response = client.fetch(topic, partition, offset).await?;
        let (batch, scanned) = records::decode(&response, topic, offset, 10000)?;
        let mut full = false;
        for mut record in batch {
            let sequence = record["offset"].as_i64().unwrap() + 1;
            if end.is_some_and(|end| sequence > end) {
                full = true;
                break;
            }
            if sequence <= through && !admitted.contains(&json!(sequence)) {
                offset = sequence;
                continue;
            }
            record["eventSource"] = json!("aws:kafka");
            record["eventSourceArn"] = json!(arn);
            if output.len() >= limit || size >= 6 * 1024 * 1024 {
                next = json!({"Sequence":sequence});
                full = true;
                break;
            }
            size += record.to_string().len() + 1;
            output.push(json!({"Sequence":sequence,"Arrival":record["timestamp"].as_f64().unwrap_or(0.0)/1000.0,"Record":record}));
            offset = sequence;
        }
        if full {
            break;
        }
        let previous = offset;
        offset = scanned.max(offset).min(end.unwrap_or(i64::MAX));
        if offset >= response.last_stable_offset || offset == previous && scanned <= after {
            break;
        }
    }
    let live: Vec<_> = admitted
        .iter()
        .filter(|s| s.as_i64().unwrap() > earliest)
        .cloned()
        .collect();
    Ok(
        json!({"Source":identity,"ShardId":shard,"Closed":false,"Records":output,"Next":next,"Admitted":live,"ScannedThrough":offset}),
    )
}
