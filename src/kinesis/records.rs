use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use md5::{Digest, Md5};

pub(super) fn sequence(id: i64) -> String {
    format!("{id:056}")
}
fn parse_sequence(value: &str) -> Result<i64, Error> {
    if value.is_empty() || value.len() > 129 || !value.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid("Invalid sequence number"));
    }
    value
        .parse()
        .map_err(|_| invalid("Unknown sequence number"))
}
pub(super) fn put(
    db: &Connection,
    ctx: &Context,
    stream: &Stream,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let entries = entries(db, stream, action, input)?;
    let kms_key = encryption::key(db, ctx, stream)?;
    let mut result = vec![];
    let monitoring = metrics::enabled(stream);
    let mut observations = std::collections::BTreeMap::<String,(usize,usize)>::new();
    for (key, data, shard) in entries {
        // Reserve the sequence without ever writing plaintext for an encrypted record.
        let stored = if kms_key.is_some() {
            &[][..]
        } else {
            data.as_slice()
        };
        db.execute("INSERT INTO kinesis_records(stream,shard,partition_key,data,arrival,kms_key) VALUES(?1,?2,?3,?4,?5,?6)",params![stream.id,shard,key,stored,now(),kms_key])?;
        let seq = db.last_insert_rowid();
        if let Some(kms_key) = &kms_key {
            let encrypted = encryption::encrypt(
                db,
                ctx,
                required(&stream.doc, "StreamARN")?,
                &shard,
                seq,
                &key,
                &data,
                kms_key,
            )?;
            db.execute(
                "UPDATE kinesis_records SET data=?1 WHERE seq=?2",
                params![encrypted, seq],
            )?;
        }
        if monitoring {
            let totals = observations.entry(shard.clone()).or_default();
            totals.0 += 1;
            totals.1 += data.len();
        }
        result.push(json!({"ShardId":shard,"SequenceNumber":sequence(seq)}));
    }
    metrics::publish(db,ctx,stream,observations.into_iter().flat_map(|(shard,(count,bytes))|
        [(shard.clone(),"IncomingRecords",count as f64),(shard,"IncomingBytes",bytes as f64)]))?;
    if action == "PutRecord" {
        let mut value = result.remove(0);
        value["EncryptionType"] = stream.doc["EncryptionType"].clone();
        Ok(value)
    } else {
        Ok(
            json!({"Records":result,"FailedRecordCount":0,"EncryptionType":stream.doc["EncryptionType"]}),
        )
    }
}
pub(super) fn entries(
    db: &Connection,
    stream: &Stream,
    action: &str,
    input: &Value,
) -> Result<Vec<(String, Vec<u8>, String)>, Error> {
    let batch = if action == "PutRecords" {
        input["Records"]
            .as_array()
            .filter(|v| !v.is_empty() && v.len() <= 500)
            .ok_or_else(|| invalid("PutRecords requires 1 to 500 records"))?
            .iter()
            .collect::<Vec<_>>()
    } else {
        vec![input]
    };
    let shards: Vec<_> = shards(db, stream.id)?
        .into_iter()
        .filter(|s| {
            s["SequenceNumberRange"]
                .get("EndingSequenceNumber")
                .is_none()
        })
        .collect();
    let automatic=stream.doc["RecordDistributionStrategy"]=="AUTO";
    let previous: Option<String> = if automatic {
        db.query_row("SELECT shard FROM kinesis_records WHERE stream=?1 ORDER BY seq DESC LIMIT 1",[stream.id],|r|r.get(0)).optional()?
    } else {None};
    let offset=previous.as_ref().and_then(|previous|shards.iter().position(|s|s["ShardId"]==*previous)).map(|i|i+1).unwrap_or(0);
    let mut entries = vec![];
    let mut size = 0;
    for entry in batch {
        let key = if automatic && entry.get("PartitionKey").is_none() { "auto" } else {required(entry, "PartitionKey")?};
        if key.chars().count() > 256 {
            return Err(invalid("PartitionKey exceeds 256 characters"));
        }
        let data = STANDARD
            .decode(
                entry["Data"]
                    .as_str()
                    .ok_or_else(|| invalid("Data is required"))?,
            )
            .map_err(|_| invalid("Invalid base64 Data"))?;
        let bytes = data.len() + key.len();
        if bytes > stream.doc["MaxRecordSizeInKiB"].as_u64().unwrap_or(1024) as usize * 1024 {
            return Err(invalid(
                "Record exceeds configured size including its partition key",
            ));
        }
        size += bytes;
        let hash = if automatic { 0 } else if let Some(hash) = entry.get("ExplicitHashKey") {
            let hash = hash
                .as_str()
                .ok_or_else(|| invalid("Invalid ExplicitHashKey"))?;
            if hash.is_empty() || !hash.bytes().all(|b| b.is_ascii_digit()) {
                return Err(invalid("Invalid ExplicitHashKey"));
            }
            hash.parse::<u128>()
                .map_err(|_| invalid("ExplicitHashKey exceeds 128 bits"))?
        } else {
            u128::from_be_bytes(Md5::digest(key.as_bytes()).into())
        };
        let shard = if automatic {
            shards.get((offset+entries.len()) % shards.len().max(1))
        } else { shards
            .iter()
            .find(|s| {
                s["HashKeyRange"]["StartingHashKey"]
                    .as_str()
                    .and_then(|v| v.parse::<u128>().ok())
                    .is_some_and(|v| hash >= v)
                    && s["HashKeyRange"]["EndingHashKey"]
                        .as_str()
                        .and_then(|v| v.parse::<u128>().ok())
                        .is_some_and(|v| hash <= v)
            }) }
            .ok_or_else(|| Error::internal("No writable shard"))?;
        let shard = required(shard, "ShardId")?;
        if let Some(previous) = entry.get("SequenceNumberForOrdering") {
            let seq = parse_sequence(
                previous
                    .as_str()
                    .ok_or_else(|| invalid("Invalid SequenceNumberForOrdering"))?,
            )?;
            let exists:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM kinesis_records WHERE stream=?1 AND shard=?2 AND seq=?3 AND arrival>=?4)",params![stream.id,shard,seq,now()-stream.doc["RetentionPeriodHours"].as_f64().unwrap_or(24.0)*3600.0],|r|r.get(0))?;
            if !exists {
                return Err(invalid(
                    "SequenceNumberForOrdering belongs to no retained record in this shard",
                ));
            }
        }
        entries.push((key.to_owned(), data, shard.to_owned()));
    }
    if size > 10 * 1024 * 1024 {
        return Err(invalid(
            "PutRecords exceeds 10 MiB including partition keys",
        ));
    }
    Ok(entries)
}

pub(super) fn iterator(
    db: &Connection,
    ctx: &Context,
    stream: &Stream,
    input: &Value,
) -> Result<Value, Error> {
    let after = starting_position(db, stream, input)?;
    Ok(
        json!({"ShardIterator":token(db,ctx,"iterator",json!({"StreamARN":stream.doc["StreamARN"],"id":stream.id,"shard":required(input,"ShardId")?,"after":after}))?}),
    )
}

pub(super) fn starting_position(
    db: &Connection,
    stream: &Stream,
    input: &Value,
) -> Result<i64, Error> {
    let shard = required(input, "ShardId")?;
    let exists: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM kinesis_shards WHERE stream=?1 AND shard=?2)",
        params![stream.id, shard],
        |r| r.get(0),
    )?;
    if !exists {
        return Err(Error::new("ResourceNotFoundException", "Shard not found"));
    }
    let kind = required(input, "ShardIteratorType")?;
    if input.get("Timestamp").is_some() && kind != "AT_TIMESTAMP"
        || input.get("StartingSequenceNumber").is_some()
            && !matches!(kind, "AT_SEQUENCE_NUMBER" | "AFTER_SEQUENCE_NUMBER")
    {
        return Err(invalid("Iterator position does not match its type"));
    }
    let latest = || -> Result<i64, Error> {
        Ok(db.query_row(
            "SELECT COALESCE(max(seq),0) FROM kinesis_records WHERE stream=?1 AND shard=?2",
            params![stream.id, shard],
            |r| r.get(0),
        )?)
    };
    let after = match kind {
        "TRIM_HORIZON" => 0,
        "LATEST" => latest()?,
        "AT_SEQUENCE_NUMBER" | "AFTER_SEQUENCE_NUMBER" => {
            let seq = parse_sequence(required(input, "StartingSequenceNumber")?)?;
            let exists:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM kinesis_records WHERE stream=?1 AND shard=?2 AND seq=?3)",params![stream.id,shard,seq],|r|r.get(0))?;
            let start: String = db.query_row("SELECT json_extract(document,'$.SequenceNumberRange.StartingSequenceNumber') FROM kinesis_shards WHERE stream=?1 AND shard=?2", params![stream.id,shard], |r|r.get(0))?;
            // Zero is the local checkpoint before any record, including an empty child shard.
            if !exists && seq != 0 && seq != parse_sequence(&start)? {
                return Err(invalid(
                    "Sequence number does not belong to a retained record or shard starting position",
                ));
            }
            if kind == "AT_SEQUENCE_NUMBER" {
                seq - 1
            } else {
                seq
            }
        }
        "AT_TIMESTAMP" => {
            let timestamp = input["Timestamp"]
                .as_f64()
                .filter(|v| v.is_finite() && *v >= 0.0 && *v <= now())
                .ok_or_else(|| invalid("Timestamp must not be in the future"))?;
            let first: Option<i64> = db.query_row(
                "SELECT min(seq) FROM kinesis_records WHERE stream=?1 AND shard=?2 AND arrival>=?3",
                params![stream.id, shard, timestamp],
                |r| r.get(0),
            )?;
            first.map(|v| v - 1).unwrap_or(latest()?)
        }
        _ => return Err(invalid("Invalid ShardIteratorType")),
    };
    Ok(after)
}
pub(super) fn get(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    decryption: Option<&encryption::Decryption>,
) -> Result<Value, Error> {
    let mut saved = untoken(db, ctx, "iterator", required(input, "ShardIterator")?)?;
    let stream = load(db, ctx, &saved)?;
    if stream.id != saved["id"].as_i64().unwrap_or(-1) {
        return Err(invalid("Stream was replaced"));
    }
    if input
        .get("StreamARN")
        .is_some_and(|v| v != &stream.doc["StreamARN"])
    {
        return Err(invalid("StreamARN does not match iterator"));
    }
    let limit = number(input, "Limit", 10000, 1, 10000)?;
    let after = saved["after"]
        .as_i64()
        .ok_or_else(|| Error::internal("Invalid saved iterator"))?;
    let shard = required(&saved, "shard")?.to_owned();
    let (mut result, position) = read_prepared(
        db,
        ctx,
        &stream,
        &shard,
        after,
        limit,
        10 * 1024 * 1024,
        decryption,
    )?;
    saved["after"] = json!(position);
    result["NextShardIterator"] = if result.get("ChildShards").is_some() {
        Value::Null
    } else {
        json!(token(db, ctx, "iterator", saved)?)
    };
    metrics::read(db,ctx,&stream,&shard,&result,true)?;
    Ok(result)
}

pub(super) fn read_prepared(
    db: &Connection,
    ctx: &Context,
    stream: &Stream,
    shard: &str,
    after: i64,
    limit: u64,
    max_bytes: usize,
    decryption: Option<&encryption::Decryption>,
) -> Result<(Value, i64), Error> {
    let cutoff = now() - stream.doc["RetentionPeriodHours"].as_f64().unwrap_or(24.0) * 3600.0;
    db.execute(
        "DELETE FROM kinesis_records WHERE stream=?1 AND arrival<?2",
        params![stream.id, cutoff],
    )?;
    let mut stmt=db.prepare("SELECT seq,partition_key,data,arrival,kms_key FROM kinesis_records WHERE stream=?1 AND shard=?2 AND seq>?3 ORDER BY seq LIMIT ?4")?;
    let mut rows = stmt.query(params![stream.id, shard, after, limit as i64])?;
    let mut size = 0;
    let mut records = vec![];
    let mut position = after;
    let mut arrival = now();
    while let Some(row) = rows.next()? {
        let data: Vec<u8> = row.get(2)?;
        let key: String = row.get(1)?;
        let kms_key: Option<String> = row.get(4)?;
        let data = encryption::decrypt_prepared(
            db,
            ctx,
            required(&stream.doc, "StreamARN")?,
            shard,
            row.get(0)?,
            &key,
            data,
            kms_key.as_deref(),
            decryption,
        )?;
        size += data.len() + key.len();
        if size > max_bytes && !records.is_empty() {
            break;
        }
        position = row.get(0)?;
        arrival = row.get(3)?;
        records.push(json!({"SequenceNumber":sequence(position),"PartitionKey":key,"Data":STANDARD.encode(data),"ApproximateArrivalTimestamp":arrival,"EncryptionType":if kms_key.is_some(){"KMS"}else{"NONE"}}));
    }
    let latest: f64 = db.query_row(
        "SELECT COALESCE(max(arrival),?3) FROM kinesis_records WHERE stream=?1 AND shard=?2",
        params![stream.id, shard, arrival],
        |r| r.get(0),
    )?;
    let remaining: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM kinesis_records WHERE stream=?1 AND shard=?2 AND seq>?3)",
        params![stream.id, shard, position],
        |r| r.get(0),
    )?;
    let closed: bool = db.query_row(
        "SELECT closed IS NOT NULL FROM kinesis_shards WHERE stream=?1 AND shard=?2",
        params![stream.id, shard],
        |r| r.get(0),
    )?;
    if closed && !remaining {
        let children: Vec<_> = shards(db,stream.id)?.into_iter().filter(|s|s["ParentShardId"]==shard || s["AdjacentParentShardId"]==shard).map(|s| {
            let parents: Vec<_> = ["ParentShardId","AdjacentParentShardId"].into_iter().filter_map(|key|s.get(key).cloned()).collect();
            json!({"ShardId":s["ShardId"],"ParentShards":parents,"HashKeyRange":s["HashKeyRange"]})
        }).collect();
        return Ok((
            json!({"Records":records,"ChildShards":children,"MillisBehindLatest":0}),
            position,
        ));
    }
    Ok((
        json!({"Records":records,"MillisBehindLatest":((latest-arrival).max(0.0)*1000.0) as u64}),
        position,
    ))
}
