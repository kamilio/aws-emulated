//! DynamoDB change capture and its transactionally acknowledged native Kinesis outbox.
use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use sha2::{Digest, Sha256};

fn context(table: &Table) -> Result<Context, Error> {
    let arn = required(&table.description, "TableArn")?;
    let parts: Vec<_> = arn.splitn(6, ':').collect();
    if parts.len() != 6 {
        return Err(invalid("Invalid stored table ARN"));
    }
    Ok(Context {
        account: parts[4].into(),
        region: parts[3].into(),
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    })
}

pub(super) fn handle(
    db: &Connection,
    table: &Table,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let previous: Option<(String, String, String, String)> = db.query_row(
        "SELECT stream_arn,status,precision,description FROM dynamodb_kinesis_destinations WHERE table_id=?1", [table.id],
        |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?))).optional()?;
    let name = &table.description["TableName"];
    if action == "DescribeKinesisStreamingDestination" {
        let destinations=previous.map(|(arn,status,precision,description)|json!({"StreamArn":arn,"DestinationStatus":status,"ApproximateCreationDateTimePrecision":precision,"DestinationStatusDescription":description})).into_iter().collect::<Vec<_>>();
        return Ok(json!({"TableName":name,"KinesisDataStreamDestinations":destinations}));
    }
    #[cfg(not(feature = "kinesis"))]
    {
        let _ = (db, input);
        Err(Error::unsupported(
            "DynamoDB streaming requires the native Kinesis service",
        ))
    }
    #[cfg(feature = "kinesis")]
    {
        let ctx = context(table)?;
        let stream_arn = required(input, "StreamArn")?;
        let parts: Vec<_> = stream_arn.splitn(6, ':').collect();
        if parts.len() != 6
            || parts[1] != ctx.partition()
            || parts[2] != "kinesis"
            || parts[3] != ctx.region
            || parts[4] != ctx.account
            || !parts[5].starts_with("stream/")
        {
            return Err(invalid(
                "Kinesis destination must be a stream in the table's account and region",
            ));
        }
        let config = if action == "UpdateKinesisStreamingDestination" {
            "UpdateKinesisStreamingConfiguration"
        } else {
            "EnableKinesisStreamingConfiguration"
        };
        let precision = match input.get(config) {
            Some(value) => {
                let object = value
                    .as_object()
                    .ok_or_else(|| invalid("Streaming configuration must be an object"))?;
                if object
                    .keys()
                    .any(|key| key != "ApproximateCreationDateTimePrecision")
                {
                    return Err(invalid("Unknown streaming configuration field"));
                }
                match value.get("ApproximateCreationDateTimePrecision") {
                    Some(value) => value
                        .as_str()
                        .filter(|v| matches!(*v, "MILLISECOND" | "MICROSECOND"))
                        .ok_or_else(|| {
                            invalid("Timestamp precision must be MILLISECOND or MICROSECOND")
                        })?,
                    None => "MILLISECOND",
                }
            }
            None => "MILLISECOND",
        };
        let status = match action {
            "EnableKinesisStreamingDestination" => {
                if previous.as_ref().is_some_and(|(_, status, _, _)| {
                    status != "DISABLED" && status != "ENABLE_FAILED"
                }) {
                    return Err(Error::new(
                        "ResourceInUseException",
                        "The table already has an enabled Kinesis destination",
                    ));
                }
                let (stream_id, stream) =
                    crate::kinesis::stream_description(db, &ctx, &json!({"StreamARN":stream_arn}))?;
                if stream["StreamStatus"] != "ACTIVE" {
                    return Err(Error::new(
                        "ResourceInUseException",
                        "Kinesis stream must be ACTIVE",
                    ));
                }
                // Re-enabling starts a fresh capture window; expired backlog cannot
                // immediately disable the same stream generation again.
                db.execute(
                    "DELETE FROM dynamodb_kinesis_records WHERE table_id=?1 AND created<?2",
                    params![table.id, now() - 168.0 * 3600.0],
                )?;
                db.execute("INSERT INTO dynamodb_kinesis_destinations(table_id,stream_arn,stream_id,status,precision,description) VALUES(?1,?2,?3,'ENABLING',?4,'') ON CONFLICT(table_id) DO UPDATE SET stream_arn=excluded.stream_arn,stream_id=excluded.stream_id,status='ENABLING',precision=excluded.precision,pending_precision=NULL,description=''",params![table.id,stream_arn,stream_id,precision])?;
                "ENABLING"
            }
            "UpdateKinesisStreamingDestination" | "DisableKinesisStreamingDestination" => {
                let Some((arn, status, _, _)) =
                    previous.as_ref().filter(|(arn, _, _, _)| arn == stream_arn)
                else {
                    return Err(Error::new(
                        "ResourceNotFoundException",
                        "Kinesis destination does not exist for this table",
                    ));
                };
                let _ = arn;
                if status != "ACTIVE" {
                    return Err(Error::new(
                        "ResourceInUseException",
                        "Kinesis destination must be ACTIVE",
                    ));
                }
                if action == "UpdateKinesisStreamingDestination" {
                    if input.get(config).is_none() {
                        return Err(invalid("UpdateKinesisStreamingConfiguration is required"));
                    }
                    db.execute("UPDATE dynamodb_kinesis_destinations SET status='UPDATING',pending_precision=?2,description='' WHERE table_id=?1",params![table.id,precision])?;
                    "UPDATING"
                } else {
                    db.execute("UPDATE dynamodb_kinesis_destinations SET status='DISABLING',pending_precision=NULL,description='' WHERE table_id=?1",[table.id])?;
                    "DISABLING"
                }
            }
            _ => return Err(Error::unsupported(action)),
        };
        let mut result =
            json!({"TableName":name,"StreamArn":stream_arn,"DestinationStatus":status});
        if action != "DisableKinesisStreamingDestination" {
            result[config] = json!({"ApproximateCreationDateTimePrecision":precision});
        }
        Ok(result)
    }
}

// Kinesis CDC has an additional base64 layer inside typed binary values, including
// binary attributes nested inside maps/lists and binary sets (AWS kds.html).
fn encode_binary(value: &mut Value) {
    let Some(map) = value.as_object_mut() else {
        return;
    };
    if let Some(value) = map.get_mut("B") {
        if let Some(text) = value.as_str() {
            *value = json!(STANDARD.encode(text.as_bytes()));
        }
    } else if let Some(values) = map.get_mut("BS").and_then(Value::as_array_mut) {
        for value in values {
            if let Some(text) = value.as_str() {
                *value = json!(STANDARD.encode(text.as_bytes()));
            }
        }
    } else if let Some(values) = map.get_mut("M").and_then(Value::as_object_mut) {
        for value in values.values_mut() {
            encode_binary(value);
        }
    } else if let Some(values) = map.get_mut("L").and_then(Value::as_array_mut) {
        for value in values {
            encode_binary(value);
        }
    }
}
fn image(value: &Value) -> Value {
    let mut value = value.clone();
    if let Some(map) = value.as_object_mut() {
        for value in map.values_mut() {
            encode_binary(value);
        }
    }
    value
}

pub(super) fn emit(
    db: &Connection,
    table: &Table,
    key: &str,
    old: Option<&Value>,
    new: Option<&Value>,
    ttl: bool,
) -> Result<(), Error> {
    let destination:Option<(String,i64,String)>=db.query_row("SELECT stream_arn,stream_id,precision FROM dynamodb_kinesis_destinations WHERE table_id=?1 AND status IN ('ACTIVE','UPDATING')",[table.id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    let Some((arn, stream_id, precision)) = destination else {
        return Ok(());
    };
    let ctx = context(table)?;
    let keys: Value = serde_json::from_str(key)?;
    let at = chrono::Utc::now();
    let mut data = json!({"Keys":image(&keys),"ApproximateCreationDateTime":if precision=="MICROSECOND"{at.timestamp_micros()}else{at.timestamp_millis()},"ApproximateCreationDateTimePrecision":precision});
    let mut sized_keys = keys.clone();
    let mut size = values::item(&mut sized_keys)?;
    for (field, value) in [("OldImage", old), ("NewImage", new)] {
        if let Some(value) = value {
            let mut sized = value.clone();
            size += values::item(&mut sized)?;
            data[field] = image(value);
        }
    }
    data["SizeBytes"] = json!(size);
    let mut event = json!({"eventID":uuid::Uuid::new_v4().simple().to_string(),"eventName":if old.is_none(){"INSERT"}else if new.is_none(){"REMOVE"}else{"MODIFY"},"eventVersion":"1.1","eventSource":"aws:dynamodb","awsRegion":ctx.region,"tableName":table.description["TableName"],"dynamodb":data});
    if ttl {
        event["userIdentity"] = json!({"type":"Service","principalId":"dynamodb.amazonaws.com"});
    }
    // Hashing the complete primary key gives all versions of an item the same
    // bounded Kinesis partition key, even when the DynamoDB key is 2KB or binary.
    let partition = format!("{:x}", Sha256::digest(key.as_bytes()));
    db.execute("INSERT INTO dynamodb_kinesis_records(table_id,stream_arn,stream_id,partition_key,document,created) VALUES(?1,?2,?3,?4,?5,?6)",params![table.id,arn,stream_id,partition,event.to_string(),at.timestamp_micros() as f64/1_000_000.0])?;
    Ok(())
}

/// Visit at most ten destinations and deliver up to 100 records each, committing Kinesis appends
/// and acknowledgements together. A failed target never prevents another draining.
#[cfg(feature = "kinesis")]
pub fn deliver_pending(store: &Store) -> Result<usize, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let destinations = {
        let mut query=tx.prepare("SELECT d.table_id,t.description,t.tags,d.stream_arn,d.stream_id,d.status FROM dynamodb_kinesis_destinations d JOIN dynamodb_tables t ON t.id=d.table_id WHERE d.status IN ('ENABLING','UPDATING','DISABLING') OR (d.status='ACTIVE' AND EXISTS(SELECT 1 FROM dynamodb_kinesis_records r WHERE r.table_id=d.table_id AND r.stream_id=d.stream_id)) ORDER BY d.last_attempt,d.table_id LIMIT 10")?;
        query
            .query_map([], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, i64>(4)?,
                    r.get::<_, String>(5)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    let mut delivered = 0;
    for (id, description, tags, arn, stream_id, status) in destinations {
        tx.execute(
            "UPDATE dynamodb_kinesis_destinations SET last_attempt=?2 WHERE table_id=?1",
            params![id, chrono::Utc::now().timestamp_micros()],
        )?;
        let table = Table {
            id,
            description: serde_json::from_str(&description)?,
            tags: serde_json::from_str(&tags)?,
        };
        let ctx = context(&table)?;
        let oldest:Option<f64>=tx.query_row("SELECT created FROM dynamodb_kinesis_records WHERE table_id=?1 AND stream_id=?2 ORDER BY seq LIMIT 1",params![id,stream_id],|r|r.get(0)).optional()?;
        if oldest.is_some_and(|created| now() - created > 168.0 * 3600.0) {
            tx.execute("UPDATE dynamodb_kinesis_destinations SET status='DISABLED',pending_precision=NULL,description='Replication disabled because the oldest pending record exceeds 168 hours' WHERE table_id=?1",[id])?;
            continue;
        }
        let target = crate::kinesis::stream_description(&tx, &ctx, &json!({"StreamARN":arn}));
        let maximum = match target {
            Ok((current, doc)) if current == stream_id => {
                doc["MaxRecordSizeInKiB"].as_u64().unwrap_or(1024) as usize * 1024
            }
            Ok(_) => {
                tx.execute("UPDATE dynamodb_kinesis_destinations SET status='DISABLED',pending_precision=NULL,description='Kinesis stream was recreated; undeliverable records are retained for the original stream identity' WHERE table_id=?1",[id])?;
                continue;
            }
            Err(error) => {
                let status = if error.code == "ResourceNotFoundException" {
                    "DISABLED"
                } else {
                    status.as_str()
                };
                tx.execute("UPDATE dynamodb_kinesis_destinations SET status=?2,description=?3 WHERE table_id=?1",params![id,status,format!("Kinesis destination unavailable; queued records retained: {}",error.message)])?;
                continue;
            }
        };
        if status == "ENABLING" {
            tx.execute("UPDATE dynamodb_kinesis_destinations SET status='ACTIVE',description='' WHERE table_id=?1",[id])?;
        }
        if status == "UPDATING" {
            tx.execute("UPDATE dynamodb_kinesis_destinations SET status='ACTIVE',precision=COALESCE(pending_precision,precision),pending_precision=NULL,description='' WHERE table_id=?1",[id])?;
        }
        let mut description = String::new();
        let mut skipped = 0;
        for _ in 0..100 {
            let row:Option<(i64,String,String)>=tx.query_row("SELECT seq,partition_key,document FROM dynamodb_kinesis_records WHERE table_id=?1 AND stream_arn=?2 AND stream_id=?3 ORDER BY seq LIMIT 1",params![id,arn,stream_id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
            let Some((seq, partition, document)) = row else {
                break;
            };
            tx.execute_batch("SAVEPOINT dynamodb_kinesis_delivery")?;
            let oversized = document.len() + partition.len() > maximum;
            let result = (|| -> Result<(), Error> {
                if !oversized {
                    crate::kinesis::put_record(
                        &tx,
                        &ctx,
                        &json!({"StreamARN":arn,"PartitionKey":partition,"Data":STANDARD.encode(document.as_bytes())}),
                    )?;
                }
                tx.execute("DELETE FROM dynamodb_kinesis_records WHERE seq=?1", [seq])?;
                Ok(())
            })();
            match result {
                Ok(_) => {
                    tx.execute_batch("RELEASE dynamodb_kinesis_delivery")?;
                    delivered += 1;
                    if oversized {
                        skipped += 1;
                    }
                }
                Err(error) => {
                    tx.execute_batch(
                        "ROLLBACK TO dynamodb_kinesis_delivery; RELEASE dynamodb_kinesis_delivery",
                    )?;
                    description = format!(
                        "Delivery will retry; queued records retained: {}",
                        error.message
                    );
                    break;
                }
            }
        }
        if skipped > 0 && description.is_empty() {
            description = format!(
                "Skipped {skipped} records exceeding the Kinesis maximum record size; subsequent records continue"
            );
        }
        tx.execute("UPDATE dynamodb_kinesis_destinations SET description=?2 WHERE table_id=?1 AND description!=?2",params![id,description])?;
        if status == "DISABLING" {
            tx.execute("UPDATE dynamodb_kinesis_destinations SET status='DISABLED',description='' WHERE table_id=?1 AND NOT EXISTS(SELECT 1 FROM dynamodb_kinesis_records WHERE table_id=?1 AND stream_arn=?2 AND stream_id=?3)",params![id,arn,stream_id])?;
        }
    }
    tx.commit()?;
    Ok(delivered)
}
