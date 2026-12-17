//! DynamoDB change records, retained independently of their source table.
use super::*;

fn missing() -> Error {
    Error::new(
        "ResourceNotFoundException",
        "Stream or shard does not exist in this account and region",
    )
}
fn sequence(seq: i64) -> String {
    format!("{seq:021}")
}
pub(crate) fn prune(db: &Connection) -> Result<(), Error> {
    let cutoff = now() - 86400.0;
    db.execute("UPDATE dynamodb_streams SET trimmed=max(trimmed,COALESCE((SELECT max(seq) FROM dynamodb_stream_records WHERE stream=dynamodb_streams.id AND created<?1 AND seq<COALESCE((SELECT min(seq) FROM dynamodb_stream_records WHERE stream=dynamodb_streams.id AND created>=?1),9223372036854775807)),0))",[cutoff])?;
    db.execute(
        "DELETE FROM dynamodb_stream_records WHERE created<?1",
        [cutoff],
    )?;
    db.execute("DELETE FROM dynamodb_streams WHERE closed<?1", [cutoff])?;
    db.execute(
        "DELETE FROM dynamodb_stream_tokens WHERE expires<?1",
        [now()],
    )?;
    Ok(())
}
pub(super) fn configure(
    db: &Connection,
    ctx: &Context,
    table: &mut Table,
    input: &Value,
) -> Result<(), Error> {
    let Some(spec) = input.get("StreamSpecification") else {
        return Ok(());
    };
    let enabled = spec["StreamEnabled"]
        .as_bool()
        .ok_or_else(|| invalid("StreamEnabled must be a boolean"))?;
    let current = table.description["StreamSpecification"]["StreamEnabled"] == true;
    if !enabled {
        let global: bool=db.query_row("SELECT EXISTS(SELECT 1 FROM dynamodb_global_replicas WHERE table_id=?1)",[table.id],|r|r.get(0))?;
        if global {return Err(invalid("Cannot disable streams on a global table"));}
        close(db, table)?;
        if table.description.get("StreamSpecification").is_none() {
            table.description["StreamSpecification"] = json!({});
        }
        table.description["StreamSpecification"]["StreamEnabled"] = json!(false);
        return Ok(());
    }
    let view = required(spec, "StreamViewType")?;
    if !matches!(
        view,
        "KEYS_ONLY" | "NEW_IMAGE" | "OLD_IMAGE" | "NEW_AND_OLD_IMAGES"
    ) {
        return Err(invalid("Invalid StreamViewType"));
    }
    if current {
        if table.description["StreamSpecification"]["StreamViewType"] != view {
            return Err(invalid("Disable the stream before changing StreamViewType"));
        }
        return Ok(());
    }
    let previous:Option<f64>=db.query_row("SELECT max(json_extract(document,'$.CreationRequestDateTime')) FROM dynamodb_streams WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,table.description["TableName"].as_str()],|r|r.get(0))?;
    let millis = (now() * 1000.0) as i64;
    let millis = millis.max(
        previous
            .map(|v| (v * 1000.0).round() as i64 + 1)
            .unwrap_or(0),
    );
    let label = chrono::DateTime::from_timestamp_millis(millis)
        .expect("clock")
        .format("%Y-%m-%dT%H:%M:%S%.3f")
        .to_string();
    let arn = format!(
        "{}/stream/{label}",
        required(&table.description, "TableArn")?
    );
    let shard = format!("shardId-{millis:020}-{}", uuid::Uuid::new_v4().simple());
    let first:i64=db.query_row("SELECT COALESCE((SELECT seq FROM sqlite_sequence WHERE name='dynamodb_stream_records'),0)+1",[],|r|r.get(0))?;
    let doc = json!({"StreamArn":arn,"StreamLabel":label,"StreamStatus":"ENABLED","StreamViewType":view,"CreationRequestDateTime":millis as f64/1000.0,"TableName":table.description["TableName"],"KeySchema":table.description["KeySchema"],"Shards":[{"ShardId":shard,"SequenceNumberRange":{"StartingSequenceNumber":sequence(first)}}]});
    db.execute("INSERT INTO dynamodb_streams(table_id,account,region,name,arn,document) VALUES(?1,?2,?3,?4,?5,?6)",params![table.id,resource_account(ctx,&arn)?,ctx.region,table.description["TableName"].as_str(),arn,doc.to_string()])?;
    table.description["StreamSpecification"] = spec.clone();
    table.description["LatestStreamArn"] = json!(arn);
    table.description["LatestStreamLabel"] = json!(label);
    Ok(())
}
pub(super) fn close(db: &Connection, table: &Table) -> Result<(), Error> {
    let row: Option<(i64, String)> = db
        .query_row(
            "SELECT id,document FROM dynamodb_streams WHERE table_id=?1 AND closed IS NULL",
            [table.id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    if let Some((id, doc)) = row {
        let mut doc: Value = serde_json::from_str(&doc)?;
        let end: i64 = db.query_row(
            "SELECT max(trimmed,last_seq) FROM dynamodb_streams WHERE id=?1",
            [id],
            |r| r.get(0),
        )?;
        let first = required(
            &doc["Shards"][0]["SequenceNumberRange"],
            "StartingSequenceNumber",
        )?
        .parse::<i64>()
        .map_err(|_| Error::internal("Invalid stream sequence range"))?;
        let end = end.max(first);
        doc["StreamStatus"] = json!("DISABLED");
        doc["Shards"][0]["SequenceNumberRange"]["EndingSequenceNumber"] = json!(sequence(end));
        db.execute(
            "UPDATE dynamodb_streams SET document=?2,closed=?3 WHERE id=?1",
            params![id, doc.to_string(), now()],
        )?;
    }
    Ok(())
}
pub(super) fn emit(db: &Connection, table: &Table, key: &str, old: Option<&Value>, new: Option<&Value>, ttl: bool) -> Result<(), Error> {
    record(db, table, key, old, new, ttl)?;
    super::global::replicate(db, table, key, new)
}
pub(super) fn record(
    db: &Connection,
    table: &Table,
    key: &str,
    old: Option<&Value>,
    new: Option<&Value>,
    ttl: bool,
) -> Result<(), Error> {
    let unchanged = match (
        old.and_then(Value::as_object),
        new.and_then(Value::as_object),
    ) {
        (Some(old), Some(new)) => {
            old.len() == new.len()
                && old.iter().all(|(key, value)| {
                    new.get(key)
                        .is_some_and(|other| expressions::equal(value, other))
                })
        }
        (None, None) => true,
        _ => false,
    };
    if unchanged {
        return Ok(());
    }
    super::kinesis::emit(db, table, key, old, new, ttl)?;
    if table.description["StreamSpecification"]["StreamEnabled"] != true {
        return Ok(());
    }
    let (stream, region, doc): (i64, String, String) = db.query_row(
        "SELECT id,region,document FROM dynamodb_streams WHERE table_id=?1 AND closed IS NULL",
        [table.id],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?;
    let doc: Value = serde_json::from_str(&doc)?;
    let view = required(&doc, "StreamViewType")?;
    let mut keys: Value = serde_json::from_str(key)?;
    let mut size = values::item(&mut keys)?;
    let at = now();
    let mut data =
        json!({"Keys":keys,"ApproximateCreationDateTime":at.floor(),"StreamViewType":view});
    for (name, image, enabled) in [
        (
            "OldImage",
            old,
            matches!(view, "OLD_IMAGE" | "NEW_AND_OLD_IMAGES"),
        ),
        (
            "NewImage",
            new,
            matches!(view, "NEW_IMAGE" | "NEW_AND_OLD_IMAGES"),
        ),
    ] {
        if enabled && let Some(image) = image {
            let mut image = image.clone();
            size += values::item(&mut image)?;
            data[name] = image;
        }
    }
    data["SizeBytes"] = json!(size);
    let mut event = json!({"eventID":uuid::Uuid::new_v4().simple().to_string(),"eventName":if old.is_none(){"INSERT"}else if new.is_none(){"REMOVE"}else{"MODIFY"},"eventVersion":"1.1","eventSource":"aws:dynamodb","awsRegion":region,"dynamodb":data});
    if ttl {
        event["userIdentity"] = json!({"Type":"Service","PrincipalId":"dynamodb.amazonaws.com"});
    }
    db.execute(
        "INSERT INTO dynamodb_stream_records(stream,document,created,size) VALUES(?1,'{}',?2,?3)",
        params![stream, at, size as i64],
    )?;
    let seq = db.last_insert_rowid();
    db.execute(
        "UPDATE dynamodb_streams SET last_seq=?2 WHERE id=?1",
        params![stream, seq],
    )?;
    event["dynamodb"]["SequenceNumber"] = json!(sequence(seq));
    db.execute(
        "UPDATE dynamodb_stream_records SET document=?2 WHERE seq=?1",
        params![seq, event.to_string()],
    )?;
    Ok(())
}
pub(super) fn load(db: &Connection, ctx: &Context, arn: &str) -> Result<(i64, Value, i64), Error> {
    let (id,doc,trimmed):(i64,String,i64)=db.query_row("SELECT id,document,trimmed FROM dynamodb_streams WHERE account=?1 AND region=?2 AND arn=?3",params![resource_account(ctx,arn)?,ctx.region,arn],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?.ok_or_else(missing)?;
    Ok((id, serde_json::from_str(&doc)?, trimmed))
}
fn token(db: &Connection, ctx: &Context, stream: i64, position: i64) -> Result<String, Error> {
    let token = uuid::Uuid::new_v4().to_string();
    db.execute("INSERT INTO dynamodb_stream_tokens(token,account,region,stream,position,expires) VALUES(?1,?2,?3,?4,?5,?6)",params![token,ctx.account,ctx.region,stream,position,now()+900.0])?;
    Ok(token)
}
/// Serve the DynamoDB Streams JSON 1.0 API using the same account/region state as DynamoDB.
pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    expire(store)?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    authorization::check(&tx, ctx, action, input)?;
    prune(&tx)?;
    let result = match action {
        "ListStreams" => {
            let count = limit(input, "Limit", 100, 100)?;
            let table = input["TableName"].as_str();
            let start = input["ExclusiveStartStreamArn"].as_str().unwrap_or("");
            if !start.is_empty() {
                load(&tx, ctx, start)?;
            }
            let mut stmt=tx.prepare("SELECT document FROM dynamodb_streams WHERE account=?1 AND region=?2 AND (?3 IS NULL OR name=?3) AND arn>?4 ORDER BY arn LIMIT ?5")?;
            let rows = stmt
                .query_map(
                    params![ctx.account, ctx.region, table, start, count + 1],
                    |r| r.get::<_, String>(0),
                )?
                .collect::<Result<Vec<_>, _>>()?;
            let mut streams=rows.into_iter().map(|doc|{
                let doc:Value=serde_json::from_str(&doc)?;
                Ok(json!({"StreamArn":doc["StreamArn"],"StreamLabel":doc["StreamLabel"],"TableName":doc["TableName"]}))
            }).collect::<Result<Vec<_>,Error>>()?;
            let mut result = json!({});
            if streams.len() > count as usize {
                streams.pop();
                result["LastEvaluatedStreamArn"] =
                    streams.last().expect("page")["StreamArn"].clone();
            }
            result["Streams"] = json!(streams);
            result
        }
        "DescribeStream" => {
            limit(input, "Limit", 100, 100)?;
            let (_, mut doc, _) = load(&tx, ctx, required(input, "StreamArn")?)?;
            if let Some(start) = input.get("ExclusiveStartShardId") {
                if input.get("ShardFilter").is_some() {
                    return Err(invalid(
                        "ShardFilter cannot be combined with ExclusiveStartShardId",
                    ));
                }
                if doc["Shards"][0]["ShardId"] != *start {
                    return Err(missing());
                }
                doc["Shards"] = json!([]);
            } else if let Some(filter) = input.get("ShardFilter") {
                if !matches!(
                    filter["Type"].as_str(),
                    Some("CHILD_SHARDS" | "AFTER_SHARD_ID")
                ) {
                    return Err(invalid("Invalid ShardFilter type"));
                }
                if doc["Shards"][0]["ShardId"] != filter["ShardId"] {
                    return Err(missing());
                }
                doc["Shards"] = json!([]);
            }
            json!({"StreamDescription":doc})
        }
        "GetShardIterator" => {
            let (id, doc, trimmed) = load(&tx, ctx, required(input, "StreamArn")?)?;
            if doc["Shards"][0]["ShardId"] != input["ShardId"] {
                return Err(missing());
            }
            let kind = required(input, "ShardIteratorType")?;
            let position = match kind {
                "TRIM_HORIZON" | "LATEST" => {
                    if input.get("SequenceNumber").is_some() {
                        return Err(invalid(
                            "SequenceNumber is only valid for sequence iterators",
                        ));
                    }
                    if kind == "TRIM_HORIZON" {
                        trimmed
                    } else {
                        tx.query_row("SELECT max(?2,COALESCE(max(seq),0)) FROM dynamodb_stream_records WHERE stream=?1",params![id,trimmed],|r|r.get(0))?
                    }
                }
                "AT_SEQUENCE_NUMBER" | "AFTER_SEQUENCE_NUMBER" => {
                    let number = required(input, "SequenceNumber")?;
                    if !(21..=40).contains(&number.len())
                        || !number.bytes().all(|c| c.is_ascii_digit())
                    {
                        return Err(invalid("Invalid SequenceNumber"));
                    }
                    let seq = number.parse::<i64>().ok();
                    let bounds = &doc["Shards"][0]["SequenceNumberRange"];
                    let first = required(bounds, "StartingSequenceNumber")?
                        .parse::<i64>()
                        .map_err(|_| Error::internal("Invalid shard range"))?;
                    let end = bounds["EndingSequenceNumber"]
                        .as_str()
                        .and_then(|v| v.parse::<i64>().ok());
                    if seq.is_some_and(|seq| seq < first)
                        || end.is_some_and(|end| seq.is_none_or(|seq| seq > end))
                    {
                        return Err(invalid("Invalid SequenceNumber for the shard"));
                    }
                    if seq.is_some_and(|seq| seq <= trimmed) {
                        return Err(Error::new(
                            "TrimmedDataAccessException",
                            "The requested records have expired",
                        ));
                    }
                    match seq {
                        Some(seq) if kind == "AT_SEQUENCE_NUMBER" => seq - 1,
                        Some(seq) => seq,
                        None => i64::MAX,
                    }
                }
                _ => return Err(invalid("Invalid ShardIteratorType")),
            };
            json!({"ShardIterator":token(&tx,ctx,id,position)?})
        }
        "GetRecords" => {
            let count = limit(input, "Limit", 1000, 1000)?;
            let iterator = required(input, "ShardIterator")?;
            let row:Option<(i64,i64,String,String)>=tx.query_row("SELECT stream,position,account,region FROM dynamodb_stream_tokens WHERE token=?1",[iterator],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
            let (stream, mut position, account, region) = row.ok_or_else(|| {
                Error::new(
                    "ExpiredIteratorException",
                    "The shard iterator has expired or is invalid",
                )
            })?;
            if account != ctx.account || region != ctx.region {
                return Err(missing());
            }
            let (trimmed, closed): (i64, bool) = tx.query_row(
                "SELECT trimmed,closed IS NOT NULL FROM dynamodb_streams WHERE id=?1",
                [stream],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            if position < trimmed {
                return Err(Error::new(
                    "TrimmedDataAccessException",
                    "The requested records have expired",
                ));
            }
            let mut stmt=tx.prepare("SELECT seq,document,size FROM dynamodb_stream_records WHERE stream=?1 AND seq>?2 ORDER BY seq LIMIT ?3")?;
            let mut rows = stmt.query(params![stream, position, count])?;
            let mut records = Vec::new();
            let mut size = 0i64;
            while let Some(row) = rows.next()? {
                let bytes: i64 = row.get(2)?;
                if size + bytes > 1024 * 1024 {
                    break;
                }
                size += bytes;
                position = row.get(0)?;
                records.push(serde_json::from_str::<Value>(&row.get::<_, String>(1)?)?);
            }
            drop(rows);
            drop(stmt);
            let mut result = json!({"Records":records});
            let remaining: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM dynamodb_stream_records WHERE stream=?1 AND seq>?2)",
                params![stream, position],
                |r| r.get(0),
            )?;
            if !closed || remaining {
                result["NextShardIterator"] = json!(token(&tx, ctx, stream, position)?);
            }
            result
        }
        _ => return Err(Error::unsupported(action)),
    };
    tx.commit()?;
    Ok(result)
}
