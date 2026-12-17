//! Durable queue delivery state over the existing stream records, not a copy of their data.
use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};

pub(super) fn handles(action: &str, input: &Value) -> bool {
    matches!(
        action,
        "CreateQueue"
            | "DescribeQueue"
            | "UpdateQueue"
            | "DeleteQueue"
            | "ListQueues"
            | "ReceiveQueueRecords"
            | "ReceiveDeadLetterQueueRecords"
            | "AcknowledgeQueueRecords"
            | "AcknowledgeDeadLetterQueueRecords"
            | "UpdateQueueRecordsVisibility"
            | "UpdateDeadLetterQueueRecordsVisibility"
            | "RestoreDeadLetterQueueRecords"
    ) || matches!(
        action,
        "TagResource" | "UntagResource" | "ListTagsForResource"
    ) && input["ResourceARN"]
        .as_str()
        .is_some_and(|v| v.contains(":queue/"))
}
pub(super) fn settle(db: &Connection) -> Result<(), Error> {
    db.execute("DELETE FROM kinesis_queues WHERE ready<=?1 AND json_extract(document,'$.QueueStatus')='DELETING'",[now()])?;
    db.execute("UPDATE kinesis_queues SET document=json_set(document,'$.QueueStatus','ACTIVE','$.StreamConfigurationList[0].StartingPosition.Timestamp',start_time) WHERE ready<=?1 AND json_extract(document,'$.QueueStatus') IN ('CREATING','UPDATING')",[now()])?;
    Ok(())
}
fn attributes(input: &Value, mut current: Value) -> Result<Value, Error> {
    let fields = input
        .as_object()
        .ok_or_else(|| invalid("QueueAttributes must be an object"))?;
    for key in fields.keys() {
        if !matches!(
            key.as_str(),
            "VisibilityTimeoutSeconds" | "DeadLetterConfiguration"
        ) {
            return Err(invalid("Unknown queue attribute"));
        }
    }
    if input.get("VisibilityTimeoutSeconds").is_some() {
        current["VisibilityTimeoutSeconds"] =
            json!(number(input, "VisibilityTimeoutSeconds", 30, 0, 43200)?);
    }
    if let Some(dead) = input.get("DeadLetterConfiguration") {
        let kind = required(dead, "TargetType")?;
        current["DeadLetterConfiguration"] = match kind {
            "BUILT_IN" => {
                json!({"TargetType":kind,"MaxReceiveCount":number(dead,"MaxReceiveCount",0,1,1000)?})
            }
            "NONE" if dead.get("MaxReceiveCount").is_none() => json!({"TargetType":kind}),
            _ => {
                return Err(invalid(
                    "DeadLetterConfiguration requires BUILT_IN with MaxReceiveCount, or NONE",
                ));
            }
        };
    }
    Ok(current)
}
fn load_queue(
    db: &Connection,
    ctx: &Context,
    input: &Value,
) -> Result<(String, Stream, Value, Value), Error> {
    let arn = input
        .get("QueueARN")
        .or_else(|| input.get("ResourceARN"))
        .and_then(Value::as_str)
        .ok_or_else(|| invalid("QueueARN is required"))?;
    let row: Option<(String, String)> = db
        .query_row(
            "SELECT document,tags FROM kinesis_queues WHERE account=?1 AND region=?2 AND arn=?3",
            params![ctx.account, ctx.region, arn],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let (doc, tags) =
        row.ok_or_else(|| Error::new("ResourceNotFoundException", "Queue does not exist"))?;
    let doc: Value = serde_json::from_str(&doc)?;
    let stream = load(db, ctx, &doc["StreamConfigurationList"][0])?;
    Ok((arn.into(), stream, doc, serde_json::from_str(&tags)?))
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    settle(db)?;
    if action == "CreateQueue" {
        let name = required(input, "QueueName")?;
        if !valid_name(name) {
            return Err(invalid("Invalid QueueName"));
        }
        let configs = input["StreamConfigurationList"]
            .as_array()
            .filter(|v| v.len() == 1)
            .ok_or_else(|| invalid("A queue requires exactly one source stream"))?;
        let stream = load(db, ctx, &configs[0])?;
        if stream.doc["StreamModeDetails"]["StreamMode"] != "ON_DEMAND" {
            return Err(invalid("Queues require an on-demand stream"));
        }
        if stream.kms_remote {
            return Err(Error::unsupported(
                "Queue reads of independently encrypted Kinesis streams",
            ));
        }
        let limit = if capacity::account(db, ctx)?["Status"] == "DISABLED" {
            20
        } else {
            50
        };
        if stream.doc["ConsumerCount"].as_u64().unwrap_or(0) >= limit {
            return Err(Error::new(
                "LimitExceededException",
                "Stream registered-consumer limit reached",
            ));
        }
        if db.query_row("SELECT EXISTS(SELECT 1 FROM kinesis_queues WHERE account=?1 AND region=?2 AND name=?3)",params![ctx.account,ctx.region,name],|r|r.get::<_,bool>(0))? {return Err(Error::new("ResourceInUseException","Queue name already exists"));}
        let position = configs[0]
            .get("StartingPosition")
            .cloned()
            .unwrap_or(json!({"Type":"LATEST"}));
        let kind = required(&position, "Type")?;
        let clock = now();
        let cutoff = clock - stream.doc["RetentionPeriodHours"].as_f64().unwrap_or(24.0) * 3600.0;
        if kind != "AT_TIMESTAMP" && position.get("Timestamp").is_some() {
            return Err(invalid("Timestamp requires AT_TIMESTAMP"));
        }
        let (cursor,start)=match kind {
            "LATEST"=>(db.query_row("SELECT COALESCE(MAX(seq),0) FROM kinesis_records WHERE stream=?1",[stream.id],|r|r.get::<_,i64>(0))?,clock),
            "TRIM_HORIZON"=>(0,db.query_row("SELECT COALESCE(MIN(arrival),?2) FROM kinesis_records WHERE stream=?1 AND arrival>=?3",params![stream.id,clock,cutoff],|r|r.get::<_,f64>(0))?),
            "AT_TIMESTAMP"=>(0,position["Timestamp"].as_f64().filter(|v|v.is_finite()&&*v>=0.0&&*v<=clock).ok_or_else(||invalid("Invalid starting Timestamp"))?.max(cutoff)),
            _=>return Err(invalid("Invalid queue starting position"))
        };
        let attributes = attributes(
            input.get("QueueAttributes").unwrap_or(&json!({})),
            json!({"VisibilityTimeoutSeconds":30,"DeadLetterConfiguration":{"TargetType":"BUILT_IN","MaxReceiveCount":6}}),
        )?;
        let tags = input.get("Tags").cloned().unwrap_or(json!({}));
        validate_tags(
            tags.as_object()
                .ok_or_else(|| invalid("Tags must be a map"))?,
        )?;
        let arn = format!(
            "arn:{}:kinesis:{}:{}:queue/{}",
            ctx.partition(),
            ctx.region,
            ctx.account,
            uuid::Uuid::new_v4().simple()
        );
        let doc = json!({"QueueName":name,"QueueARN":arn,"QueueStatus":"CREATING","QueueCreationTimestamp":clock,"StreamConfigurationList":[{"StreamARN":stream.doc["StreamARN"],"StartingPosition":position}],"QueueAttributes":attributes});
        db.execute("INSERT INTO kinesis_queues(arn,account,region,name,stream,document,tags,start_seq,start_time,ready) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",params![arn,ctx.account,ctx.region,name,stream.id,doc.to_string(),tags.to_string(),cursor,start,clock+0.1])?;
        return Ok(json!({"QueueDescription":doc}));
    }
    if action == "ListQueues" {
        let limit = number(input, "MaxResults", 100, 1, 10000)? as usize;
        let mut filters = input.get("StreamFilter").cloned().unwrap_or(json!([]));
        if !filters.is_array() {
            return Err(invalid("StreamFilter must be an array"));
        }
        let after = if let Some(next) = input["NextToken"].as_str() {
            let saved = untoken(db, ctx, "queues", next)?;
            if input.get("StreamFilter").is_some() && filters != saved["filters"] {
                return Err(invalid("StreamFilter does not match token"));
            }
            filters = saved["filters"].clone();
            required(&saved, "after")?.to_owned()
        } else {
            String::new()
        };
        if input.get("StreamFilter").is_some()
            && (filters.as_array().unwrap().is_empty() || filters.as_array().unwrap().len() > 10000)
        {
            return Err(invalid("StreamFilter requires 1 to 10000 streams"));
        }
        for filter in filters.as_array().unwrap() {
            required(filter, "StreamARN")?;
        }
        let mut stmt=db.prepare("SELECT q.document,s.document FROM kinesis_queues q JOIN kinesis_streams s ON s.id=q.stream WHERE q.account=?1 AND q.region=?2 AND q.arn>?3 ORDER BY q.arn")?;
        let mut results = vec![];
        for row in stmt.query_map(params![ctx.account, ctx.region, after], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })? {
            let (raw, source) = row?;
            let doc: Value = serde_json::from_str(&raw)?;
            let source: Value = serde_json::from_str(&source)?;
            if !filters.as_array().unwrap().is_empty()
                && !filters.as_array().unwrap().iter().any(|f| {
                    f["StreamARN"] == source["StreamARN"]
                        && f.get("StreamCreationTimestamp")
                            .is_none_or(|v| v == &source["StreamCreationTimestamp"])
                })
            {
                continue;
            }
            results.push(json!({"QueueName":doc["QueueName"],"QueueARN":doc["QueueARN"],"QueueStatus":doc["QueueStatus"],"QueueCreationTimestamp":doc["QueueCreationTimestamp"],"Streams":[{"StreamARN":source["StreamARN"],"StreamCreationTimestamp":source["StreamCreationTimestamp"]}]}));
            if results.len() > limit {
                break;
            }
        }
        let more = results.len() > limit;
        if more {
            results.pop();
        }
        let mut result = json!({"QueueSummaries":results});
        if more {
            result["NextToken"] = json!(token(
                db,
                ctx,
                "queues",
                json!({"after":results.last().unwrap()["QueueARN"],"filters":filters})
            )?);
        }
        return Ok(result);
    }
    let (arn, stream, mut doc, mut tags) = load_queue(db, ctx, input)?;
    match action {
        "DescribeQueue" => return Ok(json!({"QueueDescription":doc})),
        "DeleteQueue" => {
            doc["QueueStatus"] = json!("DELETING");
            db.execute(
                "UPDATE kinesis_queues SET document=?2,ready=?3 WHERE arn=?1",
                params![arn, doc.to_string(), now() + 0.1],
            )?;
            return Ok(json!({}));
        }
        "UpdateQueue" => {
            if !matches!(doc["QueueStatus"].as_str(), Some("ACTIVE" | "UPDATING")) {
                return Err(Error::new("ResourceInUseException", "Queue is not active"));
            }
            doc["QueueAttributes"] =
                attributes(&input["QueueAttributes"], doc["QueueAttributes"].clone())?;
            doc["QueueStatus"] = json!("UPDATING");
            db.execute(
                "UPDATE kinesis_queues SET document=?2,ready=?3 WHERE arn=?1",
                params![arn, doc.to_string(), now() + 0.1],
            )?;
            return Ok(json!({"QueueDescription":doc}));
        }
        "TagResource" | "UntagResource" | "ListTagsForResource" => {
            if action == "ListTagsForResource" {
                return Ok(
                    json!({"Tags":tags.as_object().unwrap().iter().map(|(k,v)|json!({"Key":k,"Value":v})).collect::<Vec<_>>()}),
                );
            }
            if action == "TagResource" {
                tags.as_object_mut().unwrap().extend(
                    input["Tags"]
                        .as_object()
                        .ok_or_else(|| invalid("Tags must be a map"))?
                        .clone(),
                );
                validate_tags(tags.as_object().unwrap())?;
            } else {
                for key in input["TagKeys"]
                    .as_array()
                    .ok_or_else(|| invalid("TagKeys must be an array"))?
                {
                    tags.as_object_mut()
                        .unwrap()
                        .remove(key.as_str().ok_or_else(|| invalid("Invalid tag key"))?);
                }
            }
            db.execute(
                "UPDATE kinesis_queues SET tags=?2 WHERE arn=?1",
                params![arn, tags.to_string()],
            )?;
            return Ok(json!({}));
        }
        _ => {}
    }
    if !matches!(doc["QueueStatus"].as_str(), Some("ACTIVE" | "UPDATING")) {
        return Err(Error::new("ResourceInUseException", "Queue is not active"));
    }
    db.execute(
        "DELETE FROM kinesis_records WHERE stream=?1 AND arrival<?2",
        params![
            stream.id,
            now() - stream.doc["RetentionPeriodHours"].as_f64().unwrap_or(24.0) * 3600.0
        ],
    )?;
    let dead = action.contains("DeadLetter");
    if doc["QueueAttributes"]["DeadLetterConfiguration"]["TargetType"] == "BUILT_IN" {
        db.execute("UPDATE kinesis_queue_records SET dead=1,receipt=NULL WHERE queue=?1 AND acknowledged=0 AND dead=0 AND visible<=?2 AND received>=?3",params![arn,now(),doc["QueueAttributes"]["DeadLetterConfiguration"]["MaxReceiveCount"].as_i64().unwrap()])?;
    }
    if action.starts_with("Receive") {
        if stream.kms_remote {
            return Err(Error::unsupported(
                "Queue reads of independently encrypted Kinesis streams",
            ));
        }
        number(input, "WaitTimeSeconds", 9, 1, 20)?;
        let limit = number(input, "Limit", 10, 1, 10)? as usize;
        let visibility = number(
            input,
            "VisibilityTimeoutSeconds",
            doc["QueueAttributes"]["VisibilityTimeoutSeconds"]
                .as_u64()
                .unwrap(),
            0,
            43200,
        )?;
        let mut stmt=db.prepare("SELECT seq FROM kinesis_queue_records WHERE queue=?1 AND acknowledged=0 AND dead=?2 AND visible<=?3 ORDER BY seq LIMIT ?4")?;
        let mut selected = stmt
            .query_map(params![arn, dead, now(), limit as i64], |r| {
                r.get::<_, i64>(0)
            })?
            .collect::<Result<Vec<_>, _>>()?;
        if !dead && selected.len() < limit {
            let mut stmt=db.prepare("SELECT seq FROM kinesis_records WHERE stream=?1 AND seq>(SELECT start_seq FROM kinesis_queues WHERE arn=?2) AND arrival>=(SELECT start_time FROM kinesis_queues WHERE arn=?2) ORDER BY seq LIMIT ?3")?;
            let fresh = stmt
                .query_map(
                    params![stream.id, arn, (limit - selected.len()) as i64],
                    |r| r.get::<_, i64>(0),
                )?
                .collect::<Result<Vec<_>, _>>()?;
            for seq in &fresh {
                db.execute(
                    "INSERT INTO kinesis_queue_records(queue,seq) VALUES(?1,?2)",
                    params![arn, seq],
                )?;
            }
            if let Some(last) = fresh.last() {
                db.execute(
                    "UPDATE kinesis_queues SET start_seq=?2 WHERE arn=?1",
                    params![arn, last],
                )?;
            }
            selected.extend(fresh);
        }
        let mut result = vec![];
        for seq in selected {
            let (partition, bytes, arrival, key, shard): (
                String,
                Vec<u8>,
                f64,
                Option<String>,
                String,
            ) = db.query_row(
                "SELECT partition_key,data,arrival,kms_key,shard FROM kinesis_records WHERE seq=?1",
                [seq],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )?;
            let bytes = encryption::decrypt_prepared(
                db,
                ctx,
                required(&stream.doc, "StreamARN")?,
                &shard,
                seq,
                &partition,
                bytes,
                key.as_deref(),
                None,
            )?;
            let receipt = uuid::Uuid::new_v4().to_string();
            let clock = now();
            db.execute("UPDATE kinesis_queue_records SET receipt=?3,visible=?4,received=received+1,first_received=COALESCE(first_received,?5) WHERE queue=?1 AND seq=?2",params![arn,seq,receipt,clock+visibility as f64,clock])?;
            let (count,first):(i64,f64)=db.query_row("SELECT received,first_received FROM kinesis_queue_records WHERE queue=?1 AND seq=?2",params![arn,seq],|r|Ok((r.get(0)?,r.get(1)?)))?;
            result.push(json!({"ReceiptHandle":receipt,"RecordId":format!("{:x}{seq:016x}",stream.id),"Data":STANDARD.encode(bytes),"PartitionKey":partition,"ApproximateArrivalTimestamp":arrival,"FirstReceiveTimestamp":first,"ReceiveCount":count}));
        }
        return Ok(json!({"QueueRecords":result}));
    }
    let entries = input["Entries"]
        .as_array()
        .filter(|v| !v.is_empty() && v.len() <= 10)
        .ok_or_else(|| invalid("Entries requires 1 to 10 records"))?;
    for entry in entries {
        required(entry, "ReceiptHandle")?;
    }
    let mut successful = vec![];
    let mut failed = vec![];
    let mut seen = std::collections::HashSet::new();
    for entry in entries {
        let receipt = required(entry, "ReceiptHandle")?;
        let row:Option<(i64,bool,bool,f64,i64)>=db.query_row("SELECT seq,dead,acknowledged,visible,received FROM kinesis_queue_records WHERE queue=?1 AND receipt=?2",params![arn,receipt],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).optional()?;
        let outcome = (|| -> Result<(), Error> {
            if !seen.insert(receipt) {
                return Err(invalid("Duplicate receipt handle"));
            }
            let (seq, is_dead, acked, visible, received) =
                row.ok_or_else(|| invalid("Receipt handle is invalid or has been replaced"))?;
            if action == "RestoreDeadLetterQueueRecords" && !is_dead && received == 0 && !acked {
                return Ok(());
            }
            if is_dead != dead {
                return Err(invalid(
                    "Receipt belongs to a different queue delivery path",
                ));
            }
            if action.starts_with("Acknowledge") && acked {
                return Ok(());
            }
            if acked || visible <= now() {
                return Err(invalid("Receipt handle is no longer in flight"));
            }
            if action.starts_with("Acknowledge") {
                db.execute(
                    "UPDATE kinesis_queue_records SET acknowledged=1 WHERE queue=?1 AND seq=?2",
                    params![arn, seq],
                )?;
            } else if action == "RestoreDeadLetterQueueRecords" {
                db.execute("UPDATE kinesis_queue_records SET dead=0,received=0,visible=0 WHERE queue=?1 AND seq=?2",params![arn,seq])?;
            } else {
                let visibility = number(entry, "VisibilityTimeoutSeconds", u64::MAX, 0, 43200)?;
                db.execute(
                    "UPDATE kinesis_queue_records SET visible=?3 WHERE queue=?1 AND seq=?2",
                    params![arn, seq, now() + visibility as f64],
                )?;
            }
            Ok(())
        })();
        match outcome {Ok(())=>successful.push(json!({"ReceiptHandle":receipt})),Err(error)=>failed.push(json!({"ReceiptHandle":receipt,"ErrorCode":error.code,"ErrorMessage":error.message}))}
    }
    Ok(json!({"Successful":successful,"Failed":failed}))
}

#[cfg(feature = "discovery")]
pub(super) async fn receive(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let duration = number(input, "WaitTimeSeconds", 9, 1, 20)?;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(duration);
    loop {
        let result = super::handle(store, ctx, action, input)?;
        if !result["QueueRecords"].as_array().unwrap().is_empty()
            || tokio::time::Instant::now() >= deadline
        {
            return Ok(result);
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
}
