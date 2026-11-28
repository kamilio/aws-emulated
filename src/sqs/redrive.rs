use super::*;

pub(super) fn start(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let arn = required(input, "SourceArn")?;
    let source = resolve(db, ctx, arn)?;
    let configured: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM queues WHERE account=?1 AND region=?2 AND json_extract(NULLIF(json_extract(attributes,'$.RedrivePolicy'),''),'$.deadLetterTargetArn')=?3)",
        params![ctx.account,ctx.region,arn], |r|r.get(0),
    )?;
    if !configured {
        return Err(Error::new(
            "InvalidParameterValue",
            "Source queue is not configured as an SQS dead-letter queue",
        ));
    }
    let rate = integer(input, "MaxNumberOfMessagesPerSecond", 500, 1, 500)?;
    let destination = input
        .get("DestinationArn")
        .filter(|v| v.as_str() != Some(""))
        .map(|v| {
            v.as_str()
                .ok_or_else(|| Error::new("InvalidAddress", "Invalid DestinationArn"))
        })
        .transpose()?;
    let target = destination.map(|arn| resolve(db, ctx, arn)).transpose()?;
    if let Some(target) = &target {
        compatible(&source, target)?;
    }
    let active: i64 = db.query_row("SELECT count(*) FROM sqs_move_tasks WHERE source=?1 AND json_extract(document,'$.Status')='RUNNING'",[source.id],|r|r.get(0))?;
    if active > 0 {
        return Err(Error::new(
            "UnsupportedOperation",
            "Only one message move task may run for a source queue",
        ));
    }
    let active: i64 = db.query_row("SELECT count(*) FROM sqs_move_tasks WHERE account=?1 AND json_extract(document,'$.Status')='RUNNING'",[&ctx.account],|r|r.get(0))?;
    if active >= 100 {
        return Err(Error::new(
            "UnsupportedOperation",
            "An account may have at most 100 active message move tasks",
        ));
    }
    let time = now();
    let count: i64 = db.query_row(
        "SELECT count(*) FROM messages WHERE queue=?1 AND expires>?2",
        params![source.id, time],
        |r| r.get(0),
    )?;
    let handle = uuid::Uuid::new_v4().to_string();
    let mut task = json!({"TaskHandle":handle,"Status":"RUNNING","SourceArn":arn,"ApproximateNumberOfMessagesMoved":0,"ApproximateNumberOfMessagesToMove":count,"StartedTimestamp":time});
    if let Some(arn) = destination {
        task["DestinationArn"] = json!(arn);
    }
    if input.get("MaxNumberOfMessagesPerSecond").is_some() {
        task["MaxNumberOfMessagesPerSecond"] = json!(rate);
    }
    db.execute("INSERT INTO sqs_move_tasks(handle,account,region,source,destination,document,next) VALUES(?1,?2,?3,?4,?5,?6,?7)",params![handle,ctx.account,ctx.region,source.id,target.map(|q|q.id),task.to_string(),time+100])?;
    db.execute("DELETE FROM sqs_move_tasks WHERE source=?1 AND handle NOT IN (SELECT handle FROM sqs_move_tasks WHERE source=?1 ORDER BY json_extract(document,'$.StartedTimestamp') DESC,rowid DESC LIMIT 10)",[source.id])?;
    Ok(json!({"TaskHandle":handle}))
}

pub(super) fn list(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let source = resolve(db, ctx, required(input, "SourceArn")?)?;
    let limit = integer(input, "MaxResults", 1, 1, 10)?;
    let mut stmt=db.prepare("SELECT document FROM sqs_move_tasks WHERE source=?1 ORDER BY json_extract(document,'$.StartedTimestamp') DESC,rowid DESC LIMIT ?2")?;
    let documents = stmt
        .query_map(params![source.id, limit], |r| r.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    let mut results = Vec::new();
    for document in documents {
        let mut task: Value = serde_json::from_str(&document)?;
        if task["Status"] != "RUNNING" {
            task.as_object_mut().unwrap().remove("TaskHandle");
        }
        results.push(task);
    }
    Ok(json!({"Results":results}))
}

pub(super) fn cancel(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let handle = required(input, "TaskHandle")?;
    let document: String = db
        .query_row(
            "SELECT document FROM sqs_move_tasks WHERE handle=?1 AND account=?2 AND region=?3",
            params![handle, ctx.account, ctx.region],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(|| missing("Message move task does not exist"))?;
    let mut task: Value = serde_json::from_str(&document)?;
    if task["Status"] != "RUNNING" {
        return Err(Error::new(
            "UnsupportedOperation",
            "Only running tasks can be cancelled",
        ));
    }
    task["Status"] = json!("CANCELLED");
    db.execute(
        "UPDATE sqs_move_tasks SET document=?1 WHERE handle=?2",
        params![task.to_string(), handle],
    )?;
    Ok(json!({"ApproximateNumberOfMessagesMoved":task["ApproximateNumberOfMessagesMoved"]}))
}

pub(super) fn deleting(db: &Connection, queue: i64) -> Result<(), Error> {
    db.execute("UPDATE sqs_move_tasks SET document=json_set(document,'$.Status','FAILED','$.FailureReason','A source or destination queue was deleted') WHERE (source=?1 OR destination=?1) AND json_extract(document,'$.Status')='RUNNING'",[queue])?;
    Ok(())
}

fn missing(message: &str) -> Error {
    let mut error = Error::new("ResourceNotFoundException", message);
    error.status = axum::http::StatusCode::NOT_FOUND;
    error
}

fn resolve(db: &Connection, ctx: &Context, arn: &str) -> Result<Queue, Error> {
    let (owner, queue) = super::queue_from_arn(db, arn).map_err(|e| match e.code.as_str() {
        "QueueDoesNotExist" => missing("Queue does not exist"),
        "InvalidParameterValue" => Error::new("InvalidAddress", "Invalid SQS queue ARN"),
        _ => e,
    })?;
    if owner.account != ctx.account || owner.region != ctx.region {
        return Err(missing("Queue is outside this account or region"));
    }
    Ok(queue)
}

fn compatible(source: &Queue, target: &Queue) -> Result<(), Error> {
    if source.id == target.id || fifo(source) != fifo(target) {
        return Err(Error::new(
            "UnsupportedOperation",
            "Destination must be a different queue of the same type",
        ));
    }
    Ok(())
}

/// Advance durable SQS message-move tasks. Embedded integrations can call this periodically.
/// Each transfer and its progress checkpoint share a transaction; no message is reserved in memory.
pub fn tick(store: &Store) -> Result<usize, Error> {
    let mut db = store.lock()?;
    let time = now();
    let tx = db.transaction()?;
    tx.execute("DELETE FROM sqs_receive_attempts WHERE expires<=?1", [time])?;
    let handles = {
        let mut stmt=tx.prepare("SELECT handle FROM sqs_move_tasks WHERE json_extract(document,'$.Status')='RUNNING' AND next<=?1 ORDER BY next LIMIT 100")?;
        stmt.query_map([time], |r| r.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?
    };
    let mut delivered = 0;
    for handle in handles {
        // One durable commit per scheduler pass, with each task isolated from
        // other tasks' statement failures. A failed commit rolls the whole pass back.
        tx.execute_batch("SAVEPOINT sqs_redrive_task")?;
        match advance(&tx, &handle, time) {
            Ok(count) => {
                tx.execute_batch("RELEASE sqs_redrive_task")?;
                delivered += count;
            }
            Err(error) => {
                tx.execute_batch("ROLLBACK TO sqs_redrive_task; RELEASE sqs_redrive_task")?;
                tracing::error!(%handle, %error, "SQS message move transaction failed");
            }
        }
    }
    tx.commit()?;
    Ok(delivered)
}

fn advance(tx: &Connection, handle: &str, time: i64) -> Result<usize, Error> {
    let (account,region,source,destination,document,next): (String,String,Option<i64>,Option<i64>,String,i64)=tx.query_row("SELECT account,region,source,destination,document,next FROM sqs_move_tasks WHERE handle=?1",[&handle],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?)))?;
    let mut task: Value = serde_json::from_str(&document)?;
    let ctx = Context {
        account,
        region,
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    let mut next = next.max(time - 100);
    let rate = task["MaxNumberOfMessagesPerSecond"].as_i64().unwrap_or(500);
    let interval = (1000 + rate - 1) / rate;
    let mut moved = 0;
    if time - task["StartedTimestamp"].as_i64().unwrap_or(time) >= 36 * 60 * 60 * 1000 {
        fail(&mut task, "Message move task exceeded 36 hours");
    }
    while task["Status"] == "RUNNING" && next <= time && moved < 50 {
        tx.execute_batch("SAVEPOINT sqs_redrive_message")?;
        match move_one(tx, &ctx, source, destination, &task, time) {
            Ok(Some(true)) => {
                tx.execute_batch("RELEASE sqs_redrive_message")?;
                moved += 1;
                task["ApproximateNumberOfMessagesMoved"] = json!(
                    task["ApproximateNumberOfMessagesMoved"]
                        .as_i64()
                        .unwrap_or(0)
                        + 1
                );
                next += interval;
            }
            Ok(result) => {
                tx.execute_batch("RELEASE sqs_redrive_message")?;
                if result == Some(false) {
                    task["Status"] = json!("COMPLETED");
                }
                next = time + 1000;
                break;
            }
            Err(error) => {
                tx.execute_batch("ROLLBACK TO sqs_redrive_message; RELEASE sqs_redrive_message")?;
                // Database failures must not commit a transfer without its checkpoint.
                if error.code == "InternalError" {
                    return Err(error);
                }
                if error.code == "NotImplemented" {
                    // A reduced build retains encrypted work until its KMS module returns.
                    next = time + 1000;
                    break;
                }
                fail(&mut task, &error.to_string());
            }
        }
    }
    tx.execute(
        "UPDATE sqs_move_tasks SET document=?1,next=?2 WHERE handle=?3",
        params![task.to_string(), next, handle],
    )?;
    if moved > 0 {
        encryption::cleanup(tx)?;
    }
    Ok(moved)
}

fn fail(task: &mut Value, reason: &str) {
    task["Status"] = json!("FAILED");
    task["FailureReason"] = json!(reason);
}

// Some(true): moved one; Some(false): drained; None: waiting for visibility or delay.
fn move_one(
    db: &Connection,
    ctx: &Context,
    source_id: Option<i64>,
    destination_id: Option<i64>,
    task: &Value,
    time: i64,
) -> Result<Option<bool>, Error> {
    let source = resolve(db, ctx, required(task, "SourceArn")?)?;
    if source_id != Some(source.id) {
        return Err(missing("Source queue was deleted"));
    }
    db.execute(
        "DELETE FROM messages WHERE queue=?1 AND expires<=?2",
        params![source.id, time],
    )?;
    let message=db.query_row("SELECT id,body,encryption,attributes,group_id,dedup_id,dead_letter_source FROM messages m WHERE queue=?1 AND available<=?2 AND (?3=0 OR NOT EXISTS(SELECT 1 FROM messages prior WHERE prior.queue=m.queue AND prior.group_id=m.group_id AND prior.sequence<m.sequence)) ORDER BY sequence LIMIT 1",params![source.id,time,fifo(&source)],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,Option<String>>(2)?,r.get::<_,String>(3)?,r.get::<_,Option<String>>(4)?,r.get::<_,Option<String>>(5)?,r.get::<_,Option<String>>(6)?))).optional()?;
    let Some((old_id, body, encryption, attributes, group, dedup, origin)) = message else {
        let pending: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM messages WHERE queue=?1)",
            [source.id],
            |r| r.get(0),
        )?;
        return Ok(if pending { None } else { Some(false) });
    };
    let explicit = task.get("DestinationArn").and_then(Value::as_str);
    let target = resolve(
        db,
        ctx,
        explicit.or(origin.as_deref()).ok_or_else(|| {
            Error::new(
                "UnsupportedOperation",
                "Message has no original SQS source; specify DestinationArn",
            )
        })?,
    )?;
    if explicit.is_some() && destination_id != Some(target.id) {
        return Err(missing("Destination queue was deleted"));
    }
    compatible(&source, &target)?;
    let encryption: Option<Value> = encryption.map(|v| serde_json::from_str(&v)).transpose()?;
    let body = encryption::decrypt(db, ctx, &old_id, &body, encryption.as_ref())?;
    let attrs: Value = serde_json::from_str(&attributes)?;
    if message_size(&json!({"MessageBody":body,"MessageAttributes":attrs}))
        > attr_int(&target, "MaximumMessageSize") as usize
    {
        return Err(Error::new(
            "InvalidParameterValue",
            "Message exceeds destination MaximumMessageSize",
        ));
    }
    let id = uuid::Uuid::new_v4().to_string();
    let (body, encryption) = encryption::encrypt(db, ctx, &target, &id, &body)?;
    // Redrive creates a fresh message without producer deduplication suppressing it.
    db.execute("INSERT INTO messages(id,queue,body,encryption,attributes,sent,available,expires,group_id,dedup_id,dead_letter_source) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",params![id,target.id,body,encryption.map(|v|v.to_string()),attributes,time,time+attr_int(&target,"DelaySeconds")*1000,time+attr_int(&target,"MessageRetentionPeriod")*1000,group,dedup,origin])?;
    db.execute("DELETE FROM messages WHERE id=?1", [old_id])?;
    Ok(Some(true))
}
