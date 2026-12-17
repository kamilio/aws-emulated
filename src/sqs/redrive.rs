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
    task["_Caller"] = encryption::caller(ctx);
    if let Some(arn) = destination {
        task["DestinationArn"] = json!(arn);
    }
    if let Some(destinations) = authorization::redrive_scope(db, ctx, input)? {
        task["_AuthorizedDestinations"] = json!(destinations);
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
        task.as_object_mut().unwrap().remove("_AuthorizedDestinations");
        task.as_object_mut().unwrap().remove("_Caller");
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

fn authorized_destination(ctx: &Context, task: &Value, target: &Queue) -> Result<(), Error> {
    if let Some(allowed) = task["_AuthorizedDestinations"].as_array() {
        let target_arn = queue_arn(ctx, &target.account, &target.name);
        if !allowed.iter().any(|arn| arn.as_str()==Some(&target_arn)) {
            return Err(Error::new("AccessDenied", "Message destination was not authorized when the move task started"));
        }
    }
    Ok(())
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
        match advance(&tx, &handle, time, None) {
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

fn advance(
    tx: &Connection,
    handle: &str,
    time: i64,
    prepared: Option<&PreparedMove>,
) -> Result<usize, Error> {
    let (account,region,source,destination,document,next): (String,String,Option<i64>,Option<i64>,String,i64)=tx.query_row("SELECT account,region,source,destination,document,next FROM sqs_move_tasks WHERE handle=?1",[&handle],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?)))?;
    let mut task: Value = serde_json::from_str(&document)?;
    let ctx = Context {
        account,
        region,
        endpoint: String::new(),
        identity: task["_Caller"].get("Identity").filter(|v| v.is_object()).cloned(),
        access_key: String::new(),
    };
    let ctx = prepared.map(|p| &p.caller).unwrap_or(&ctx);
    let mut next = next.max(time - 100);
    let rate = task["MaxNumberOfMessagesPerSecond"].as_i64().unwrap_or(500);
    let interval = (1000 + rate - 1) / rate;
    let mut moved = 0;
    if time - task["StartedTimestamp"].as_i64().unwrap_or(time) >= 36 * 60 * 60 * 1000 {
        fail(&mut task, "Message move task exceeded 36 hours");
    }
    while task["Status"] == "RUNNING"
        && next <= time
        && moved < if prepared.is_some() { 1 } else { 50 }
    {
        tx.execute_batch("SAVEPOINT sqs_redrive_message")?;
        match move_one(tx, &ctx, source, destination, &task, time, prepared) {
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
                if error.code == "ServiceDisabled" && prepared.is_none() {
                    // Leave remote work due for the independent worker.
                    break;
                }
                if matches!(
                    error.code.as_str(),
                    "NotImplemented" | "ServiceDisabled" | "RequestThrottled"
                ) {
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
    prepared: Option<&PreparedMove>,
) -> Result<Option<bool>, Error> {
    let source = resolve(db, ctx, required(task, "SourceArn")?)?;
    if source_id != Some(source.id) {
        return Err(missing("Source queue was deleted"));
    }
    db.execute(
        "DELETE FROM messages WHERE queue=?1 AND expires<=?2",
        params![source.id, time],
    )?;
    let message=db.query_row("SELECT id,body,encryption,attributes,group_id,dedup_id,dead_letter_source,sender,trace_header FROM messages m WHERE queue=?1 AND available<=?2 AND (?3=0 OR NOT EXISTS(SELECT 1 FROM messages prior WHERE prior.queue=m.queue AND prior.group_id=m.group_id AND prior.sequence<m.sequence)) ORDER BY sequence LIMIT 1",params![source.id,time,fifo(&source)],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,Option<String>>(2)?,r.get::<_,String>(3)?,r.get::<_,Option<String>>(4)?,r.get::<_,Option<String>>(5)?,r.get::<_,Option<String>>(6)?,r.get::<_,Option<String>>(7)?,r.get::<_,Option<String>>(8)?))).optional()?;
    let Some((old_id, body, encryption, attributes, group, dedup, origin, sender, trace_header)) = message else {
        let pending: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM messages WHERE queue=?1)",
            [source.id],
            |r| r.get(0),
        )?;
        return Ok(if pending { None } else { Some(false) });
    };
    #[cfg(feature = "discovery")]
    if prepared.is_none() && let Some(id) = authorization::identity(ctx)? {
        let remote: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqs_iam_sources WHERE account=?1 AND partition=?2 AND identity_id=?3 AND source='iam')",params![ctx.account,ctx.partition(),id],|r|r.get(0))?;
        if remote { return Err(Error::new("ServiceDisabled","Message move requires current independent IAM permissions")); }
    }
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
    authorized_destination(ctx, task, &target)?;
    compatible(&source, &target)?;
    let encryption: Option<Value> = encryption.map(|v| serde_json::from_str(&v)).transpose()?;
    if let Some(prepared) = prepared {
        if prepared.old_id != old_id
            || prepared.body != body
            || prepared.encryption != encryption
            || prepared.source != source.identity
            || prepared.target != target.identity
            || prepared.attributes != target.attributes
        {
            return Err(encryption::changed());
        }
    }
    let (decrypted, encrypted) = match prepared {
        Some(prepared) => match &prepared.result {
            Ok((decrypted, encrypted)) => (Some(decrypted), encrypted.as_ref()),
            Err(error) => {
                let mut copy = Error::new(&error.code, &error.message);
                copy.status = error.status;
                return Err(copy);
            }
        },
        None => (None, None),
    };
    let body =
        encryption::decrypt_prepared(db, ctx, &old_id, &body, encryption.as_ref(), decrypted)?;
    let attrs: Value = serde_json::from_str(&attributes)?;
    if message_size(&json!({"MessageBody":body,"MessageAttributes":attrs}))
        > attr_int(&target, "MaximumMessageSize") as usize
    {
        return Err(Error::new(
            "InvalidParameterValue",
            "Message exceeds destination MaximumMessageSize",
        ));
    }
    let id = encrypted
        .map(|p| p.id.clone())
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let (body, encryption) = if let Some(encrypted) = encrypted {
        encrypted.validate(&target, &body)?;
        (
            encrypted.ciphertext.clone(),
            Some(encrypted.encryption.clone()),
        )
    } else {
        encryption::encrypt(db, ctx, &target, &id, &body)?
    };
    // Redrive creates a fresh message without producer deduplication suppressing it.
    db.execute("INSERT INTO messages(id,queue,body,encryption,attributes,sent,available,expires,group_id,dedup_id,dead_letter_source,sender,trace_header) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)",params![id,target.id,body,encryption.map(|v|v.to_string()),attributes,time,time+attr_int(&target,"DelaySeconds")*1000,time+attr_int(&target,"MessageRetentionPeriod")*1000,group,dedup,origin,sender,trace_header])?;
    db.execute("DELETE FROM messages WHERE id=?1", [old_id])?;
    Ok(Some(true))
}

struct PreparedMove {
    caller: Context,
    old_id: String,
    body: String,
    encryption: Option<Value>,
    source: String,
    target: String,
    attributes: Attributes,
    result: Result<(encryption::Decryption, Option<encryption::PreparedSend>), Error>,
}

#[cfg(feature = "discovery")]
async fn prepare_move(
    store: &Store,
    handle: &str,
    services: Option<&crate::discovery::Discovery>,
) -> Result<Option<PreparedMove>, Error> {
    let candidate = {
        let db = store.lock()?;
        let (account, region, source_id, destination_id, document): (
            String,
            String,
            Option<i64>,
            Option<i64>,
            String,
        ) = db.query_row(
            "SELECT account,region,source,destination,document FROM sqs_move_tasks WHERE handle=?1",
            [handle],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )?;
        let task: Value = serde_json::from_str(&document)?;
        if task["Status"] != "RUNNING" {
            return Ok(None);
        }
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: task["_Caller"].get("Identity").filter(|v|v.is_object()).cloned(),
            access_key: String::new(),
        };
        let source = resolve(&db, &ctx, required(&task, "SourceArn")?)?;
        if source_id != Some(source.id) {
            return Ok(None);
        }
        let message=db.query_row("SELECT id,body,encryption,dead_letter_source FROM messages m WHERE queue=?1 AND available<=?2 AND expires>?2 AND (?3=0 OR NOT EXISTS(SELECT 1 FROM messages prior WHERE prior.queue=m.queue AND prior.group_id=m.group_id AND prior.sequence<m.sequence AND prior.expires>?2)) ORDER BY sequence LIMIT 1",params![source.id,now(),fifo(&source)],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,Option<String>>(2)?,r.get::<_,Option<String>>(3)?))).optional()?;
        let Some((old_id, body, metadata, origin)) = message else {
            return Ok(None);
        };
        let explicit = task.get("DestinationArn").and_then(Value::as_str);
        let target = resolve(
            &db,
            &ctx,
            explicit.or(origin.as_deref()).ok_or_else(|| {
                Error::new(
                    "UnsupportedOperation",
                    "Message has no original SQS source; specify DestinationArn",
                )
            })?,
        )?;
        if explicit.is_some() && destination_id != Some(target.id) {
            return Ok(None);
        }
        authorized_destination(&ctx, &task, &target)?;
        compatible(&source, &target)?;
        let metadata: Option<Value> = metadata.map(|s| serde_json::from_str(&s)).transpose()?;
        let remote = metadata.as_ref().is_some_and(|v| v["Remote"] == true);
        if ctx.identity.is_none() && !remote
            && !(target.kms_remote == Some(true)
                && target.attributes.contains_key("KmsMasterKeyId"))
        {
            return Ok(None);
        }
        (ctx, source, target, old_id, body, metadata, remote)
    };
    let (ctx, source, target, old_id, body, metadata, remote) = candidate;
    let ctx = authorization::resolve(store,services,&ctx).await?;
    let local = if remote { None } else {
        Some(encryption::decrypt(&*store.lock()?,&ctx,&old_id,&body,metadata.as_ref()))
    };
    let result = async {
        let records = if local.is_none() {
            vec![(
                old_id.clone(),
                body.clone(),
                metadata.clone().expect("remote metadata"),
            )]
        } else {
            vec![]
        };
        let decrypted = super::discovered::decrypt_records(store, &ctx, records, services).await?;
        let plaintext = if let Some(local) = local {
            local?
        } else {
            let db = store.lock()?;
            encryption::decrypt_prepared(
                &db,
                &ctx,
                &old_id,
                &body,
                metadata.as_ref(),
                Some(&decrypted),
            )?
        };
        let encrypted = if target.kms_remote == Some(true)
            && target.attributes.contains_key("KmsMasterKeyId")
        {
            Some(super::discovered::encrypt_message(store, &ctx, &target, &plaintext, services).await?)
        } else {
            None
        };
        Ok((decrypted, encrypted))
    }
    .await;
    Ok(Some(PreparedMove {
        caller: ctx,
        old_id,
        body,
        encryption: metadata,
        source: source.identity,
        target: target.identity,
        attributes: target.attributes,
        result,
    }))
}

/// Advance transfers with independent KMS calls outside the source transaction.
#[cfg(feature = "discovery")]
pub async fn tick_discovered(
    store: &Store,
    services: Option<&crate::discovery::Discovery>,
) -> Result<usize, Error> {
    let mut moved = tick(store)?;
    let handles = {
        let db = store.lock()?;
        db.execute(
            "DELETE FROM sqs_receive_attempts WHERE expires<=?1",
            [now()],
        )?;
        let mut statement=db.prepare("SELECT handle FROM sqs_move_tasks WHERE json_extract(document,'$.Status')='RUNNING' AND next<=?1 ORDER BY next LIMIT 100")?;
        statement
            .query_map([now()], |r| r.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?
    };
    for handle in handles {
        let prepared = match prepare_move(store, &handle, services).await {
            Ok(Some(prepared)) => prepared,
            Ok(None) => continue,
            Err(error) => {
                tracing::warn!(%handle,%error,"SQS encryption preparation will retry");
                continue;
            }
        };
        let result = (|| {
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            let live:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM sqs_move_tasks WHERE handle=?1 AND json_extract(document,'$.Status')='RUNNING' AND next<=?2)",params![handle,now()],|r|r.get(0))?;
            if !live {
                return Ok(0);
            }
            // A missing/replaced queue is handled by the ordinary state machine.
            let count = advance(&tx, &handle, now(), Some(&prepared))?;
            tx.commit()?;
            Ok::<_, Error>(count)
        })();
        match result {
            Ok(count) => moved += count,
            Err(error) => tracing::warn!(%handle,%error,"SQS message move will retry"),
        }
    }
    Ok(moved)
}
