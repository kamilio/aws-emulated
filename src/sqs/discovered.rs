use super::*;
use crate::discovery::Discovery;
use base64::engine::general_purpose::STANDARD;

fn unavailable() -> Error {
    Error::new(
        "ServiceDisabled",
        "Independent SQS encryption requires KMS discovery",
    )
}

fn copy_error(error: &Error) -> Error {
    let mut result = Error::new(&error.code, &error.message);
    result.status = error.status;
    result
}

async fn prepare_send(
    store: &Store,
    ctx: &Context,
    queue: &Queue,
    input: &Value,
    services: Option<&Discovery>,
) -> Result<Option<encryption::PreparedSend>, Error> {
    let Some(_key) = queue
        .attributes
        .get("KmsMasterKeyId")
        .filter(|_| queue.kms_remote == Some(true))
    else {
        return Ok(None);
    };
    let message = message(queue, input)?;
    // An accepted FIFO duplicate needs no further key access, even if its key is disabled.
    if let Some(token) = &message.dedup {
        let scope = queue
            .attributes
            .get("DeduplicationScope")
            .map(String::as_str)
            .unwrap_or("queue");
        let group = if scope == "messageGroup" {
            message.group.as_deref().unwrap_or_default()
        } else {
            ""
        };
        let legacy = if scope == "messageGroup" {
            format!("{group}:{token}")
        } else {
            token.clone()
        };
        let found: bool=store.lock()?.query_row("SELECT EXISTS(SELECT 1 FROM deduplication WHERE queue=?1 AND expires>?2 AND ((scope=?3 AND group_id=?4 AND token=?5) OR (scope='legacy' AND token=?6)))",params![queue.id,now(),scope,group,token,legacy],|r|r.get(0))?;
        if found {
            return Ok(None);
        }
    }
    encrypt_message(ctx, queue, &message.body, services)
        .await
        .map(Some)
}

// A service producer prepares remote encryption outside its transaction, then
// rechecks queue ownership/configuration while committing its own acknowledgement.
#[cfg(any(feature = "sns", feature = "eventbridge", feature = "scheduler"))]
pub(crate) struct PreparedDelivery {
    queue: Queue,
    encrypted: Option<encryption::PreparedSend>,
}
#[cfg(any(feature = "sns", feature = "eventbridge", feature = "scheduler"))]
pub(crate) async fn prepare_delivery(
    store: &Store,
    arn: &str,
    input: &Value,
    services: &Discovery,
) -> Result<PreparedDelivery, Error> {
    let (ctx, queue) = queue_from_arn(&*store.lock()?, arn)?;
    let encrypted = prepare_send(store, &ctx, &queue, input, Some(services)).await?;
    Ok(PreparedDelivery { queue, encrypted })
}
#[cfg(any(feature = "sns", feature = "eventbridge", feature = "scheduler"))]
impl PreparedDelivery {
    pub(crate) fn send(&self, db: &Connection, arn: &str, input: &Value) -> Result<Value, Error> {
        let (ctx, current) = queue_from_arn(db, arn)?;
        if current.identity != self.queue.identity
            || current.attributes != self.queue.attributes
            || current.kms_remote != self.queue.kms_remote
        {
            return Err(encryption::changed());
        }
        send_prepared(db, &ctx, &current, input, self.encrypted.as_ref())
    }
}

pub(super) async fn encrypt_message(
    ctx: &Context,
    queue: &Queue,
    body: &str,
    services: Option<&Discovery>,
) -> Result<encryption::PreparedSend, Error> {
    let caller = encryption::caller(ctx);
    let owner = Context { account: queue.account.clone(), identity:None,access_key:String::new(), ..ctx.clone() };
    let ctx = &owner;
    let key = queue
        .attributes
        .get("KmsMasterKeyId")
        .ok_or_else(|| Error::internal("Missing SQS KMS key"))?;
    let id = uuid::Uuid::new_v4().to_string();
    let arn = queue_arn(ctx, &queue.account, &queue.name);
    let response=services.ok_or_else(unavailable)?.json(ctx,"kms","AwsEmulatedKms.EncryptSqsMessages",
        &json!({"Caller":caller,"Records":[{"KeyId":key,"Plaintext":STANDARD.encode(body),"EncryptionContext":{"aws:sqs:arn":arn,"MessageId":id}}]})).await.map_err(encryption::kms_error)?;
    let records = response["Records"]
        .as_array()
        .filter(|v| v.len() == 1)
        .ok_or_else(|| Error::internal("Invalid KMS SQS batch"))?;
    let record = &records[0];
    let resolved = required(record, "KeyId")?;
    let prefix = format!(
        "arn:{}:kms:{}:",
        ctx.partition(),
        ctx.region
    );
    if !resolved
        .strip_prefix(&prefix)
        .and_then(|v|v.split_once(":key/")).is_some_and(|(account,id)| account.len()==12 && account.bytes().all(|b|b.is_ascii_digit()) && !id.is_empty() && !id.contains('/'))
    {
        return Err(Error::internal("Invalid KMS key scope"));
    }
    let ciphertext = required(record, "CiphertextBlob")?;
    STANDARD
        .decode(ciphertext)
        .map_err(|_| Error::internal("Invalid KMS ciphertext"))?;
    Ok(encryption::PreparedSend {
        id,
        ciphertext: ciphertext.to_owned(),
        encryption: json!({"KmsKeyId":resolved,"QueueArn":arn,"Remote":true}),
        identity: queue.identity.clone(),
        attributes: queue.attributes.clone(),
        body: body.to_owned(),
    })
}

pub async fn handle(
    store: &Store,
    messages: &tokio::sync::Notify,
    ctx: &Context,
    action: &str,
    input: Value,
    services: Option<&Discovery>,
) -> Result<Value, Error> {
    let resolved = authorization::resolve(store, services, ctx).await?;
    let ctx = &resolved;
    authorization::check(&*store.lock()?, ctx, action, &input)?;
    if action == "ReceiveMessage" {
        return receive(store, messages, ctx, &input, services).await;
    }
    if !matches!(action, "SendMessage" | "SendMessageBatch") {
        return super::handle(store, messages, ctx, action, input).await;
    }
    let queue = find_queue(&*store.lock()?, ctx, required(&input, "QueueUrl")?)?;
    if queue.kms_remote != Some(true) || !queue.attributes.contains_key("KmsMasterKeyId") {
        return super::handle(store, messages, ctx, action, input).await;
    }
    let entries = if action == "SendMessageBatch" {
        entries(&queue, action, &input)?
    } else {
        std::slice::from_ref(&input)
    };
    let mut prepared = Vec::with_capacity(entries.len());
    for entry in entries {
        prepared.push(prepare_send(store, ctx, &queue, entry, services).await);
    }
    let resolved = authorization::resolve(store, services, ctx).await?;
    let ctx = &resolved;
    let result = {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        authorization::check(&tx, ctx, action, &input)?;
        let current = find_queue(&tx, ctx, required(&input, "QueueUrl")?)?;
        if current.identity != queue.identity
            || current.attributes != queue.attributes
            || current.kms_remote != queue.kms_remote
        {
            return Err(encryption::changed());
        }
        let mut successes = vec![];
        let mut failures = vec![];
        for (entry, prepared) in entries.iter().zip(&prepared) {
            tx.execute_batch("SAVEPOINT batch_entry")?;
            let result = match prepared {
                Ok(prepared) => send_prepared(&tx, ctx, &current, entry, prepared.as_ref()),
                Err(error) => Err(copy_error(error)),
            };
            match result {
                Ok(mut value) => {
                    tx.execute_batch("RELEASE batch_entry")?;
                    if action == "SendMessageBatch" {
                        value["Id"] = entry["Id"].clone();
                    }
                    successes.push(value);
                }
                Err(error) => {
                    tx.execute_batch("ROLLBACK TO batch_entry; RELEASE batch_entry")?;
                    if action == "SendMessage" {
                        return Err(error);
                    }
                    failures.push(json!({"Id":entry["Id"],"Code":error.code,"Message":error.message,"SenderFault":error.status.is_client_error()}));
                }
            }
        }
        tx.commit()?;
        if action == "SendMessageBatch" {
            json!({"Successful":successes,"Failed":failures})
        } else {
            successes.remove(0)
        }
    };
    messages.notify_waiters();
    Ok(result)
}

pub(super) async fn decrypt_records(
    ctx: &Context,
    records: Vec<(String, String, Value)>,
    services: Option<&Discovery>,
) -> Result<encryption::Decryption, Error> {
    let mut prepared = encryption::Decryption {
        records: BTreeMap::new(),
    };
    let caller = encryption::caller(ctx);
    for chunk in records.chunks(5) {
        let owner = Context { account: chunk[0].2["QueueArn"].as_str().and_then(|v| v.split(':').nth(4)).unwrap_or(&ctx.account).into(), identity:None,access_key:String::new(), ..ctx.clone() };
        let ctx = &owner;
        let request=chunk.iter().map(|(id,body,metadata)|json!({"KeyId":metadata["KmsKeyId"],"CiphertextBlob":body,"EncryptionContext":{"aws:sqs:arn":metadata["QueueArn"],"MessageId":id}})).collect::<Vec<_>>();
        let result = match services {
            Some(services) => services
                .json(
                    ctx,
                    "kms",
                    "AwsEmulatedKms.DecryptSqsMessages",
                    &json!({"Caller":caller,"Records":request}),
                )
                .await
                .map_err(encryption::kms_error),
            None => Err(unavailable()),
        };
        // Preserve per-record errors: a bounded Lambda payload may stop before
        // the failed key's message, without consuming or rejecting that message.
        let values = match &result {
            Ok(result) => Some(
                result["Records"]
                    .as_array()
                    .filter(|v| v.len() == chunk.len())
                    .ok_or_else(|| Error::internal("Invalid KMS SQS batch"))?,
            ),
            Err(_) => None,
        };
        for (index, (id, body, metadata)) in chunk.iter().enumerate() {
            let value = match values {
                Some(values) => {
                    let value = &values[index];
                    if value["Error"].is_object() {
                        let mut error = Error::new(
                            required(&value["Error"], "Code")?,
                            required(&value["Error"], "Message")?,
                        );
                        if let Some(status) = value["Error"]["Status"]
                            .as_u64()
                            .and_then(|v| u16::try_from(v).ok())
                            .and_then(|v| axum::http::StatusCode::from_u16(v).ok())
                        {
                            error.status = status;
                        }
                        Err(encryption::kms_error(error))
                    } else if value["KeyId"] != metadata["KmsKeyId"] {
                        Err(Error::internal("Invalid KMS key identity"))
                    } else {
                        STANDARD
                            .decode(required(value, "Plaintext")?)
                            .map_err(|_| Error::internal("Invalid KMS plaintext"))
                            .and_then(|bytes| {
                                String::from_utf8(bytes)
                                    .map_err(|_| Error::internal("Invalid SQS plaintext"))
                            })
                    }
                }
                None => Err(copy_error(result.as_ref().unwrap_err())),
            };
            prepared
                .records
                .insert(id.clone(), (body.clone(), metadata.clone(), value));
        }
    }
    Ok(prepared)
}

pub(super) async fn prepare_receive(
    store: &Store,
    ctx: &Context,
    input: &Value,
    services: Option<&Discovery>,
) -> Result<encryption::Decryption, Error> {
    let records = {
        let db = store.lock()?;
        authorization::check(&db, ctx, "ReceiveMessage", input)?;
        let Selection {
            queue,
            max,
            time,
            replay,
            rows,
            ..
        } = selection(&db, ctx, input)?;
        let mut count = 0;
        let mut blocked = HashSet::new();
        let mut records = Vec::new();
        for (sequence, available, group, _) in rows {
            if let Some(replay) = &replay {
                if !replay.contains_key(&sequence) {
                    continue;
                }
            } else {
                if count == max {
                    break;
                }
                if fifo(&queue) && blocked.contains(&group) {
                    continue;
                }
                if available > time {
                    if fifo(&queue) {
                        blocked.insert(group);
                    }
                    continue;
                }
            }
            let (id, body, metadata, receives): (String, String, Option<String>, i64) = db
                .query_row(
                    "SELECT id,body,encryption,queue_receives FROM messages WHERE sequence=?1",
                    [sequence],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                )?;
            if replay.is_none() && dead_letter(&db, ctx, &queue, receives)?.is_some() {
                continue;
            }
            count += 1;
            if let Some(metadata) = metadata {
                let metadata: Value = serde_json::from_str(&metadata)?;
                if metadata["Remote"] == true {
                    records.push((id, body, metadata));
                }
            }
        }
        records
    };
    decrypt_records(ctx, records, services).await
}

async fn receive(
    store: &Store,
    messages: &tokio::sync::Notify,
    ctx: &Context,
    input: &Value,
    services: Option<&Discovery>,
) -> Result<Value, Error> {
    let wait = {
        let db = store.lock()?;
        let queue = find_queue(&db, ctx, required(input, "QueueUrl")?)?;
        integer(
            input,
            "WaitTimeSeconds",
            attr_int(&queue, "ReceiveMessageWaitTimeSeconds"),
            0,
            20,
        )?
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(wait as u64);
    loop {
        let notified = messages.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let mut result = Err(encryption::changed());
        for _ in 0..3 {
            let current = authorization::resolve(store, services, ctx).await?;
            let prepared = prepare_receive(store, &current, input, services).await?;
            let current = authorization::resolve(store, services, &current).await?;
            result = receive_matching_prepared(store, &current, input, |_| true, Some(&prepared), None);
            if !matches!(&result,Err(error) if error.code=="RequestThrottled") {
                break;
            }
        }
        let result = result?;
        if result.get("Messages").is_some() || tokio::time::Instant::now() >= deadline {
            return Ok(result);
        }
        tokio::select! {_=notified=>{},_=tokio::time::sleep_until(deadline.min(tokio::time::Instant::now()+Duration::from_millis(100)))=>{}}
    }
}
