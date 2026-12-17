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

pub(super) async fn prepare_send(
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
    encrypt_message(store, ctx, queue, &message.body, services)
        .await
        .map(Some)
}

// A service producer prepares remote encryption outside its transaction, then
// rechecks queue ownership/configuration while committing its own acknowledgement.
pub(crate) struct PreparedDelivery {
    pub(super) queue: Queue,
    pub(super) encrypted: Option<encryption::PreparedSend>,
    pub(super) caller: Option<Context>,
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
    Ok(PreparedDelivery { queue, encrypted, caller: None })
}
impl PreparedDelivery {
    pub(crate) fn send(&self, db: &Connection, arn: &str, input: &Value) -> Result<Value, Error> {
        let (ctx, current) = queue_from_arn(db, arn)?;
        if current.identity != self.queue.identity
            || current.attributes != self.queue.attributes
            || current.kms_remote != self.queue.kms_remote
        {
            return Err(encryption::changed());
        }
        let caller = self.caller.as_ref().unwrap_or(&ctx);
        if self.caller.is_some() {
            let mut request = input.clone();
            request["QueueUrl"] = json!(queue_url(&ctx, &current.name));
            authorization::check(db, caller, "SendMessage", &request)?;
        }
        send_prepared(db, caller, &current, input, self.encrypted.as_ref(), crate::request_metadata::trace_header().as_deref())
    }
}

pub(super) async fn encrypt_message(
    store: &Store,
    ctx: &Context,
    queue: &Queue,
    body: &str,
    services: Option<&Discovery>,
) -> Result<encryption::PreparedSend, Error> {
    let key = queue.attributes.get("KmsMasterKeyId").ok_or_else(|| Error::internal("Missing SQS KMS key"))?;
    let slot = format!("send:{key}");
    let cached = data_keys::get(&*store.lock()?,ctx,&queue.identity,&slot)?;
    let fresh = cached.as_ref().is_some_and(|c|c.fresh(data_keys::period(queue)));
    let (material,metadata) = if fresh {
        let cached = cached.unwrap();
        (cached.material,cached.metadata)
    } else {
        let (key_id,material) = data_keys::generate();
        let arn = queue_arn(ctx,&queue.account,&queue.name);
        let owner = Context { account:queue.account.clone(),identity:None,access_key:String::new(),..ctx.clone() };
        let result = async {
            let response = services.ok_or_else(unavailable)?.json(&owner,"kms","AwsEmulatedKms.EncryptSqsMessages",
                &json!({"Caller":encryption::caller(ctx),"Records":[{"KeyId":key,"Plaintext":STANDARD.encode(&material),"EncryptionContext":{"aws:sqs:arn":arn,"MessageId":key_id}}]})).await.map_err(encryption::kms_error)?;
            let records = response["Records"].as_array().filter(|v|v.len()==1).ok_or_else(||Error::internal("Invalid KMS SQS batch"))?;
            let record = &records[0];
            let resolved = required(record,"KeyId")?;
            let prefix = format!("arn:{}:kms:{}:",ctx.partition(),ctx.region);
            if !resolved.strip_prefix(&prefix).and_then(|v|v.split_once(":key/")).is_some_and(|(account,id)|account.len()==12 && account.bytes().all(|b|b.is_ascii_digit()) && !id.is_empty() && !id.contains('/')) {
                return Err(Error::internal("Invalid KMS key scope"));
            }
            let wrapped = required(record,"CiphertextBlob")?;
            STANDARD.decode(wrapped).map_err(|_|Error::internal("Invalid KMS ciphertext"))?;
            Ok(data_keys::metadata(&arn,resolved,&key_id,wrapped,true))
        }.await;
        match result {
            Ok(metadata) => {
                data_keys::put(&*store.lock()?,ctx,&queue.identity,&slot,&material,&metadata)?;
                (material,metadata)
            }
            Err(error) if data_keys::unavailable(&error) && cached.is_some() => {
                let cached = cached.unwrap();
                (cached.material,cached.metadata)
            }
            Err(error) => {
                data_keys::discard(&*store.lock()?,ctx,&queue.identity,&slot)?;
                return Err(error);
            },
        }
    };
    let id = uuid::Uuid::new_v4().to_string();
    Ok(encryption::PreparedSend {
        ciphertext:data_keys::seal(&material,&metadata,&id,body)?, id,
        encryption:metadata, identity:queue.identity.clone(),attributes:queue.attributes.clone(),body:body.to_owned(),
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
    metrics::access(&*store.lock()?, ctx, &input)?;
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
                Ok(prepared) => send_prepared(&tx, ctx, &current, entry, prepared.as_ref(), crate::request_metadata::trace_header().as_deref()),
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
    store: &Store,
    ctx: &Context,
    records: Vec<(String, String, Value)>,
    services: Option<&Discovery>,
) -> Result<encryption::Decryption, Error> {
    let mut prepared = encryption::Decryption {
        records: BTreeMap::new(),
    };
    let mut legacy = Vec::new();
    for (id,body,metadata) in records {
        if metadata.get("DataKey").is_some() {
            let value = decrypt_envelope(store,ctx,&id,&body,&metadata,services).await;
            prepared.records.insert(id,(body,metadata,value));
        } else { legacy.push((id,body,metadata)); }
    }
    let caller = encryption::caller(ctx);
    for chunk in legacy.chunks(5) {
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

async fn decrypt_envelope(store: &Store, ctx: &Context, id: &str, body: &str, metadata: &Value, services: Option<&Discovery>) -> Result<String,Error> {
    let (scope,period,cached) = {
        let db = store.lock()?;
        let (scope,period) = data_keys::consumer(&db,id)?;
        let cached = data_keys::get(&db,ctx,&scope,&data_keys::receive_slot(metadata))?;
        (scope,period,cached)
    };
    let fresh = cached.as_ref().is_some_and(|c|c.fresh(period));
    let material = if fresh { cached.unwrap().material } else {
        let owner = Context {account:metadata["QueueArn"].as_str().and_then(|a|a.split(':').nth(4)).unwrap_or(&ctx.account).into(),identity:None,access_key:String::new(),..ctx.clone()};
        let result = async {
            let response = services.ok_or_else(unavailable)?.json(&owner,"kms","AwsEmulatedKms.DecryptSqsMessages",
                &json!({"Caller":encryption::caller(ctx),"Records":[{"KeyId":metadata["KmsKeyId"],"CiphertextBlob":metadata["DataKey"]["CiphertextBlob"],"EncryptionContext":data_keys::context(metadata)}]})).await.map_err(encryption::kms_error)?;
            let record = response["Records"].as_array().filter(|v|v.len()==1).and_then(|v|v.first()).ok_or_else(||Error::internal("Invalid KMS SQS batch"))?;
            if record["Error"].is_object() {
                return Err(encryption::kms_error(Error::new(required(&record["Error"],"Code")?,required(&record["Error"],"Message")?)));
            }
            if record["KeyId"] != metadata["KmsKeyId"] { return Err(Error::internal("Invalid KMS key identity")); }
            STANDARD.decode(required(record,"Plaintext")?).map_err(|_|Error::internal("Invalid KMS plaintext"))
        }.await;
        match result {
            Ok(material) => {
                data_keys::put(&*store.lock()?,ctx,&scope,&data_keys::receive_slot(metadata),&material,metadata)?;
                material
            }
            Err(error) if data_keys::unavailable(&error) && cached.is_some() => cached.unwrap().material,
            Err(error) => {
                data_keys::discard(&*store.lock()?,ctx,&scope,&data_keys::receive_slot(metadata))?;
                return Err(error);
            },
        }
    };
    let ciphertext = STANDARD.decode(body).map_err(|_|Error::new("KmsInvalidState","Invalid SQS ciphertext"))?;
    String::from_utf8(data_keys::open(&material,metadata,id,&ciphertext)?).map_err(|_|Error::internal("Invalid SQS plaintext"))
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
    decrypt_records(store, ctx, records, services).await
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
