//! Scoped queue operations for independently running Lambda consumers.
use super::*;

pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    authorization::internal(ctx)?;
    let ctx = delegated(ctx, input)?;
    handle_prepared(store, &ctx, action, input, None)
}

fn handle_prepared(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    prepared: Option<&encryption::Decryption>,
) -> Result<Value, Error> {
    let identity = input
        .get("SourceIdentity")
        .map(|_| required(input, "SourceIdentity"))
        .transpose()?;
    let arn = required(input, "SourceARN")?;
    if action == "ReceiveLambdaMessages" {
        let (owner, name) = {
            let db = store.lock()?;
            let (owner, queue) = source(&db, ctx, arn, action, input)?;
            (owner, queue.name)
        };
        let budget = integer(input, "Bytes", 6 * 1024 * 1024, 0, 6 * 1024 * 1024)? as usize;
        let mut size = 0;
        let mut full = false;
        let mut receive = input.clone();
        receive["QueueUrl"] = json!(format!("/{}/{name}", owner.account));
        receive["MessageSystemAttributeNames"] = json!(["All"]);
        receive["MessageAttributeNames"] = json!(["All"]);
        let mut result = receive_matching_prepared(
            store,
            ctx,
            &receive,
            |message| {
                let length =
                    serde_json::to_vec(&crate::sqs_event::record(message, arn, &ctx.region))
                        .expect("event JSON")
                        .len()
                        + 1;
                if size + length > budget {
                    full = true;
                    return false;
                }
                size += length;
                true
            },
            prepared,
            identity,
        )?;
        result["Full"] = json!(full);
        return Ok(result);
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let (_, queue) = source(&tx, ctx, arn, action, input)?;
    check_identity(&queue, identity)?;
    let result = match action {
        "GetLambdaSource" => {
            json!({"SourceARN":arn,"SourceIdentity":queue.identity,"Attributes":queue.attributes})
        }
        "ReadLambdaMessages" => {
            json!({"Messages":live_lambda_receipts_prepared(&tx, ctx, arn, messages(input)?,prepared)?})
        }
        "SettleLambdaMessages" => {
            let records = messages(input)?;
            let retained = array_strings(input, "Retained")?
                .into_iter()
                .collect::<HashSet<_>>();
            if retained.iter().any(|id| {
                !records
                    .iter()
                    .any(|m| m["MessageId"].as_str() == Some(id.as_str()))
            }) {
                return Err(Error::new(
                    "InvalidParameterValue",
                    "Retained IDs must belong to this receipt batch",
                ));
            }
            let visibility = input
                .get("VisibilityTimeout")
                .map(|_| integer(input, "VisibilityTimeout", 30, 0, 43200))
                .transpose()?;
            let request = input
                .get("RequestId")
                .map(|_| required(input, "RequestId"))
                .transpose()?;
            let fingerprint = format!("{:x}", Sha256::digest(serde_json::to_vec(input)?));
            if let Some(request) = request {
                let saved: Option<(String, String, String, i64)> = tx
                    .query_row(
                        "SELECT account,region,fingerprint,deleted_count FROM sqs_lambda_settlements WHERE id=?1",
                        [request],
                        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                    )
                    .optional()?;
                if let Some((account, region, old, deleted)) = saved {
                    if account != ctx.account || region != ctx.region || old != fingerprint {
                        return Err(Error::new(
                            "InvalidParameterValue",
                            "Settlement request ID was reused with different input",
                        ));
                    }
                    return Ok(json!({"DeletedCount":deleted}));
                }
            }
            let deleted = settle_lambda_batch(&tx, arn, records, &retained, visibility)?;
            if let Some(request) = request {
                tx.execute("INSERT INTO sqs_lambda_settlements(id,account,region,fingerprint,applied,deleted_count) VALUES(?1,?2,?3,?4,?5,?6)",params![request,ctx.account,ctx.region,fingerprint,now(),deleted])?;
                // No SQS message survives the maximum fourteen-day retention period.
                tx.execute(
                    "DELETE FROM sqs_lambda_settlements WHERE applied<?1",
                    [now() - 1_209_600_000],
                )?;
            }
            json!({"DeletedCount":deleted})
        }
        _ => return Err(Error::unsupported("SQS Lambda source operation")),
    };
    tx.commit()?;
    Ok(result)
}

fn messages(input: &Value) -> Result<&[Value], Error> {
    let messages = input["Messages"]
        .as_array()
        .filter(|v| v.len() <= 10000)
        .ok_or_else(|| {
            Error::new(
                "InvalidParameterValue",
                "Messages must contain at most 10000 receipts",
            )
        })?;
    for message in messages {
        required(message, "MessageId")?;
        required(message, "ReceiptHandle")?;
    }
    Ok(messages)
}

#[cfg(feature = "discovery")]
pub async fn handle_discovered(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    authorization::internal(ctx)?;
    let ctx = delegated(ctx, input)?;
    let ctx = authorization::resolve(store, services, &ctx).await?;
    let ctx = &ctx;
    if !matches!(action, "ReceiveLambdaMessages" | "ReadLambdaMessages") {
        return handle_prepared(store, ctx, action, input, None);
    }
    let arn = required(input, "SourceARN")?;
    let (owner, name) = {
        let (owner, queue) = source(&*store.lock()?, ctx, arn, action, input)?;
        (owner, queue.name)
    };
    for _ in 0..3 {
        let prepared = if action == "ReceiveLambdaMessages" {
            let mut receive = input.clone();
            receive["QueueUrl"] = json!(format!("/{}/{name}", owner.account));
            discovered::prepare_receive(store, ctx, &receive, services).await?
        } else {
            let records = {
                let db = store.lock()?;
                let (_, queue) = source(&db, ctx, arn, action, input)?;
                let mut records = Vec::new();
                for message in messages(input)? {
                    let id = required(message, "MessageId")?;
                    let stored:Option<(String,Option<String>)>=db.query_row("SELECT body,encryption FROM messages WHERE queue=?1 AND id=?2 AND receipt=?3 AND available>?4 AND expires>?4",params![queue.id,id,required(message,"ReceiptHandle")?,now()],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
                    if let Some((body, Some(metadata))) = stored {
                        let metadata: Value = serde_json::from_str(&metadata)?;
                        if metadata["Remote"] == true {
                            records.push((id.to_owned(), body, metadata));
                        }
                    }
                }
                records
            };
            discovered::decrypt_records(store, ctx, records, services).await?
        };
        match handle_prepared(store, ctx, action, input, Some(&prepared)) {
            Err(error) if error.code == "RequestThrottled" => continue,
            result => return result,
        }
    }
    Err(encryption::changed())
}

// Optional immutable resource guard for independent consumers. Public SQS callers
// and existing Lambda readers retain their current behavior when it is absent.
pub(super) fn check_identity(queue: &Queue, expected: Option<&str>) -> Result<(), Error> {
    if expected.is_some_and(|identity| identity != queue.identity) {
        return Err(Error::new(
            "SourceIdentityChanged",
            "The queue was replaced; recreate the consumer to bind to the new queue",
        ));
    }
    Ok(())
}

// The private RPC is restricted to the service/bootstrap caller. Persisted retries
// carry only the original role identity; permissions are read again on every call.
fn delegated(ctx: &Context, input: &Value) -> Result<Context, Error> {
    let mut caller = ctx.clone();
    if let Some(principal) = input.get("ExecutionPrincipal") {
        let arn = required(principal, "Arn")?;
        let id = required(principal, "UserId")?;
        let prefix = format!("arn:{}:sts::{}:assumed-role/", ctx.partition(), ctx.account);
        if !arn.strip_prefix(&prefix).is_some_and(|s| {
            s.split_once('/')
                .is_some_and(|(role, session)| !role.is_empty() && !session.is_empty())
        }) || !id
            .split_once(':')
            .is_some_and(|(role, session)| role.starts_with("AROA") && !session.is_empty())
        {
            return Err(Error::new(
                "AccessDenied",
                "Invalid Lambda execution principal",
            ));
        }
        caller.identity = Some(json!({"Arn":arn,"UserId":id,"SessionType":"Role"}));
        caller.access_key.clear();
    }
    Ok(caller)
}

fn source(
    db: &Connection,
    ctx: &Context,
    arn: &str,
    action: &str,
    input: &Value,
) -> Result<(Context, Queue), Error> {
    let (owner, queue) = queue_from_arn(db, arn)?;
    if owner.region != ctx.region {
        return Err(Error::new(
            "InvalidParameterValue",
            "SQS source must belong to the function region",
        ));
    }
    let request = json!({"QueueUrl":format!("/{}/{}",owner.account,queue.name)});
    let mut actions = Vec::new();
    match action {
        "GetLambdaSource" => {
            actions.extend(["GetQueueAttributes", "ReceiveMessage", "DeleteMessage"])
        }
        "ReceiveLambdaMessages" | "ReadLambdaMessages" => actions.push("ReceiveMessage"),
        "SettleLambdaMessages" => {
            let retained = array_strings(input, "Retained")?;
            let records = messages(input)?;
            if records
                .iter()
                .any(|v| !retained.iter().any(|id| v["MessageId"] == *id))
            {
                actions.push("DeleteMessage");
            }
            // Lambda's managed SQS policy grants ReceiveMessage for owning/renewing
            // the receive lease, without requiring public ChangeMessageVisibility.
            if !retained.is_empty() {
                actions.push("ReceiveMessage");
            }
        }
        _ => return Err(Error::unsupported("SQS Lambda source operation")),
    }
    for action in actions {
        authorization::check(db, ctx, action, &request)?;
    }
    Ok((owner, queue))
}

#[cfg(feature = "lambda")]
pub(crate) fn source_attributes(db: &Connection, ctx: &Context, arn: &str) -> Result<Value, Error> {
    let (_, queue) = source(db, ctx, arn, "GetLambdaSource", &json!({}))?;
    Ok(json!(queue.attributes))
}
