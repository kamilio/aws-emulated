//! Role-backed service messages use the same IAM and KMS checks as SDK sends.
use super::*;

fn source(ctx: &Context, input: &Value) -> Result<(), Error> {
    authorization::internal(ctx)?;
    let prefix = format!("arn:{}:scheduler:{}:{}:schedule-group/", ctx.partition(), ctx.region, ctx.account);
    if ctx.identity.is_some() || input["Service"] != "scheduler"
        || !input["SourceArn"].as_str().and_then(|v|v.strip_prefix(&prefix)).is_some_and(|v|!v.is_empty() && !v.contains('/'))
        || !input["QueueArn"].as_str().is_some_and(|v|v.starts_with(&format!("arn:{}:sqs:{}:",ctx.partition(),ctx.region)))
    {
        return Err(Error { status: axum::http::StatusCode::FORBIDDEN,
            ..Error::new("AccessDenied", "Invalid SQS service role source") });
    }
    Ok(())
}

fn request(db: &Connection, input: &Value) -> Result<Value, Error> {
    let (owner, queue) = queue_from_arn(db, required(input, "QueueArn")?)?;
    // The internal Scheduler delivery path can retry with a smaller body.
    // Account for the exact serialized attributes using the normal SQS limit.
    if input["DeadLetter"] == true {
        let size = message_size(input);
        let maximum = attr_int(&queue, "MaximumMessageSize") as usize;
        if size > maximum {
            let mut error = Error::new("InvalidParameterValue", "Message exceeds MaximumMessageSize");
            let overhead = size - required(input, "MessageBody")?.len();
            error.details.insert("maxBodyBytes".into(), json!(maximum.saturating_sub(overhead)));
            return Err(error);
        }
    }
    let mut request = input.clone();
    request["QueueUrl"] = json!(queue_url(&owner, &queue.name));
    Ok(request)
}

pub(crate) fn send(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    source(ctx, input)?;
    let caller = Context { identity: Some(crate::service_role::identity(db, ctx, input)?), ..ctx.clone() };
    let request = request(db, input)?;
    authorization::check(db, &caller, "SendMessage", &request)?;
    let (_, queue) = queue_from_arn(db, required(input,"QueueArn")?)?;
    if request.get("Entries").is_some() {
        return batch(db, &caller, &queue, "SendMessageBatch", &request);
    }
    super::send(db, &caller, &queue, &request)
}

pub fn send_message(store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let result = send(&tx, ctx, input)?;
    tx.commit()?;
    Ok(result)
}

#[cfg(feature = "discovery")]
pub(crate) async fn prepare(
    store: &Store, ctx: &Context, input: &Value, services: Option<&crate::discovery::Discovery>,
) -> Result<discovered::PreparedDelivery, Error> {
    source(ctx, input)?;
    let caller = Context { identity: Some(crate::service_role::resolve(store, ctx, input, services).await?), ..ctx.clone() };
    let caller = authorization::resolve(store, services, &caller).await?;
    let (request, queue) = {
        let db = store.lock()?;
        let request = request(&db, input)?;
        authorization::check(&db, &caller, "SendMessage", &request)?;
        (request, queue_from_arn(&db, required(input,"QueueArn")?)?.1)
    };
    let messages = if request.get("Entries").is_some() {
        entries(&queue, "SendMessageBatch", &request)?
    } else {
        std::slice::from_ref(&request)
    };
    let mut encrypted = Vec::new();
    if queue.kms_remote == Some(true) {
        for message in messages {
            encrypted.push(discovered::prepare_send(store, &caller, &queue, message, services).await);
        }
    }
    Ok(discovered::PreparedDelivery { queue, encrypted, caller: Some(caller) })
}

#[cfg(feature = "discovery")]
pub async fn send_message_discovered(
    store: &Store, ctx: &Context, input: &Value, services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    let prepared = prepare(store, ctx, input, services).await?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let result = prepared.send(&tx, required(input,"QueueArn")?, input)?;
    tx.commit()?;
    Ok(result)
}
