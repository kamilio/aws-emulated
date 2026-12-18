#[cfg(feature = "discovery")]
mod discovered;
mod encryption;
#[cfg(any(feature = "kms", feature = "discovery"))]
pub(crate) mod data_keys;
#[cfg(feature = "discovery")]
pub use discovered::handle as handle_discovered;
#[cfg(all(feature = "discovery", any(feature = "sns", feature = "eventbridge", feature = "scheduler")))]
pub(crate) use discovered::prepare_delivery;
#[cfg(all(feature = "discovery", feature = "scheduler"))]
pub(crate) use discovered::PreparedDelivery;
pub mod lambda;
mod permissions;
mod authorization;
pub mod service;
mod redrive;
mod metrics;
pub use metrics::publish as publish_metrics;
#[cfg(feature = "discovery")]
pub use metrics::publish_discovered as publish_metrics_discovered;
use crate::{Context, Error, Store};
use base64::Engine;
use md5::{Digest, Md5};
pub use redrive::tick;
#[cfg(feature = "discovery")]
pub use redrive::tick_discovered;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Map, Value, json};
use sha2::Sha256;
use std::{
    collections::{BTreeMap, HashSet},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

struct HttpState {
    store: Store,
    #[cfg(feature = "discovery")]
    services: Option<crate::discovery::Discovery>,
    endpoint: String,
    messages: tokio::sync::Notify,
}

/// Open a persistent SQS endpoint with JSON and Query protocol support.
///
/// Call within a Tokio runtime. Background message redrive stops when the router
/// and outstanding requests are dropped. No other AWS service or runtime starts.
pub fn router(
    data: impl AsRef<std::path::Path>,
    endpoint: &str,
) -> Result<axum::Router, Box<dyn std::error::Error>> {
    router_inner(
        data,
        endpoint,
        #[cfg(feature = "discovery")]
        None,
    )
}

/// Embed SQS with independent KMS and credential discovery.
#[cfg(feature = "discovery")]
pub fn router_discovered(
    data: impl AsRef<std::path::Path>,
    endpoint: &str,
    services: crate::discovery::Discovery,
) -> Result<axum::Router, Box<dyn std::error::Error>> {
    router_inner(data, endpoint, Some(services))
}

fn router_inner(
    data: impl AsRef<std::path::Path>,
    endpoint: &str,
    #[cfg(feature = "discovery")] services: Option<crate::discovery::Discovery>,
) -> Result<axum::Router, Box<dyn std::error::Error>> {
    use axum::{
        body::Bytes,
        extract::State,
        http::{HeaderMap, Method, Uri},
    };
    use std::sync::Arc;
    let endpoint = url::Url::parse(endpoint)?;
    if !matches!(endpoint.scheme(), "http" | "https")
        || endpoint.host_str().is_none()
        || endpoint.path() != "/"
        || endpoint.query().is_some()
        || endpoint.fragment().is_some()
        || !endpoint.username().is_empty()
        || endpoint.password().is_some()
    {
        return Err("SQS endpoint must be an HTTP(S) origin".into());
    }
    let runtime = tokio::runtime::Handle::try_current()?;
    let state = Arc::new(HttpState {
        store: Store::open(data.as_ref())?,
        #[cfg(feature = "discovery")]
        services,
        endpoint: endpoint.as_str().trim_end_matches('/').to_owned(),
        messages: tokio::sync::Notify::new(),
    });
    let worker = Arc::downgrade(&state);
    runtime.spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_millis(100));
        loop {
            interval.tick().await;
            let Some(state) = worker.upgrade() else { break };
            #[cfg(feature = "discovery")]
            let result = tick_discovered(&state.store, state.services.as_ref()).await;
            #[cfg(not(feature = "discovery"))]
            let result = tick(&state.store);
            match result {
                Ok(count) if count > 0 => state.messages.notify_waiters(),
                Ok(_) => {}
                Err(error) => tracing::error!(%error, "SQS message move failed"),
            }
        }
    });
    let worker = Arc::downgrade(&state);
    runtime.spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_millis(200));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            let Some(state) = worker.upgrade() else { break };
            #[cfg(feature = "discovery")]
            let sampled = publish_metrics_discovered(&state.store, state.services.as_ref());
            #[cfg(not(feature = "discovery"))]
            let sampled = publish_metrics(&state.store);
            if let Err(error) = sampled {
                tracing::warn!(%error, "SQS backlog metrics will retry");
            }
            if let Err(error) = crate::service_metrics::deliver(
                &state.store,
                #[cfg(feature = "discovery")]
                state.services.as_ref(),
            ).await {
                tracing::warn!(%error, "SQS metric delivery will retry");
            }
        }
    });
    Ok(axum::Router::new()
        .fallback(
            |State(state): State<Arc<HttpState>>,
             method: Method,
             uri: Uri,
             headers: HeaderMap,
             body: Bytes| async move {
                if !matches!(method, Method::GET | Method::POST) {
                    return Error::unsupported("SQS HTTP method").json_response();
                }
                let request = match crate::protocol::Request::parse(&method, &uri, &headers, &body)
                {
                    Ok(request) => request,
                    Err(error) => return error.json_response(),
                };
                let mut ctx = Context::from_request(&headers, &uri, &state.endpoint);
                #[cfg(feature = "discovery")]
                let credentials = ctx
                    .resolve_credentials_discovered(
                        &state.store,
                        state.services.as_ref(),
                        &headers,
                        &uri,
                    )
                    .await;
                #[cfg(not(feature = "discovery"))]
                let credentials = ctx.resolve_credentials(&state.store, &headers, &uri);
                #[cfg(feature = "discovery")]
                if request.service == "AwsEmulatedTagging" {
                    let result = if let Err(error) = credentials { Err(error) }
                    else if request.input["Service"] != "sqs" { Err(Error::unsupported("SQS catalog request")) }
                    else { crate::tagging_catalog::handle(&state.store, &ctx, &request.action, &request.input, state.services.as_ref()).await };
                    return crate::protocol::respond(&request.service, &request.action, false, result);
                }
                let result = if !matches!(request.service.as_str(), "sqs" | "AwsEmulatedSqs") {
                    Err(Error::unsupported("Only SQS is enabled on this router"))
                } else if let Err(error) = credentials {
                    Err(error)
                } else if request.service == "AwsEmulatedSqs" {
                    #[cfg(feature = "discovery")]
                    {
                        if request.action == "SendServiceMessage" {
                            service::send_message_discovered(&state.store, &ctx, &request.input, state.services.as_ref()).await
                        } else {
                            lambda::handle_discovered(
                                &state.store,
                                &ctx,
                                &request.action,
                                &request.input,
                                state.services.as_ref(),
                            )
                            .await
                        }
                    }
                    #[cfg(not(feature = "discovery"))]
                    {
                        if request.action == "SendServiceMessage" {
                            service::send_message(&state.store, &ctx, &request.input)
                        } else {
                            lambda::handle(&state.store, &ctx, &request.action, &request.input)
                        }
                    }
                } else {
                    #[cfg(feature = "discovery")]
                    {
                        handle_discovered(
                            &state.store,
                            &state.messages,
                            &ctx,
                            &request.action,
                            request.input,
                            state.services.as_ref(),
                        )
                        .await
                    }
                    #[cfg(not(feature = "discovery"))]
                    {
                        handle(
                            &state.store,
                            &state.messages,
                            &ctx,
                            &request.action,
                            request.input,
                        )
                        .await
                    }
                };
                crate::protocol::respond("sqs", &request.action, request.query, result)
            },
        )
        .layer(axum::middleware::from_fn(crate::request_metadata::capture))
        .layer(axum::extract::DefaultBodyLimit::max(128 * 1024 * 1024))
        .with_state(state))
}

type Attributes = BTreeMap<String, String>;

struct Queue {
    account: String,
    id: i64,
    name: String,
    attributes: Attributes,
    tags: Attributes,
    created: i64,
    modified: i64,
    identity: String,
    kms_remote: Option<bool>,
}

pub async fn handle(
    store: &Store,
    messages: &tokio::sync::Notify,
    ctx: &Context,
    action: &str,
    input: Value,
) -> Result<Value, Error> {
    metrics::access(&*store.lock()?, ctx, &input)?;
    authorization::check(&*store.lock()?, ctx, action, &input)?;
    if let Err(error) = tick(store) {
        tracing::error!(%error, "SQS message move failed");
    }
    if action == "ReceiveMessage" {
        let wait = {
            let db = store.lock()?;
            let queue = find_queue(&db, ctx, required(&input, "QueueUrl")?)?;
            integer(
                &input,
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
            if let Err(error) = tick(store) {
                tracing::error!(%error, "SQS message move failed");
            }
            let result = receive(store, ctx, &input)?;
            if result.get("Messages").is_some() || tokio::time::Instant::now() >= deadline {
                return Ok(result);
            }
            tokio::select! {
                _ = notified => {},
                _ = tokio::time::sleep_until(deadline.min(tokio::time::Instant::now() + Duration::from_millis(100))) => {},
            }
        }
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let result = dispatch(&tx, ctx, action, &input, crate::request_metadata::trace_header().as_deref())?;
    tx.commit()?;
    drop(db);
    messages.notify_waiters();
    Ok(result)
}

pub(crate) fn dispatch(tx: &Connection, ctx: &Context, action: &str, input: &Value, trace: Option<&str>) -> Result<Value, Error> {
    authorization::check(tx, ctx, action, input)?;
    let result = match action {
        "CreateQueue" => create_queue(tx, ctx, input),
        "StartMessageMoveTask" => redrive::start(tx, ctx, input),
        "ListMessageMoveTasks" => redrive::list(tx, ctx, input),
        "CancelMessageMoveTask" => redrive::cancel(tx, ctx, input),
        "GetQueueUrl" => {
            let name = required(input, "QueueName")?;
            let mut owner = Context {
                identity: None,
                access_key: String::new(),
                account: ctx.account.clone(),
                region: ctx.region.clone(),
                endpoint: ctx.endpoint.clone(),
            };
            if let Some(account) = input.get("QueueOwnerAWSAccountId").and_then(Value::as_str) {
                owner.account = account.into();
            }
            let queue = queue_by_name(tx, &owner, name)?;
            Ok(json!({"QueueUrl":queue_url(&owner, &queue.name)}))
        }
        "ListQueues" => {
            let prefix = input
                .get("QueueNamePrefix")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let last = page_after(ctx, action, prefix, input)?;
            if !last.is_empty() && !last.starts_with(prefix) {
                return Err(Error::new(
                    "InvalidParameterValue",
                    "Invalid pagination token",
                ));
            }
            let max = integer(input, "MaxResults", 1000, 1, 1000)?;
            // Queue names are ASCII. The DEL suffix bounds a literal prefix using the
            // existing account/region/name index, including underscores and empty prefixes.
            let end = format!("{prefix}\x7f");
            let start = if last.is_empty() { prefix } else { &last };
            let mut statement = tx.prepare("SELECT name FROM queues WHERE account=?1 AND region=?2 AND name>=?3 AND name<?4 AND name<>?5 ORDER BY name LIMIT ?6")?;
            let mut names = statement
                .query_map(
                    params![ctx.account, ctx.region, start, end, last, max + 1],
                    |r| r.get::<_, String>(0),
                )?
                .collect::<Result<Vec<_>, _>>()?;
            let more = names.len() > max as usize;
            names.truncate(max as usize);
            let mut result = json!({"QueueUrls":names.iter().map(|name|queue_url(ctx,name)).collect::<Vec<_>>()});
            if input.get("MaxResults").is_some() && more {
                result["NextToken"] =
                    json!(page_token(ctx, action, prefix, names.last().expect("page")));
            }
            Ok(result)
        }
        _ => {
            let queue = find_queue(tx, ctx, required(input, "QueueUrl")?)?;
            match action {
                "DeleteQueue" => {
                    #[cfg(any(feature = "kms", feature = "discovery"))]
                    tx.execute("DELETE FROM sqs_cache.data_keys WHERE scope=?1",[&queue.identity])?;
                    redrive::deleting(tx, queue.id)?;
                    tx.execute("DELETE FROM queues WHERE id=?1", [queue.id])?;
                    Ok(json!({}))
                }
                "GetQueueAttributes" => get_attributes(tx, ctx, &queue, input),
                "AddPermission" | "RemovePermission" => {
                    permissions::update(tx, ctx, &queue, action, input)
                }
                "ListDeadLetterSourceQueues" => {
                    let owner = Context { account: queue.account.clone(), ..ctx.clone() };
                    let ctx = &owner;
                    let arn = queue_arn(ctx, &queue.account, &queue.name);
                    let last = page_after(ctx, action, &arn, input)?;
                    let max = integer(input, "MaxResults", 1000, 1, 1000)?;
                    let mut statement = tx.prepare("SELECT name FROM queues WHERE account=?1 AND region=?2 AND name>?3 AND json_extract(NULLIF(json_extract(attributes,'$.RedrivePolicy'),''),'$.deadLetterTargetArn')=?4 ORDER BY name LIMIT ?5")?;
                    let mut names = statement
                        .query_map(
                            params![ctx.account, ctx.region, last, arn, max + 1],
                            |row| row.get::<_, String>(0),
                        )?
                        .collect::<Result<Vec<_>, _>>()?;
                    let more = names.len() > max as usize;
                    names.truncate(max as usize);
                    let mut result = json!({"queueUrls":names.iter().map(|name|queue_url(ctx,name)).collect::<Vec<_>>()});
                    if input.get("MaxResults").is_some() && more {
                        result["NextToken"] =
                            json!(page_token(ctx, action, &arn, names.last().expect("page")));
                    }
                    Ok(result)
                }
                "SetQueueAttributes" => {
                    let changes = strings(input.get("Attributes"))?;
                    let mut attributes = queue.attributes.clone();
                    if changes.contains_key("FifoQueue") {
                        return Err(if fifo(&queue) {
                            Error::new(
                                "InvalidAttributeValue",
                                "Invalid value for the parameter FifoQueue. Reason: Modifying queue type is not supported.",
                            )
                        } else {
                            Error::new("InvalidAttributeName", "Unknown Attribute FifoQueue.")
                        });
                    }
                    attributes.extend(changes.clone());
                    validate_attributes(
                        tx,
                        ctx,
                        &queue.name,
                        &attributes,
                        changes.contains_key("RedrivePolicy"),
                    )?;
                    encryption::configure(&mut attributes, &changes)?;
                    if let Some(retention) = changes.get("MessageRetentionPeriod") {
                        let period = retention.parse::<i64>().expect("validated retention");
                        let time = now();
                        // Discard already-expired messages before extending any deadlines.
                        tx.execute(
                            "DELETE FROM messages WHERE queue=?1 AND expires<=?2",
                            params![queue.id, time],
                        )?;
                        // Adjust saved deadlines, retaining each message's own retention origin.
                        // FIFO dead letters can have an older SentTimestamp than that origin.
                        tx.execute(
                            "UPDATE messages SET expires=expires+?1 WHERE queue=?2",
                            params![
                                (period - attr_int(&queue, "MessageRetentionPeriod")) * 1000,
                                queue.id
                            ],
                        )?;
                        tx.execute(
                            "DELETE FROM messages WHERE queue=?1 AND expires<=?2",
                            params![queue.id, time],
                        )?;
                    }
                    if fifo(&queue)
                        && let Some(delay) = changes.get("DelaySeconds")
                    {
                        let delay = delay.parse::<i64>().expect("validated delay");
                        let retention = attributes["MessageRetentionPeriod"]
                            .parse::<i64>()
                            .expect("validated retention");
                        // A FIFO delay change applies from arrival in this queue, until
                        // its first delivery here. Dead letters retain an older sent time.
                        tx.execute(
                            "UPDATE messages SET available=expires-?1+?2 WHERE queue=?3 AND queue_receives=0",
                            params![retention * 1000, delay * 1000, queue.id],
                        )?;
                    }
                    tx.execute(
                        "UPDATE queues SET attributes=?1, modified=?2,kms_remote=COALESCE(kms_remote,?4) WHERE id=?3",
                        params![serde_json::to_string(&attributes)?, now() / 1000, queue.id,encryption::binding(tx,&attributes)?],
                    )?;
                    Ok(json!({}))
                }
                "TagQueue" => {
                    let mut tags = queue.tags.clone();
                    tags.extend(strings(input.get("Tags"))?);
                    validate_tags(&tags)?;
                    tx.execute(
                        "UPDATE queues SET tags=?1 WHERE id=?2",
                        params![serde_json::to_string(&tags)?, queue.id],
                    )?;
                    Ok(json!({}))
                }
                "UntagQueue" => {
                    let mut tags = queue.tags.clone();
                    for key in array_strings(input, "TagKeys")? {
                        tags.remove(&key);
                    }
                    tx.execute(
                        "UPDATE queues SET tags=?1 WHERE id=?2",
                        params![serde_json::to_string(&tags)?, queue.id],
                    )?;
                    Ok(json!({}))
                }
                "ListQueueTags" => Ok(json!({"Tags":queue.tags})),
                "PurgeQueue" => {
                    tx.execute("DELETE FROM messages WHERE queue=?1", [queue.id])?;
                    Ok(json!({}))
                }
                "SendMessage" => send_prepared(tx, ctx, &queue, input, None, trace),
                "DeleteMessage" => delete(tx, &queue, input),
                "ChangeMessageVisibility" => visibility(tx, &queue, input),
                "SendMessageBatch" | "DeleteMessageBatch" | "ChangeMessageVisibilityBatch" => {
                    batch(tx, ctx, &queue, action, input)
                }
                _ => Err(Error::unsupported(action)),
            }
        }
    }?;
    encryption::cleanup(tx)?;
    Ok(result)
}

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}
fn required<'a>(input: &'a Value, name: &str) -> Result<&'a str, Error> {
    input
        .get(name)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| Error::new("MissingParameter", format!("{name} is required")))
}
fn integer(input: &Value, name: &str, default: i64, min: i64, max: i64) -> Result<i64, Error> {
    let value = match input.get(name) {
        None => default,
        Some(v) => v.as_i64().ok_or_else(|| {
            Error::new(
                "InvalidParameterValue",
                format!("{name} must be an integer"),
            )
        })?,
    };
    if !(min..=max).contains(&value) {
        return Err(Error::new(
            "InvalidParameterValue",
            format!("{name} must be between {min} and {max}"),
        ));
    }
    Ok(value)
}
fn strings(value: Option<&Value>) -> Result<Attributes, Error> {
    match value {
        None => Ok(Attributes::new()),
        Some(value) => serde_json::from_value(value.clone()).map_err(Into::into),
    }
}
fn array_strings(input: &Value, name: &str) -> Result<Vec<String>, Error> {
    input
        .get(name)
        .map(|v| serde_json::from_value(v.clone()).map_err(Into::into))
        .unwrap_or_else(|| Ok(vec![]))
}
fn queue_url(ctx: &Context, name: &str) -> String {
    format!("{}/{}/{}", ctx.endpoint, ctx.account, name)
}
fn queue_arn(ctx: &Context, account: &str, name: &str) -> String {
    format!(
        "arn:{}:sqs:{}:{}:{}",
        ctx.partition(),
        ctx.region,
        account,
        name
    )
}
fn attr_int(queue: &Queue, name: &str) -> i64 {
    queue
        .attributes
        .get(name)
        .and_then(|s| s.parse().ok())
        .unwrap_or_default()
}
fn fifo(queue: &Queue) -> bool {
    queue.name.ends_with(".fifo")
}
fn page_token(ctx: &Context, action: &str, selector: &str, last: &str) -> String {
    base64::engine::general_purpose::STANDARD.encode(json!({"account":ctx.account,"region":ctx.region,"action":action,"selector":selector,"last":last}).to_string())
}
fn page_after(ctx: &Context, action: &str, selector: &str, input: &Value) -> Result<String, Error> {
    let Some(token) = input.get("NextToken") else {
        return Ok(String::new());
    };
    let bad = || Error::new("InvalidParameterValue", "Invalid pagination token");
    let token = token.as_str().ok_or_else(bad)?;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(token)
        .map_err(|_| bad())?;
    let cursor: Value = serde_json::from_slice(&bytes).map_err(|_| bad())?;
    let last = cursor["last"]
        .as_str()
        .filter(|name| !name.is_empty() && name.len() <= 80)
        .ok_or_else(bad)?;
    let stem = last.strip_suffix(".fifo").unwrap_or(last);
    if stem.is_empty()
        || !stem
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    {
        return Err(bad());
    }
    if cursor["account"] != ctx.account
        || cursor["region"] != ctx.region
        || cursor["action"] != action
        || cursor["selector"] != selector
    {
        return Err(bad());
    }
    Ok(last.to_owned())
}

fn queue_by_name(db: &Connection, ctx: &Context, name: &str) -> Result<Queue, Error> {
    let row = db.query_row("SELECT id,name,attributes,tags,created,modified,identity,kms_remote FROM queues WHERE account=?1 AND region=?2 AND name=?3", params![ctx.account,ctx.region,name], |r| {
        Ok((r.get::<_,i64>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,String>(3)?,r.get::<_,i64>(4)?,r.get::<_,i64>(5)?,r.get::<_,String>(6)?,r.get::<_,Option<bool>>(7)?))
    }).optional()?.ok_or_else(|| Error::new("QueueDoesNotExist", "The specified queue does not exist"))?;
    let mut attributes = serde_json::from_str(&row.2)?;
    encryption::configure(&mut attributes, &Attributes::new())?;
    Ok(Queue {
        account: ctx.account.clone(),
        id: row.0,
        name: row.1,
        attributes,
        tags: serde_json::from_str(&row.3)?,
        created: row.4,
        modified: row.5,
        identity: row.6,
        kms_remote: row.7,
    })
}

fn find_queue(db: &Connection, ctx: &Context, url: &str) -> Result<Queue, Error> {
    let path = if url.starts_with('/') {
        url.to_owned()
    } else {
        url::Url::parse(url)
            .map_err(|_| Error::new("InvalidAddress", "Invalid queue URL"))?
            .path()
            .to_owned()
    };
    let parts: Vec<_> = path.trim_matches('/').split('/').collect();
    if parts.len() != 2 || parts[0].len() != 12 || !parts[0].bytes().all(|b| b.is_ascii_digit()) {
        return Err(Error::new(
            "QueueDoesNotExist",
            "The specified queue does not exist",
        ));
    }
    queue_by_name(db, &Context { account: parts[0].into(), ..ctx.clone() }, parts[1])
}

fn create_queue(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let name = required(input, "QueueName")?;
    let changes = strings(input.get("Attributes"))?;
    let is_fifo = changes.get("FifoQueue").is_some_and(|v| v == "true");
    let stem = if is_fifo {
        name.strip_suffix(".fifo").unwrap_or_default()
    } else {
        name
    };
    if stem.is_empty()
        || name.len() > 80
        || !stem
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(Error::new(
            "InvalidParameterValue",
            "Queue name must contain 1 to 80 alphanumeric, hyphen, or underscore characters; FIFO names end in .fifo",
        ));
    }
    let tags = strings(input.get("tags").or_else(|| input.get("Tags")))?;
    validate_tags(&tags)?;
    let mut attributes: Attributes = [
        ("DelaySeconds", "0"),
        ("MaximumMessageSize", "1048576"),
        ("MessageRetentionPeriod", "345600"),
        ("ReceiveMessageWaitTimeSeconds", "0"),
        ("VisibilityTimeout", "30"),
        ("SqsManagedSseEnabled", "true"),
    ]
    .into_iter()
    .map(|(k, v)| (k.into(), v.into()))
    .collect();
    if is_fifo {
        attributes.extend([
            ("FifoQueue".into(), "true".into()),
            ("ContentBasedDeduplication".into(), "false".into()),
            ("DeduplicationScope".into(), "queue".into()),
            ("FifoThroughputLimit".into(), "perQueue".into()),
        ]);
    }
    attributes.extend(changes.clone());
    validate_attributes(db, ctx, name, &attributes, true)?;
    encryption::configure(&mut attributes, &changes)?;
    match queue_by_name(db, ctx, name) {
        Ok(existing) => {
            for key in changes.keys() {
                if existing.attributes.get(key) != attributes.get(key) {
                    return Err(Error::new(
                        "QueueNameExists",
                        "A queue with this name exists with different attributes",
                    ));
                }
            }
            return Ok(json!({"QueueUrl":queue_url(ctx,name)}));
        }
        Err(error) if error.code == "QueueDoesNotExist" => {}
        Err(error) => return Err(error),
    }
    db.execute("INSERT INTO queues(account,region,name,attributes,tags,created,modified,identity,kms_remote,last_active) VALUES (?1,?2,?3,?4,?5,?6,?6,?7,?8,?9)", params![ctx.account,ctx.region,name,serde_json::to_string(&attributes)?,serde_json::to_string(&tags)?,now()/1000,uuid::Uuid::new_v4().to_string(),encryption::binding(db,&attributes)?,now()])?;
    Ok(json!({"QueueUrl":queue_url(ctx,name)}))
}

fn validate_tags(tags: &Attributes) -> Result<(), Error> {
    if tags.len() > 50
        || tags.iter().any(|(k, v)| {
            k.is_empty()
                || k.chars().count() > 128
                || v.chars().count() > 256
                || k.to_ascii_lowercase().starts_with("aws:")
        })
    {
        return Err(Error::new("InvalidParameterValue", "Invalid queue tags"));
    }
    Ok(())
}

fn validate_redrive_allow(ctx: &Context, value: &str) -> Result<(), Error> {
    if value.is_empty() {
        return Ok(());
    }
    let policy: Value = serde_json::from_str(value).map_err(|_| {
        Error::new(
            "InvalidParameterValue",
            "RedriveAllowPolicy must be a JSON object",
        )
    })?;
    if !policy.is_object() {
        return Err(Error::new(
            "InvalidParameterValue",
            "RedriveAllowPolicy must be a JSON object",
        ));
    }
    let permission = match policy.get("redrivePermission") {
        None => "allowAll",
        Some(value) => value.as_str().unwrap_or("").trim(),
    };
    if !matches!(permission, "allowAll" | "denyAll" | "byQueue") {
        return Err(Error::new(
            "InvalidAttributeValue",
            "Invalid redrivePermission",
        ));
    }
    let sources = policy.get("sourceQueueArns");
    if permission != "byQueue" {
        if sources.is_some() {
            return Err(Error::new(
                "InvalidParameterValue",
                "sourceQueueArns requires byQueue",
            ));
        }
        return Ok(());
    }
    let sources = sources
        .and_then(Value::as_array)
        .filter(|v| (1..=10).contains(&v.len()))
        .ok_or_else(|| {
            Error::new(
                "InvalidParameterValue",
                "byQueue requires one to ten sourceQueueArns",
            )
        })?;
    for source in sources {
        let fields: Vec<_> = source.as_str().unwrap_or("").trim().split(':').collect();
        if fields.len() != 6
            || fields[0] != "arn"
            || fields[1] != ctx.partition()
            || fields[2] != "sqs"
            || fields[3] != ctx.region
            || fields[4].len() != 12
            || !fields[4].bytes().all(|b| b.is_ascii_digit())
            || fields[5].is_empty()
        {
            return Err(Error::new(
                "InvalidParameterValue",
                "sourceQueueArns must contain SQS queue ARNs in this region",
            ));
        }
    }
    Ok(())
}

fn redrive_allowed(queue: &Queue, source: &str) -> Result<bool, Error> {
    let Some(value) = queue
        .attributes
        .get("RedriveAllowPolicy")
        .filter(|v| !v.is_empty())
    else {
        return Ok(true);
    };
    let policy: Value = serde_json::from_str(value)?;
    if !policy.is_object() {
        return Ok(false);
    }
    Ok(
        match policy
            .get("redrivePermission")
            .map(|v| v.as_str().unwrap_or("").trim())
        {
            None | Some("allowAll") => true,
            Some("byQueue") => policy["sourceQueueArns"].as_array().is_some_and(|sources| {
                sources
                    .iter()
                    .any(|arn| arn.as_str().is_some_and(|arn| arn.trim() == source))
            }),
            _ => false,
        },
    )
}

fn validate_attributes(
    db: &Connection,
    ctx: &Context,
    name: &str,
    attrs: &Attributes,
    redrive_changed: bool,
) -> Result<(), Error> {
    for (key, value) in attrs {
        let range = match key.as_str() {
            "DelaySeconds" => Some((0, 900)),
            "MaximumMessageSize" => Some((1024, 1048576)),
            "MessageRetentionPeriod" => Some((60, 1209600)),
            "ReceiveMessageWaitTimeSeconds" => Some((0, 20)),
            "VisibilityTimeout" => Some((0, 43200)),
            "KmsDataKeyReusePeriodSeconds" => Some((60, 86400)),
            "FifoQueue" | "ContentBasedDeduplication" | "SqsManagedSseEnabled" => {
                if !matches!(value.as_str(), "true" | "false") {
                    return Err(Error::new(
                        "InvalidAttributeValue",
                        format!("{key} must be true or false"),
                    ));
                }
                None
            }
            "DeduplicationScope" => {
                if !matches!(value.as_str(), "queue" | "messageGroup") {
                    return Err(Error::new(
                        "InvalidAttributeValue",
                        "Invalid DeduplicationScope",
                    ));
                }
                None
            }
            "FifoThroughputLimit" => {
                if !matches!(value.as_str(), "perQueue" | "perMessageGroupId") {
                    return Err(Error::new(
                        "InvalidAttributeValue",
                        "Invalid FifoThroughputLimit",
                    ));
                }
                None
            }
            "RedriveAllowPolicy" => {
                validate_redrive_allow(ctx, value)?;
                None
            }
            "Policy" => {
                if !value.is_empty() { permissions::validate(value)?; }
                None
            }
            "RedrivePolicy" => {
                if !value.is_empty() {
                    let policy: Value = serde_json::from_str(value)?;
                    let arn = required(&policy, "deadLetterTargetArn")?;
                    let count = policy
                        .get("maxReceiveCount")
                        .and_then(|v| {
                            v.as_i64()
                                .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
                        })
                        .unwrap_or(0);
                    if !(1..=1000).contains(&count) {
                        return Err(Error::new(
                            "InvalidParameterValue",
                            "Invalid maxReceiveCount",
                        ));
                    }
                    if !redrive_changed {
                        continue;
                    }
                    let target_name = arn.rsplit(':').next().unwrap_or_default();
                    let target = queue_by_name(db, ctx, target_name).map_err(|_| {
                        Error::new("InvalidParameterValue", "Dead letter queue does not exist")
                    })?;
                    if queue_arn(ctx, &ctx.account, target_name) != arn
                        || target_name == name
                        || fifo(&target) != name.ends_with(".fifo")
                    {
                        return Err(Error::new(
                            "InvalidParameterValue",
                            "Invalid dead letter queue",
                        ));
                    }
                    if !redrive_allowed(&target, &queue_arn(ctx, &ctx.account, name))? {
                        return Err(Error::new(
                            "InvalidParameterValue",
                            format!(
                                "Value RedrivePolicy(maxReceiveCount={count}, deadLetterTargetArn={arn}) for parameter RedrivePolicy is invalid. Reason: The value for the dead-letter queue's RedriveAllowPolicy attribute prevents you from completing this request."
                            ),
                        ));
                    }
                }
                None
            }
            "KmsMasterKeyId" => None,
            _ => {
                return Err(Error::new(
                    "InvalidAttributeName",
                    format!("Unknown attribute {key}"),
                ));
            }
        };
        if let Some((min, max)) = range
            && !value.parse::<i64>().is_ok_and(|v| (min..=max).contains(&v))
        {
            return Err(Error::new(
                "InvalidAttributeValue",
                format!("{key} must be between {min} and {max}"),
            ));
        }
        if !name.ends_with(".fifo")
            && matches!(
                key.as_str(),
                "ContentBasedDeduplication" | "DeduplicationScope" | "FifoThroughputLimit"
            )
        {
            return Err(Error::new(
                "InvalidAttributeName",
                format!("{key} requires a FIFO queue"),
            ));
        }
    }
    Ok(())
}

fn get_attributes(
    db: &Connection,
    ctx: &Context,
    queue: &Queue,
    input: &Value,
) -> Result<Value, Error> {
    let time = now();
    let (visible,inflight,delayed): (i64,i64,i64) = db.query_row(
        "SELECT COALESCE(SUM(available<=?2),0), COALESCE(SUM(available>?2 AND receipt IS NOT NULL),0), COALESCE(SUM(available>?2 AND receipt IS NULL),0) FROM messages WHERE queue=?1 AND expires>?2", params![queue.id,time], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
    let mut attrs = queue.attributes.clone();
    attrs.retain(|name, value| {
        !matches!(
            name.as_str(),
            "Policy" | "RedrivePolicy" | "RedriveAllowPolicy"
        ) || !value.is_empty()
    });
    attrs.extend([
        ("QueueArn".into(), queue_arn(ctx, &queue.account, &queue.name)),
        ("CreatedTimestamp".into(), queue.created.to_string()),
        ("LastModifiedTimestamp".into(), queue.modified.to_string()),
        ("ApproximateNumberOfMessages".into(), visible.to_string()),
        (
            "ApproximateNumberOfMessagesNotVisible".into(),
            inflight.to_string(),
        ),
        (
            "ApproximateNumberOfMessagesDelayed".into(),
            delayed.to_string(),
        ),
    ]);
    let names = array_strings(input, "AttributeNames")?;
    if !names.iter().any(|n| n == "All") {
        for name in &names {
            if !attrs.contains_key(name)
                && !matches!(
                    name.as_str(),
                    "Policy"
                        | "RedrivePolicy"
                        | "RedriveAllowPolicy"
                        | "KmsMasterKeyId"
                        | "KmsDataKeyReusePeriodSeconds"
                )
            {
                return Err(Error::new(
                    "InvalidAttributeName",
                    format!("Unknown attribute {name}"),
                ));
            }
        }
        attrs.retain(|k, _| names.contains(k));
    }
    Ok(json!({"Attributes":attrs}))
}

fn attribute_digest(attributes: &Value) -> Result<Option<String>, Error> {
    let map = attributes.as_object().ok_or_else(|| {
        Error::new(
            "InvalidParameterValue",
            "MessageAttributes must be an object",
        )
    })?;
    if map.is_empty() {
        return Ok(None);
    }
    if map.len() > 10 {
        return Err(Error::new(
            "InvalidParameterValue",
            "A message may have at most 10 attributes",
        ));
    }
    let mut digest = Md5::new();
    let sorted: BTreeMap<_, _> = map.iter().collect();
    for (name, value) in sorted {
        if name.is_empty()
            || name.len() > 256
            || name.starts_with('.')
            || name.ends_with('.')
            || name.contains("..")
            || name.to_ascii_lowercase().starts_with("aws.")
            || name.to_ascii_lowercase().starts_with("amazon.")
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
        {
            return Err(Error::new(
                "InvalidParameterValue",
                "Invalid message attribute name",
            ));
        }
        let kind = required(value, "DataType")?;
        for part in [name.as_bytes(), kind.as_bytes()] {
            digest.update((part.len() as u32).to_be_bytes());
            digest.update(part);
        }
        let bytes = match kind.split('.').next().unwrap_or_default() {
            "String" | "Number" => {
                digest.update([1]);
                required(value, "StringValue")?.as_bytes().to_vec()
            }
            "Binary" => {
                digest.update([2]);
                base64::engine::general_purpose::STANDARD
                    .decode(required(value, "BinaryValue")?)
                    .map_err(|_| Error::new("InvalidParameterValue", "Invalid binary attribute"))?
            }
            _ => {
                return Err(Error::new(
                    "InvalidParameterValue",
                    "Invalid message attribute data type",
                ));
            }
        };
        digest.update((bytes.len() as u32).to_be_bytes());
        digest.update(bytes);
    }
    Ok(Some(format!("{:x}", digest.finalize())))
}

// Size valid payload fields without changing per-entry validation in batch requests.
fn message_size(input: &Value) -> usize {
    let mut size = input["MessageBody"].as_str().map_or(0, str::len);
    if let Some(attributes) = input["MessageAttributes"].as_object() {
        for (name, value) in attributes {
            size += name.len() + value["DataType"].as_str().map_or(0, str::len);
            size += value["StringValue"].as_str().map_or(0, str::len);
            if let Some(binary) = value["BinaryValue"].as_str() {
                size += base64::engine::general_purpose::STANDARD
                    .decode(binary)
                    .map_or(0, |bytes| bytes.len());
            }
        }
    }
    size
}

fn valid_trace(header: &str) -> bool {
    let hex = |v: &str, len| v.len() == len && v.bytes().all(|c| c.is_ascii_hexdigit());
    let mut root = false;
    for part in header.split(';') {
        let Some((key, value)) = part.trim().split_once('=') else { return false };
        match key {
            "Root" => {
                let Some((epoch, id)) = value.strip_prefix("1-").and_then(|v| v.split_once('-')) else { return false };
                if root || !hex(epoch, 8) || !hex(id, 24) { return false; }
                root = true;
            }
            "Parent" if !hex(value, 16) => return false,
            "Sampled" if !matches!(value, "0" | "1" | "?") => return false,
            _ if key.is_empty() || value.is_empty() || part.chars().any(char::is_control) => return false,
            _ => {}
        }
    }
    root
}

struct Message {
    body: String,
    attributes: Value,
    digest: Option<String>,
    delay: i64,
    group: Option<String>,
    dedup: Option<String>,
}

fn message(queue: &Queue, input: &Value) -> Result<Message, Error> {
    let body = required(input, "MessageBody")?;
    if !body
        .chars()
        .all(|c| matches!(c as u32,9|10|13|0x20..=0xd7ff|0xe000..=0xfffd|0x10000..=0x10ffff))
    {
        return Err(Error::new("InvalidMessageContents", "Invalid message body"));
    }
    let attributes = input
        .get("MessageAttributes")
        .cloned()
        .unwrap_or_else(|| json!({}));
    let digest = attribute_digest(&attributes)?;
    if let Some(system) = input.get("MessageSystemAttributes") {
        let invalid = || Error::new("InvalidParameterValue", "Expected a String AWSTraceHeader with an X-Ray trace ID");
        let fields = system.as_object().ok_or_else(invalid)?;
        for (name, attr) in fields {
            if name != "AWSTraceHeader" || attr["DataType"] != "String"
                || !attr["StringValue"].as_str().is_some_and(valid_trace)
                || attr.get("BinaryValue").is_some()
            {
                return Err(invalid());
            }
        }
    }
    if message_size(input) > attr_int(queue, "MaximumMessageSize") as usize {
        return Err(Error::new(
            "InvalidParameterValue",
            "Message exceeds MaximumMessageSize",
        ));
    }
    let mut delay = integer(
        input,
        "DelaySeconds",
        attr_int(queue, "DelaySeconds"),
        0,
        900,
    )?;
    let group = input.get("MessageGroupId").and_then(Value::as_str);
    let mut dedup = input
        .get("MessageDeduplicationId")
        .and_then(Value::as_str)
        .map(str::to_owned);
    if fifo(queue) {
        if group.is_none_or(|g| g.is_empty() || g.len() > 128) {
            return Err(Error::new(
                "MissingParameter",
                "MessageGroupId is required for FIFO queues",
            ));
        }
        if input.get("DelaySeconds").is_some() && delay > 0 {
            return Err(Error::new(
                "InvalidParameterValue",
                "Per-message delay is not supported on FIFO queues",
            ));
        }
        // A zero value is accepted, but FIFO timers remain a queue-level setting.
        delay = attr_int(queue, "DelaySeconds");
        if dedup.is_none()
            && queue
                .attributes
                .get("ContentBasedDeduplication")
                .is_some_and(|v| v == "true")
        {
            dedup = Some(format!("{:x}", Sha256::digest(body.as_bytes())));
        }
        if dedup.as_ref().is_none_or(|v| v.is_empty() || v.len() > 128) {
            return Err(Error::new(
                "InvalidParameterValue",
                "MessageDeduplicationId is required",
            ));
        }
    } else if dedup.is_some() {
        return Err(Error::new(
            "InvalidParameterValue",
            "MessageDeduplicationId requires a FIFO queue",
        ));
    }
    Ok(Message {
        body: body.to_owned(),
        attributes,
        digest,
        delay,
        group: group.map(str::to_owned),
        dedup,
    })
}

fn send(db: &Connection, ctx: &Context, queue: &Queue, input: &Value) -> Result<Value, Error> {
    send_prepared(db, ctx, queue, input, None, crate::request_metadata::trace_header().as_deref())
}

fn send_prepared(
    db: &Connection,
    ctx: &Context,
    queue: &Queue,
    input: &Value,
    prepared: Option<&encryption::PreparedSend>,
    trace: Option<&str>,
) -> Result<Value, Error> {
    let Message {
        body,
        attributes,
        digest,
        delay,
        group,
        dedup,
    } = message(queue, input)?;
    if let Some(prepared) = prepared {
        prepared.validate(queue, &body)?;
    }
    let time = now();
    let mut result = json!({"MD5OfMessageBody":format!("{:x}",Md5::digest(body.as_bytes()))});
    if let Some(digest) = digest {
        result["MD5OfMessageAttributes"] = json!(digest);
    }
    let trace_header = if let Some(value) = input["MessageSystemAttributes"]["AWSTraceHeader"]["StringValue"].as_str() {
        result["MD5OfMessageSystemAttributes"] = json!(attribute_digest(&input["MessageSystemAttributes"])?);
        Some(value)
    } else {
        trace.filter(|v| valid_trace(v))
    };
    let scope = queue
        .attributes
        .get("DeduplicationScope")
        .map(String::as_str)
        .unwrap_or("queue");
    let cache_group = if scope == "messageGroup" {
        group.as_deref().unwrap_or_default()
    } else {
        ""
    };
    db.execute(
        "DELETE FROM deduplication WHERE queue=?1 AND expires<=?2",
        params![queue.id, time],
    )?;
    if let Some(token) = dedup.as_deref() {
        let mut cached = db.query_row(
            "SELECT message,sequence,expires FROM deduplication WHERE queue=?1 AND scope=?2 AND group_id=?3 AND token=?4",
            params![queue.id,scope,cache_group,token],
            |row| Ok((row.get::<_,String>(0)?,row.get::<_,String>(1)?,row.get::<_,i64>(2)?)),
        ).optional()?;
        if cached.is_none() {
            let legacy = if scope == "messageGroup" {
                format!("{cache_group}:{token}")
            } else {
                token.into()
            };
            cached = db.query_row(
                "SELECT message,sequence,expires FROM deduplication WHERE queue=?1 AND scope='legacy' AND token=?2",
                params![queue.id,legacy],
                |row| Ok((row.get::<_,String>(0)?,row.get::<_,String>(1)?,row.get::<_,i64>(2)?)),
            ).optional()?;
            if let Some((id, sequence, expires)) = &cached {
                db.execute("INSERT INTO deduplication(queue,scope,group_id,token,message,sequence,expires) VALUES(?1,?2,?3,?4,?5,?6,?7)",params![queue.id,scope,cache_group,token,id,sequence,expires])?;
                db.execute(
                    "DELETE FROM deduplication WHERE queue=?1 AND scope='legacy' AND token=?2",
                    params![queue.id, legacy],
                )?;
            }
        }
        if let Some((id, sequence, _)) = cached {
            result["MessageId"] = json!(id);
            result["SequenceNumber"] = json!(sequence);
            return Ok(result);
        }
    }
    let id = prepared
        .map(|p| p.id.clone())
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let (stored_body, encryption) = if let Some(prepared) = prepared {
        (
            prepared.ciphertext.clone(),
            Some(prepared.encryption.clone()),
        )
    } else {
        encryption::encrypt(db, ctx, queue, &id, &body)?
    };
    let sender = ctx.identity.as_ref().and_then(|v| v["UserId"].as_str()).unwrap_or(&ctx.account);
    db.execute("INSERT INTO messages(id,queue,body,encryption,attributes,sent,available,expires,group_id,dedup_id,sender,trace_header) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",params![id,queue.id,stored_body,encryption.map(|value|value.to_string()),attributes.to_string(),time,time+delay*1000,time+attr_int(queue,"MessageRetentionPeriod")*1000,group,dedup,sender,trace_header])?;
    let sequence = db.last_insert_rowid().to_string();
    result["MessageId"] = json!(id);
    if fifo(queue) {
        result["SequenceNumber"] = json!(sequence);
        db.execute("INSERT INTO deduplication(queue,scope,group_id,token,message,sequence,expires) VALUES (?1,?2,?3,?4,?5,?6,?7)",params![queue.id,scope,cache_group,dedup,id,sequence,time+300000])?;
    }
    Ok(result)
}

fn delete(db: &Connection, queue: &Queue, input: &Value) -> Result<Value, Error> {
    let receipt = required(input, "ReceiptHandle")?;
    let count = db.execute(
        "DELETE FROM messages WHERE queue=?1 AND receipt=?2",
        params![queue.id, receipt],
    )?;
    if count == 0 {
        return Err(Error::new(
            "ReceiptHandleIsInvalid",
            "The receipt handle is invalid",
        ));
    }
    Ok(json!({}))
}

fn visibility(db: &Connection, queue: &Queue, input: &Value) -> Result<Value, Error> {
    let receipt = required(input, "ReceiptHandle")?;
    let timeout = integer(input, "VisibilityTimeout", 30, 0, 43200)?;
    let time = now();
    let count = db.execute(
        "UPDATE messages SET available=?1,visibility_changed=1 WHERE queue=?2 AND receipt=?3 AND available>?4",
        params![time + timeout * 1000, queue.id, receipt, time],
    )?;
    if count == 0 {
        return Err(Error::new(
            "ReceiptHandleIsInvalid",
            "The receipt handle is invalid or the message is not in flight",
        ));
    }
    // Even a change to the same timeout invalidates this receive attempt. Keep
    // the token until expiry so its next use cannot silently receive a new batch.
    db.execute(
        "UPDATE sqs_receive_attempts SET invalid=1 WHERE queue=?1 AND invalid=0 AND EXISTS(SELECT 1 FROM json_each(messages) WHERE value=?2)",
        params![queue.id, receipt],
    )?;
    Ok(json!({}))
}

fn entries<'a>(queue: &Queue, action: &str, input: &'a Value) -> Result<&'a [Value], Error> {
    let entries = input
        .get("Entries")
        .and_then(Value::as_array)
        .ok_or_else(|| Error::new("MissingParameter", "Entries is required"))?;
    if entries.is_empty() {
        return Err(Error::new("EmptyBatchRequest", "The batch is empty"));
    }
    if entries.len() > 10 {
        return Err(Error::new(
            "TooManyEntriesInBatchRequest",
            "A batch supports at most ten entries",
        ));
    }
    let mut ids = HashSet::new();
    for entry in entries {
        let id = required(entry, "Id")?;
        if id.len() > 80
            || !id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
        {
            return Err(Error::new("InvalidBatchEntryId", "Invalid batch entry Id"));
        }
        if !ids.insert(id) {
            return Err(Error::new(
                "BatchEntryIdsNotDistinct",
                "Batch entry IDs must be unique",
            ));
        }
    }
    if action == "SendMessageBatch" {
        for entry in entries {
            let delay = entry["DelaySeconds"]
                .as_i64()
                .or_else(|| entry["DelaySeconds"].as_str()?.parse().ok());
            if fifo(queue) && delay.is_some_and(|delay| delay > 0) {
                return Err(Error::new(
                    "InvalidParameterValue",
                    "Per-message delay is not supported on FIFO queues",
                ));
            }
            if !fifo(queue) && entry.get("MessageDeduplicationId").is_some() {
                return Err(Error::new(
                    "InvalidParameterValue",
                    "MessageDeduplicationId requires a FIFO queue",
                ));
            }
        }
    }
    if action == "SendMessageBatch" && entries.iter().map(message_size).sum::<usize>() > 1048576 {
        return Err(Error::new(
            "BatchRequestTooLong",
            "Total batch payload exceeds 1048576 bytes",
        ));
    }
    Ok(entries)
}

fn batch(
    db: &Connection,
    ctx: &Context,
    queue: &Queue,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let entries = entries(queue, action, input)?;
    run_batch(db, entries, |entry| match action {
        "SendMessageBatch" => send(db, ctx, queue, entry),
        "DeleteMessageBatch" => delete(db, queue, entry),
        _ => visibility(db, queue, entry),
    })
}

fn run_batch(
    db: &Connection,
    entries: &[Value],
    mut apply: impl FnMut(&Value) -> Result<Value, Error>,
) -> Result<Value, Error> {
    let mut successful = vec![];
    let mut failed = vec![];
    for entry in entries {
        db.execute_batch("SAVEPOINT batch_entry")?;
        let result = apply(entry);
        match result {
            Ok(mut value) => {
                db.execute_batch("RELEASE batch_entry")?;
                value["Id"] = entry["Id"].clone();
                successful.push(value);
            }
            Err(error) => {
                db.execute_batch("ROLLBACK TO batch_entry; RELEASE batch_entry")?;
                failed.push(json!({"Id":entry["Id"],"Code":error.code,"Message":error.message,"SenderFault":error.status.is_client_error()}));
            }
        }
    }
    Ok(json!({"Successful":successful,"Failed":failed}))
}

fn receive(store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
    receive_matching(store, ctx, input, |_| true)
}

// Admit a message before changing its receipt/count, so a full Lambda payload
// does not consume receive attempts for records left in the queue.
struct Selection {
    queue: Queue,
    max: usize,
    visibility: i64,
    time: i64,
    token: Option<String>,
    replay: Option<BTreeMap<i64, String>>,
    rows: Vec<(i64, i64, Option<String>, Option<String>)>,
}

fn selection(db: &Connection, ctx: &Context, input: &Value) -> Result<Selection, Error> {
    let queue = find_queue(db, ctx, required(input, "QueueUrl")?)?;
    let max = integer(input, "MaxNumberOfMessages", 1, 1, 10)? as usize;
    let visibility = integer(
        input,
        "VisibilityTimeout",
        attr_int(&queue, "VisibilityTimeout"),
        0,
        43200,
    )?;
    let time = now();
    let token = input.get("ReceiveRequestAttemptId").map(|value| {
        value.as_str().filter(|token| !token.is_empty() && token.len() <= 128 && token.bytes().all(|b| b.is_ascii_graphic()))
            .ok_or_else(|| Error::new("InvalidParameterValue", "ReceiveRequestAttemptId must contain 1 to 128 ASCII alphanumeric or punctuation characters"))
    }).transpose()?.filter(|_| fifo(&queue)).map(str::to_owned);
    let modified = || {
        Error::new(
            "InvalidParameterValue",
            "ReceiveRequestAttemptId cannot be retried after its messages have been modified",
        )
    };
    // Retain only identifiers, never decrypted message bodies. Retries decrypt
    // and project current message attributes through the ordinary receive path.
    let replay: Option<BTreeMap<i64, String>> = if let Some(token) = token.as_deref() {
        let attempt: Option<(String, bool)> = db.query_row(
            "SELECT messages,invalid FROM sqs_receive_attempts WHERE queue=?1 AND token=?2 AND expires>?3",
            params![queue.id, token, time], |r| Ok((r.get(0)?, r.get(1)?)),
        ).optional()?;
        match attempt {
            Some((_, true)) => return Err(modified()),
            Some((messages, false)) => Some(serde_json::from_str(&messages)?),
            None => None,
        }
    } else {
        None
    };
    // Decide visibility, FIFO blocking and retry membership without loading payloads.
    let mut statement = db.prepare(
        "SELECT sequence,available,group_id,receipt FROM messages WHERE queue=?1 AND expires>?2 ORDER BY sequence",
    )?;
    let rows = statement
        .query_map(params![queue.id, time], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, Option<String>>(2)?,
                r.get::<_, Option<String>>(3)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    drop(statement);
    if let Some(replay) = &replay {
        let unchanged = rows
            .iter()
            .filter(|row| {
                replay
                    .get(&row.0)
                    .is_some_and(|receipt| row.3.as_ref() == Some(receipt))
            })
            .count();
        if unchanged != replay.len() {
            return Err(modified());
        }
    }
    Ok(Selection {
        queue,
        max,
        visibility,
        time,
        token,
        replay,
        rows,
    })
}

fn dead_letter(
    db: &Connection,
    ctx: &Context,
    queue: &Queue,
    receives: i64,
) -> Result<Option<Queue>, Error> {
    let owner = Context { account: queue.account.clone(), ..ctx.clone() };
    let ctx = &owner;
    let Some(policy) = queue
        .attributes
        .get("RedrivePolicy")
        .filter(|v| !v.is_empty())
    else {
        return Ok(None);
    };
    let policy: Value = serde_json::from_str(policy)?;
    let limit = policy["maxReceiveCount"]
        .as_i64()
        .or_else(|| policy["maxReceiveCount"].as_str()?.parse().ok())
        .unwrap_or(0);
    if receives < limit {
        return Ok(None);
    }
    let target = required(&policy, "deadLetterTargetArn")?
        .rsplit(':')
        .next()
        .unwrap_or_default();
    let dlq = match queue_by_name(db, ctx, target) {
        Ok(queue) => queue,
        Err(error) if error.code == "QueueDoesNotExist" => return Ok(None),
        Err(error) => return Err(error),
    };
    Ok(redrive_allowed(&dlq, &queue_arn(ctx, &queue.account, &queue.name))?.then_some(dlq))
}

pub(crate) fn receive_matching(
    store: &Store,
    ctx: &Context,
    input: &Value,
    accept: impl FnMut(&Value) -> bool,
) -> Result<Value, Error> {
    receive_matching_prepared(store, ctx, input, accept, None, None)
}

fn receive_matching_prepared(
    store: &Store,
    ctx: &Context,
    input: &Value,
    accept: impl FnMut(&Value) -> bool,
    prepared: Option<&encryption::Decryption>,
    identity: Option<&str>,
) -> Result<Value, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let (result, _) = receive_in_tx(&tx, ctx, input, accept, prepared, identity)?;
    tx.commit()?;
    Ok(result)
}

fn receive_in_tx(
    tx: &Connection,
    ctx: &Context,
    input: &Value,
    mut accept: impl FnMut(&Value) -> bool,
    prepared: Option<&encryption::Decryption>,
    identity: Option<&str>,
) -> Result<(Value, i64), Error> {
    authorization::check(tx, ctx, "ReceiveMessage", input)?;
    let Selection {
        queue,
        max,
        visibility,
        time,
        token,
        replay,
        rows,
    } = selection(tx, ctx, input)?;
    let wait = integer(input, "WaitTimeSeconds", attr_int(&queue, "ReceiveMessageWaitTimeSeconds"), 0, 20)?;
    lambda::check_identity(&queue, identity)?;
    tx.execute(
        "DELETE FROM messages WHERE queue=?1 AND expires<=?2",
        params![queue.id, time],
    )?;
    let mut messages = vec![];
    let mut delivered = BTreeMap::new();
    let mut blocked = HashSet::new();
    let system_names = array_strings(input, "MessageSystemAttributeNames").and_then(|v| {
        if v.is_empty() {
            array_strings(input, "AttributeNames")
        } else {
            Ok(v)
        }
    })?;
    let message_names = array_strings(input, "MessageAttributeNames")?;
    for (sequence, available, group, _) in rows {
        if let Some(replay) = &replay {
            if !replay.contains_key(&sequence) {
                continue;
            }
        } else {
            if messages.len() == max {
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
        let (id, body, attributes, sent, receives, first_received, dedup, encryption, dead_letter_source, queue_receives, sender, trace_header) = tx.query_row(
            "SELECT id,body,attributes,sent,receives,first_received,dedup_id,encryption,dead_letter_source,queue_receives,sender,trace_header FROM messages WHERE sequence=?1",
            [sequence], |r| Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, i64>(4)?,
                r.get::<_, Option<i64>>(5)?,
                r.get::<_, Option<String>>(6)?,
                r.get::<_, Option<String>>(7)?,
                r.get::<_, Option<String>>(8)?,
                r.get::<_, i64>(9)?,
                r.get::<_, Option<String>>(10)?,
                r.get::<_, Option<String>>(11)?,
            )),
        )?;
        if replay.is_none() {
            if let Some(dlq) = dead_letter(tx, ctx, &queue, queue_receives)? {
                // Standard DLQs retain the original enqueue age; FIFO retention starts
                // at the move. SentTimestamp and delivery history stay with the message.
                let retention = if fifo(&dlq) { time } else { sent };
                tx.execute("DELETE FROM messages WHERE sequence=?1", [sequence])?;
                // Reinsertion gives the arrival a new FIFO ordering position while keeping
                // its message ID and original encrypted payload/key context intact.
                tx.execute("INSERT INTO messages(id,queue,body,encryption,attributes,sent,available,expires,receives,first_received,group_id,dedup_id,dead_letter_source,sender,age_started,trace_header) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?7,?15)",params![id,dlq.id,body,encryption,attributes,sent,time,retention+attr_int(&dlq,"MessageRetentionPeriod")*1000,receives,first_received,group,if fifo(&dlq){Some(&id)}else{dedup.as_ref()},queue_arn(ctx,&queue.account,&queue.name),sender,trace_header])?;
                continue;
            }
        }
        let encryption: Option<Value> = encryption
            .map(|value| serde_json::from_str(&value))
            .transpose()?;
        let body =
            encryption::decrypt_prepared(tx, ctx, &id, &body, encryption.as_ref(), prepared)?;
        let receipt = replay
            .as_ref()
            .and_then(|replay| replay.get(&sequence))
            .cloned()
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());

        let mut message = json!({"MessageId":id,"ReceiptHandle":receipt,"Body":body,"MD5OfBody":format!("{:x}",Md5::digest(body.as_bytes()))});
        let mut system = json!({"SenderId":sender.as_deref().unwrap_or(&queue.account),"SentTimestamp":sent.to_string(),"ApproximateReceiveCount":(receives+i64::from(replay.is_none())).to_string(),"ApproximateFirstReceiveTimestamp":first_received.unwrap_or(time).to_string()});
        system["SqsManagedSseEnabled"] = json!(
            encryption
                .as_ref()
                .is_some_and(|value| value.get("SqsKeyId").is_some())
                .to_string()
        );
        if let Some(header) = trace_header {
            system["AWSTraceHeader"] = json!(header);
        }
        if let Some(source) = dead_letter_source {
            system["DeadLetterQueueSourceArn"] = json!(source);
        }
        if let Some(group) = group {
            system["MessageGroupId"] = json!(group);
        }
        if let Some(dedup) = dedup {
            system["MessageDeduplicationId"] = json!(dedup);
        }
        if fifo(&queue) {
            system["SequenceNumber"] = json!(sequence.to_string());
        }
        let system: Map<String, Value> = system
            .as_object()
            .expect("object")
            .iter()
            .filter(|(k, _)| system_names.iter().any(|n| n == "All" || n == *k))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        if !system.is_empty() {
            message["Attributes"] = Value::Object(system);
        }
        let attributes: Value = serde_json::from_str(&attributes)?;
        let selected: Map<String, Value> = attributes
            .as_object()
            .ok_or_else(|| Error::internal("Invalid stored message attributes"))?
            .iter()
            .filter(|(k, _)| {
                message_names.iter().any(|n| {
                    n == "All"
                        || n == ".*"
                        || n == *k
                        || n.strip_suffix('*')
                            .is_some_and(|prefix| k.starts_with(prefix))
                })
            })
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        if !selected.is_empty() {
            let selected = Value::Object(selected);
            message["MD5OfMessageAttributes"] = json!(attribute_digest(&selected)?);
            message["MessageAttributes"] = selected;
        }
        if !accept(&message) {
            break;
        }
        if replay.is_some() {
            tx.execute(
                "UPDATE messages SET available=?1,visibility_changed=0 WHERE sequence=?2",
                params![time + visibility * 1000, sequence],
            )?;
        } else {
            tx.execute("UPDATE messages SET available=?1,visibility_changed=0,receipt=?2,receives=receives+1,queue_receives=queue_receives+1,first_received=COALESCE(first_received,?3) WHERE sequence=?4",params![time+visibility*1000,receipt,time,sequence])?;
        }
        if token.is_some() && replay.is_none() {
            delivered.insert(sequence, receipt);
        }
        messages.push(message);
    }
    if let Some(token) = token.filter(|_| replay.is_none() && !delivered.is_empty()) {
        tx.execute("INSERT INTO sqs_receive_attempts(queue,token,messages,expires) VALUES(?1,?2,?3,?4) ON CONFLICT(queue,token) DO UPDATE SET messages=excluded.messages,expires=excluded.expires,invalid=0", params![queue.id,token,serde_json::to_string(&delivered)?,time+300000])?;
    }
    encryption::cleanup(tx)?;
    if messages.is_empty() {
        Ok((json!({}), wait))
    } else {
        Ok((json!({"Messages":messages}), 0))
    }
}

/// Deliver within the caller's transaction so acknowledgement and queue insertion are atomic.
#[cfg(any(
    feature = "autoscaling",
    feature = "sns",
    feature = "lambda",
    feature = "eventbridge",
    feature = "s3"
))]
pub(crate) fn send_to_arn(db: &Connection, arn: &str, input: &Value) -> Result<Value, Error> {
    let (ctx, queue) = queue_from_arn(db, arn)?;
    send(db, &ctx, &queue, input)
}

fn queue_from_arn(db: &Connection, arn: &str) -> Result<(Context, Queue), Error> {
    let fields: Vec<_> = arn.split(':').collect();
    if fields.len() != 6 || fields[0] != "arn" || fields[2] != "sqs" || fields[4].len() != 12 {
        return Err(Error::new("InvalidParameterValue", "Invalid SQS queue ARN"));
    }
    let ctx = Context {
        account: fields[4].into(),
        region: fields[3].into(),
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    if ctx.partition() != fields[1] {
        return Err(Error::new("InvalidParameterValue", "Invalid SQS partition"));
    }
    let queue = queue_by_name(db, &ctx, fields[5])?;
    Ok((ctx, queue))
}

fn live_lambda_receipts_prepared(
    db: &Connection,
    ctx: &Context,
    arn: &str,
    messages: &[Value],
    prepared: Option<&encryption::Decryption>,
) -> Result<Vec<Value>, Error> {
    let (_, queue) = queue_from_arn(db, arn)?;
    let mut statement=db.prepare("SELECT body,encryption FROM messages WHERE queue=?1 AND id=?2 AND receipt=?3 AND available>?4 AND expires>?4")?;
    let time = now();
    let mut live = Vec::new();
    for message in messages {
        let id = required(message, "MessageId")?;
        let stored: Option<(String, Option<String>)> = statement
            .query_row(
                params![queue.id, id, required(message, "ReceiptHandle")?, time],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        if let Some((body, encryption)) = stored {
            let encryption: Option<Value> = encryption
                .map(|value| serde_json::from_str(&value))
                .transpose()?;
            let body =
                encryption::decrypt_prepared(db, ctx, id, &body, encryption.as_ref(), prepared)?;
            let mut message = message.clone();
            message["Body"] = json!(body);
            live.push(message);
        }
    }
    Ok(live)
}

/// Delete successes and release/extend retained receipts in the caller's transaction.
pub(crate) fn settle_lambda_batch(
    db: &Connection,
    arn: &str,
    messages: &[Value],
    retained: &HashSet<String>,
    visibility_seconds: Option<i64>,
) -> Result<i64, Error> {
    let (_, queue) = queue_from_arn(db, arn)?;
    let mut deleted = 0;
    for message in messages {
        let receipt = required(message, "ReceiptHandle")?;
        let result = if retained.contains(required(message, "MessageId")?) {
            // A handler owns the deadline after ChangeMessageVisibility. Neither
            // heartbeats nor failure/release processing may take that ownership back.
            let unchanged: bool = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM messages WHERE queue=?1 AND receipt=?2 AND visibility_changed=0)",
                params![queue.id, receipt],
                |row| row.get(0),
            )?;
            if !unchanged {
                continue;
            }
            let result = visibility(
                db,
                &queue,
                &json!({"ReceiptHandle":receipt,"VisibilityTimeout":visibility_seconds.unwrap_or_else(||attr_int(&queue,"VisibilityTimeout"))}),
            );
            if result.is_ok() {
                // This update belongs to the poller, in the same transaction as
                // the ownership check; later heartbeats can still renew the lease.
                db.execute(
                    "UPDATE messages SET visibility_changed=0 WHERE queue=?1 AND receipt=?2",
                    params![queue.id, receipt],
                )?;
            }
            result
        } else {
            delete(db, &queue, &json!({"ReceiptHandle":receipt})).inspect(|_| deleted += 1)
        };
        match result {
            Ok(_) => {}
            Err(error) if error.code == "ReceiptHandleIsInvalid" => {}
            Err(error) => return Err(error),
        }
    }
    Ok(deleted)
}

#[cfg(feature = "stepfunctions")]
pub(crate) fn workflow_receive(db: &Connection, ctx: &Context, input: &Value) -> Result<(Value, i64), Error> {
    receive_in_tx(db, ctx, input, |_| true, None, None)
}
