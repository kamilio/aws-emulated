use super::*;
#[cfg(any(feature = "sqs", feature = "discovery"))]
use crate::sqs_event::record;
use std::collections::HashSet;
#[cfg(any(feature = "sqs", feature = "discovery"))]
use std::time::Duration;
use std::{
    collections::BTreeMap,
    time::{SystemTime, UNIX_EPOCH},
};
mod filters;
mod kafka;
mod queue;
#[cfg(any(feature = "sqs", feature = "discovery"))]
pub use queue::deliver_settlements;

pub(super) struct Observation {
    pub document: Value,
    pub revision: Option<i64>,
}
mod stream_destinations;
mod stream_sources;
mod streams;

fn now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_secs_f64()
}

fn handle_bound(
    db: &mut Connection,
    ctx: &Context,
    method: &Method,
    id: Option<&str>,
    query: &BTreeMap<String, String>,
    input: &Value,
    observed: Option<&Observation>,
    discovery: bool,
) -> Result<Response, Error> {
    let tx = db.transaction()?;
    if let Some(observed) = observed {
        if let Some(id) = id {
            let revision: Option<i64> = tx
                .query_row(
                    "SELECT revision FROM lambda_mappings WHERE id=?1 AND account=?2 AND region=?3",
                    params![id, ctx.account, ctx.region],
                    |r| r.get(0),
                )
                .optional()?;
            if revision.is_none() || revision != observed.revision {
                return Err(conflict(
                    "Event source mapping changed during source lookup",
                ));
            }
        }
    }
    let response = match (method.as_str(), id) {
        ("POST", None) => {
            let id = uuid::Uuid::new_v4().to_string();
            let (document, name, version) =
                configuration(&tx, ctx, &id, input, None, observed, discovery)?;
            let tags = input.get("Tags").cloned().unwrap_or(json!({}));
            validate_tags(&tags)?;
            duplicate(&tx, ctx, &id, &document, &name, &version)?;
            tx.execute("INSERT INTO lambda_mappings(id,account,region,source,name,version,document,tags) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",params![id,ctx.account,ctx.region,document["EventSourceArn"].as_str(),name,version,document.to_string(),tags.to_string()])?;
            if document["EventSourceArn"]
                .as_str()
                .is_some_and(|v| v.contains(":kafka:"))
            {
                kafka::configure(&tx, &id, input, &document, None, observed.map(|v| &v.document), discovery)?;
            }
            if document["EventSourceArn"]
                .as_str()
                .is_some_and(|v| v.contains(":sqs:"))
            {
                tx.execute(
                    "INSERT INTO lambda_sqs_sources(mapping,remote) VALUES(?1,?2)",
                    params![id, observed.is_some_and(|v| v.document["Remote"] == true)],
                )?;
            }
            if document["EventSourceArn"]
                .as_str()
                .is_some_and(|v| v.contains(":kinesis:") || v.contains(":dynamodb:"))
            {
                streams::initialize(&tx, ctx, &id, &document, observed.map(|v| &v.document))?;
            }
            (StatusCode::ACCEPTED, axum::Json(document)).into_response()
        }
        ("GET", None) => {
            let target = query
                .get("FunctionName")
                .map(|name| resolve(ctx, name, None))
                .transpose()?;
            let qualified = query.get("FunctionName").is_some_and(|name| {
                name.rsplit(":function:")
                    .next()
                    .unwrap_or(name)
                    .contains(':')
            });
            let mut statement=tx.prepare("SELECT document,name,version FROM lambda_mappings WHERE account=?1 AND region=?2 ORDER BY id")?;
            let mut values = Vec::new();
            for row in statement.query_map(params![ctx.account, ctx.region], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            })? {
                let (document, name, version) = row?;
                let document: Value = serde_json::from_str(&document)?;
                if query
                    .get("EventSourceArn")
                    .is_some_and(|arn| document["EventSourceArn"] != *arn)
                    || target
                        .as_ref()
                        .is_some_and(|(n, v)| name != *n || (qualified && version != *v))
                {
                    continue;
                }
                values.push(document);
            }
            axum::Json(page(values, "EventSourceMappings", query)?).into_response()
        }
        ("GET", Some(id)) => axum::Json(get(&tx, ctx, id)?).into_response(),
        ("PUT", Some(id)) => {
            let previous = get(&tx, ctx, id)?;
            let (document, name, version) =
                configuration(&tx, ctx, id, input, Some(&previous), observed, discovery)?;
            duplicate(&tx, ctx, id, &document, &name, &version)?;
            release_pending(&tx, id, &previous)?;
            tx.execute("UPDATE lambda_mappings SET name=?1,version=?2,document=?3,pending='[]',window_started=NULL,next_poll=0,revision=revision+1 WHERE id=?4",params![name,version,document.to_string(),id])?;
            if document["EventSourceArn"]
                .as_str()
                .is_some_and(|v| v.contains(":kafka:"))
            {
                kafka::configure(
                    &tx,
                    id,
                    input,
                    &document,
                    Some(&previous),
                    observed.map(|v| &v.document),
                    discovery,
                )?;
            }
            if document["EventSourceArn"]
                .as_str()
                .is_some_and(|v| v.contains(":kinesis:") || v.contains(":dynamodb:"))
            {
                stream_destinations::bind(&tx, id, input, observed.map(|v| &v.document))?;
            }
            (StatusCode::ACCEPTED, axum::Json(document)).into_response()
        }
        ("DELETE", Some(id)) => {
            let mut document = get(&tx, ctx, id)?;
            release_pending(&tx, id, &document)?;
            tx.execute("DELETE FROM lambda_mappings WHERE id=?1", [id])?;
            document["State"] = json!("Deleting");
            (StatusCode::ACCEPTED, axum::Json(document)).into_response()
        }
        _ => return Err(Error::unsupported("Lambda event-source mapping operation")),
    };
    tx.commit()?;
    Ok(response)
}

pub(super) async fn handle(
    store: &Store,
    ctx: &Context,
    method: &Method,
    id: Option<&str>,
    query: &BTreeMap<String, String>,
    input: &Value,
    runtimes: &Runtimes,
) -> Result<Response, Error> {
    let function = if matches!(method.as_str(), "POST" | "PUT") {
        let db = store.lock()?;
        let previous = id.map(|id| get(&db, ctx, id)).transpose()?;
        let source = previous.as_ref().unwrap_or(input)["EventSourceArn"]
            .as_str()
            .unwrap_or_default();
        if source.contains(":dynamodb:") || source.contains(":sqs:") {
            let target = input["FunctionName"]
                .as_str()
                .or_else(|| previous.as_ref().and_then(|v| v["FunctionArn"].as_str()))
                .ok_or_else(|| invalid("FunctionName is required"))?;
            let (name, version) = resolve(ctx, target, None)?;
            Some((load(&db, ctx, &name, &version, false)?.0, if source.contains(":sqs:") {"sqs"} else {"dynamodb"}))
        } else {
            None
        }
    } else {
        None
    };
    let result = async {
        let access = if let Some((function, service)) = &function {
            Some(runtimes.poller_access(ctx, function, service).await?)
        } else {
            None
        };
        let ctx = access.as_ref().map_or(ctx, |access| &access.ctx);
        #[cfg(feature = "discovery")]
        let services = runtimes.services.as_ref();
        #[cfg(feature = "discovery")]
        let observed = {
            let observed =
                kafka::discovered::observation(store, ctx, method, id, input, services).await?;
            let observed = match observed {
                Some(value) => Some(value),
                None => {
                    queue::delivery::observation(store, ctx, method, id, input, services).await?
                }
            };
            match observed {
                Some(value) => Some(value),
                None => {
                    stream_sources::discovered::observation(
                        store,
                        ctx,
                        method,
                        id,
                        input,
                        services,
                        access.as_ref().map(|v| &v.headers),
                    )
                    .await?
                }
            }
        };
        #[cfg(not(feature = "discovery"))]
        let observed = None;
        let mut db = store.lock()?;
        if let Some((function, _)) = &function {
            runtime::credentials::current(&db, ctx, function)?;
            // The target can be an alias, which may have moved during credential lookup.
            let previous = id.map(|id| get(&db, ctx, id)).transpose()?;
            let target = input["FunctionName"]
                .as_str()
                .or_else(|| previous.as_ref().and_then(|v| v["FunctionArn"].as_str()))
                .ok_or_else(|| invalid("FunctionName is required"))?;
            let (name, version) = resolve(ctx, target, None)?;
            let current = load(&db, ctx, &name, &version, false)?.0;
            if current["RevisionId"] != function["RevisionId"] {
                return Err(conflict("Function changed during source lookup"));
            }
        }
        handle_bound(&mut db, ctx, method, id, query, input, observed.as_ref(), {
            #[cfg(feature = "discovery")]
            {
                services.is_some()
            }
            #[cfg(not(feature = "discovery"))]
            {
                false
            }
        })
    }
    .await;
    result.map_err(|error| {
        if function.is_some()
            && matches!(
                error.code.as_str(),
                "AccessDenied" | "AccessDeniedException" | "InvalidClientTokenId" | "ExpiredToken"
            )
        {
            invalid(&format!(
                "Cannot access event source using the function execution role: {}",
                error.message
            ))
        } else {
            error
        }
    })
}

fn get(db: &Connection, ctx: &Context, id: &str) -> Result<Value, Error> {
    let document: Option<String> = db
        .query_row(
            "SELECT document FROM lambda_mappings WHERE id=?1 AND account=?2 AND region=?3",
            params![id, ctx.account, ctx.region],
            |r| r.get(0),
        )
        .optional()?;
    Ok(serde_json::from_str(&document.ok_or_else(|| {
        not_found("Event source mapping not found")
    })?)?)
}
fn duplicate(
    db: &Connection,
    ctx: &Context,
    id: &str,
    document: &Value,
    name: &str,
    version: &str,
) -> Result<(), Error> {
    let source = required(document, "EventSourceArn")?;
    let topic = document["Topics"][0].as_str();
    let exists:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM lambda_mappings WHERE account=?1 AND region=?2 AND source=?3 AND name=?4 AND version=?5 AND id<>?6 AND (?7 IS NULL OR json_extract(document,'$.Topics[0]')=?7))",params![ctx.account,ctx.region,source,name,version,id,topic],|r|r.get(0))?;
    if exists {
        return Err(conflict(
            "An event source mapping already exists for this source and function",
        ));
    }
    Ok(())
}
fn configuration(
    db: &Connection,
    ctx: &Context,
    id: &str,
    input: &Value,
    previous: Option<&Value>,
    observed: Option<&Observation>,
    discovery: bool,
) -> Result<(Value, String, String), Error> {
    if previous.is_some() && input.get("EventSourceArn").is_some() {
        return Err(invalid(
            "EventSourceArn cannot be changed on an existing mapping",
        ));
    }
    let source = input
        .get("EventSourceArn")
        .or_else(|| previous.and_then(|v| v.get("EventSourceArn")))
        .and_then(Value::as_str)
        .unwrap_or_default();
    if source.contains(":kafka:") {
        return kafka::configuration(
            db,
            ctx,
            id,
            input,
            previous,
            observed.map(|v| &v.document),
            discovery,
        );
    }
    if let Some(config) = input.get("MetricsConfig") {
        let metrics = config["Metrics"].as_array()
            .ok_or_else(|| invalid("MetricsConfig.Metrics must be an array"))?;
        if metrics.len() > 1 || metrics.iter().any(|m| m != "EventCount") {
            return Err(invalid("SQS and stream mappings support only EventCount metrics"));
        }
    }
    if source.contains(":kinesis:") || source.contains(":dynamodb:") {
        return streams::configuration(db, ctx, id, input, previous, observed.map(|v| &v.document));
    }
    queue_configuration(db, ctx, id, input, previous, observed.map(|v| &v.document))
}

fn event_counts(document: &Value) -> bool {
    metric_enabled(document, "EventCount")
}

fn metric_enabled(document: &Value, group: &str) -> bool {
    document["MetricsConfig"]["Metrics"].as_array().is_some_and(|v| v.iter().any(|m| m == group))
}

fn metric(db: &Connection, ctx: &Context, id: &str, name: &str, count: usize) -> Result<(), Error> {
    crate::service_metrics::enqueue(db, ctx, &json!({
        "Namespace":"AWS/Lambda",
        "MetricData":[{"MetricName":name,"Timestamp":now(),"Value":count,"Unit":"Count",
            "Dimensions":[{"Name":"EventSourceMappingUUID","Value":id}]}]
    }))
}

fn queue_configuration(
    db: &Connection,
    ctx: &Context,
    id: &str,
    input: &Value,
    previous: Option<&Value>,
    observed: Option<&Value>,
) -> Result<(Value, String, String), Error> {
    for field in [
        "StartingPosition",
        "StartingPositionTimestamp",
        "ParallelizationFactor",
        "DestinationConfig",
        "MaximumRecordAgeInSeconds",
        "BisectBatchOnFunctionError",
        "MaximumRetryAttempts",
        "TumblingWindowInSeconds",
        "Topics",
        "Queues",
        "SelfManagedEventSource",
        "AmazonManagedKafkaEventSourceConfig",
        "SelfManagedKafkaEventSourceConfig",
        "DocumentDBEventSourceConfig",
        "ProvisionedPollerConfig",
        "LoggingConfig",
    ] {
        if input.get(field).is_some() {
            return Err(Error::unsupported(&format!(
                "SQS event-source mapping {field}"
            )));
        }
    }
    if input.get("SourceAccessConfigurations")
        .is_some_and(|v| v.as_array().is_none_or(|a| !a.is_empty()))
    {
        return Err(Error::unsupported("SQS event-source mapping SourceAccessConfigurations"));
    }
    if input.get("KMSKeyArn").is_some_and(|v| v != "") {
        return Err(Error::unsupported("Event-source filter encryption"));
    }
    if input
        .get("ScalingConfig")
        .is_some_and(|v| v.as_object().is_none_or(|v| !v.is_empty()))
    {
        return Err(Error::unsupported("Event-source concurrency scaling"));
    }
    let mut document=previous.cloned().unwrap_or_else(||json!({"UUID":id,"EventSourceMappingArn":format!("arn:{}:lambda:{}:{}:event-source-mapping:{id}",ctx.partition(),ctx.region,ctx.account),"BatchSize":10,"MaximumBatchingWindowInSeconds":0,"State":"Enabled","StateTransitionReason":"USER_INITIATED","LastProcessingResult":"OK","FunctionResponseTypes":[]}));
    filters::configure(input, &mut document)?;
    for field in [
        "EventSourceArn",
        "BatchSize",
        "MaximumBatchingWindowInSeconds",
        "MetricsConfig",
        "FunctionResponseTypes",
    ] {
        if let Some(value) = input.get(field) {
            document[field] = value.clone();
        }
    }
    if let Some(enabled) = input.get("Enabled") {
        document["State"] = json!(if enabled
            .as_bool()
            .ok_or_else(|| invalid("Enabled must be a boolean"))?
        {
            "Enabled"
        } else {
            "Disabled"
        });
    }
    let target = input
        .get("FunctionName")
        .and_then(Value::as_str)
        .or_else(|| previous.and_then(|p| p["FunctionArn"].as_str()))
        .ok_or_else(|| invalid("FunctionName is required"))?;
    let (name, version) = resolve(ctx, target, None)?;
    let (function, _, _) = load(db, ctx, &name, &version, false)?;
    let arn = required(&document, "EventSourceArn")?;
    let queue = arn.rsplit(':').next().ok_or_else(|| invalid("Invalid queue ARN"))?;
    let attributes = queue::attributes(db, ctx, arn, observed)?;
    let visibility = attributes["VisibilityTimeout"]
        .as_str()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(30);
    if visibility < aliases::timeout(db, ctx, &name, &version)? as u64 {
        return Err(invalid(
            "Queue visibility timeout must be at least the function timeout",
        ));
    }
    let fifo = queue.ends_with(".fifo");
    let batch = document["BatchSize"]
        .as_u64()
        .filter(|v| *v >= 1 && *v <= if fifo { 10 } else { 10000 })
        .ok_or_else(|| invalid("Invalid SQS batch size"))?;
    let window = document["MaximumBatchingWindowInSeconds"]
        .as_u64()
        .filter(|v| *v <= 300)
        .ok_or_else(|| invalid("Batching window must be between zero and 300 seconds"))?;
    if (fifo && window != 0) || (batch > 10 && window == 0) {
        return Err(invalid(
            "FIFO queues cannot use batching windows; standard batches above ten require a window of at least one second",
        ));
    }
    if document["FunctionResponseTypes"]
        .as_array()
        .is_none_or(|types| types.len() > 1 || types.iter().any(|v| v != "ReportBatchItemFailures"))
    {
        return Err(invalid("Invalid FunctionResponseTypes"));
    }
    document["FunctionArn"] = function["FunctionArn"].clone();
    document["LastModified"] = json!(now());
    document["StateTransitionReason"] = json!("USER_INITIATED");
    Ok((document, name, version))
}

pub(super) fn tags(
    db: &Connection,
    ctx: &Context,
    arn: &str,
    method: &Method,
    uri: &Uri,
    input: &Value,
) -> Result<Response, Error> {
    let id = arn
        .strip_prefix(&format!(
            "arn:{}:lambda:{}:{}:event-source-mapping:",
            ctx.partition(),
            ctx.region,
            ctx.account
        ))
        .ok_or_else(|| not_found("Event source mapping not found"))?;
    get(db, ctx, id)?;
    let stored: String =
        db.query_row("SELECT tags FROM lambda_mappings WHERE id=?1", [id], |r| {
            r.get(0)
        })?;
    let mut tags: Value = serde_json::from_str(&stored)?;
    match *method {
        Method::GET => return Ok(axum::Json(json!({"Tags":tags})).into_response()),
        Method::POST => {
            validate_tags(&input["Tags"])?;
            tags.as_object_mut()
                .expect("tags")
                .extend(input["Tags"].as_object().expect("tags").clone());
            validate_tags(&tags)?;
        }
        Method::DELETE => {
            for (_, key) in url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
                .filter(|(key, _)| key == "tagKeys")
            {
                tags.as_object_mut().expect("tags").remove(key.as_ref());
            }
        }
        _ => return Err(Error::unsupported("Mapping tags method")),
    }
    db.execute(
        "UPDATE lambda_mappings SET tags=?1 WHERE id=?2",
        params![tags.to_string(), id],
    )?;
    Ok(StatusCode::NO_CONTENT.into_response())
}

fn ids(messages: &[Value]) -> HashSet<String> {
    messages
        .iter()
        .filter_map(|m| m["MessageId"].as_str().map(str::to_owned))
        .collect()
}
fn release_pending(_db: &Connection, _id: &str, document: &Value) -> Result<(), Error> {
    #[cfg(feature = "kinesis")]
    _db.execute(
        "DELETE FROM kinesis_subscriptions WHERE token=?1",
        [format!("lambda:{_id}")],
    )?;
    if document["EventSourceArn"].as_str().is_some_and(|v| {
        v.contains(":kinesis:") || v.contains(":dynamodb:") || v.contains(":kafka:")
    }) {
        return Ok(());
    }
    queue::release(_db, _id, document)
}

pub fn recover_mappings(store: &Store) -> Result<(), Error> {
    store
        .lock()?
        .execute("UPDATE lambda_mappings SET claimed=0", [])?;
    Ok(())
}

pub struct Mapping {
    ctx: Context,
    id: String,
    name: String,
    version: String,
    document: Value,
    pending: Vec<Value>,
    #[cfg(any(feature = "sqs", feature = "discovery"))]
    window_started: Option<f64>,
    revision: i64,
    queue_remote: bool,
    stream_destination_remote: bool,
}

pub fn claim_mapping(store: &Store, endpoint: &str) -> Result<Option<Mapping>, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let row=tx.query_row("SELECT id,account,region,name,version,document,pending,window_started,revision FROM lambda_mappings WHERE claimed=0 AND next_poll<=?1 AND json_extract(document,'$.State')='Enabled' AND NOT EXISTS(SELECT 1 FROM lambda_sqs_settlements a WHERE a.mapping=lambda_mappings.id) AND (((?2 OR EXISTS(SELECT 1 FROM lambda_sqs_sources q WHERE q.mapping=lambda_mappings.id AND q.remote=1)) AND source LIKE 'arn:%:sqs:%') OR ((?3 OR EXISTS(SELECT 1 FROM lambda_stream_sources s WHERE s.mapping=lambda_mappings.id AND s.remote_source IS NOT NULL)) AND source LIKE 'arn:%:kinesis:%') OR ((?4 OR EXISTS(SELECT 1 FROM lambda_stream_sources s WHERE s.mapping=lambda_mappings.id AND s.remote_source IS NOT NULL)) AND source LIKE 'arn:%:dynamodb:%') OR source LIKE 'arn:%:kafka:%') ORDER BY next_poll,id LIMIT 1",params![now(),cfg!(feature="sqs"),cfg!(feature="kinesis"),cfg!(feature="dynamodb")],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,String>(3)?,r.get::<_,String>(4)?,r.get::<_,String>(5)?,r.get::<_,String>(6)?,r.get::<_,Option<f64>>(7)?,r.get::<_,i64>(8)?))).optional()?;
    let Some((id, account, region, name, version, document, _pending, _window_started, revision)) =
        row
    else {
        return Ok(None);
    };
    let queue_remote = queue::remote(&tx, &id)?;
    let stream_destination_remote=tx.query_row("SELECT COALESCE((SELECT remote_destination FROM lambda_stream_sources WHERE mapping=?1),(SELECT remote_destination FROM lambda_kafka_sources WHERE mapping=?1),0)",[&id],|r|r.get(0))?;
    let job = Mapping {
        queue_remote,
        stream_destination_remote,
        ctx: Context {
            account,
            region,
            endpoint: endpoint.into(),
            identity: tx.query_row("SELECT principal FROM lambda_sqs_sources WHERE mapping=?1", [&id], |r| r.get::<_,Option<String>>(0)).optional()?.flatten().map(|v| serde_json::from_str(&v)).transpose()?,
            access_key: String::new(),
        },
        id,
        name,
        version,
        document: serde_json::from_str(&document)?,
        pending: serde_json::from_str(&_pending)?,
        #[cfg(any(feature = "sqs", feature = "discovery"))]
        window_started: _window_started,
        revision,
    };
    tx.execute(
        "UPDATE lambda_mappings SET claimed=1 WHERE id=?1",
        [&job.id],
    )?;
    if job.document["ProvisionedPollerConfig"]["PollerGroupName"].is_string() {
        tx.execute("UPDATE lambda_kafka_groups SET busy=0 WHERE mapping=?1", [&job.id])?;
    }
    tx.commit()?;
    Ok(Some(job))
}

impl Mapping {
    pub async fn deliver(mut self, store: &Store, runtimes: &Runtimes) -> Result<(), Error> {
        let result = self.run(store, runtimes).await;
        if let Err(error) = &result {
            if self.document["EventSourceArn"].as_str().is_some_and(|v| v.contains(":sqs:")) {
                queue::retry(store, &self, error)?;
                return result;
            }
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            tx.execute("UPDATE lambda_mappings SET claimed=0,pending='[]',window_started=NULL,next_poll=?1,document=json_set(document,'$.LastProcessingResult',?2) WHERE id=?3",params![now()+1.0,format!("PROBLEM: {}",error.message),self.id])?;
            tx.commit()?;
        }
        result
    }
    async fn run(&mut self, store: &Store, runtimes: &Runtimes) -> Result<(), Error> {
        if self.document["EventSourceArn"]
            .as_str()
            .is_some_and(|v| v.contains(":kafka:"))
        {
            return kafka::run(self, store, runtimes).await;
        }
        if self.document["EventSourceArn"]
            .as_str()
            .is_some_and(|v| v.contains(":kinesis:") || v.contains(":dynamodb:"))
        {
            return streams::run(self, store, runtimes).await;
        }
        #[cfg(any(feature = "sqs", feature = "discovery"))]
        return queue::delivery::run(self, store, runtimes).await;
        #[cfg(not(any(feature = "sqs", feature = "discovery")))]
        Err(Error::unsupported("Source service is disabled"))
    }
}

#[cfg(any(feature = "sqs", feature = "discovery"))]
fn partial_failures(messages: &[Value], body: &[u8]) -> HashSet<String> {
    let all = ids(messages);
    if body.is_empty() {
        return HashSet::new();
    }
    let Ok(value) = serde_json::from_slice::<Value>(body) else {
        return all;
    };
    let Some(failures) = value.get("batchItemFailures").filter(|v| !v.is_null()) else {
        return HashSet::new();
    };
    let Some(failures) = failures.as_array() else {
        return all;
    };
    let mut failed = HashSet::new();
    for item in failures {
        let Some(id) = item["itemIdentifier"]
            .as_str()
            .filter(|id| !id.is_empty() && all.contains(*id))
        else {
            return all;
        };
        failed.insert(id.to_owned());
    }
    failed
}
