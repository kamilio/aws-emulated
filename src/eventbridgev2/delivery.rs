use super::*;
use futures_util::{StreamExt, stream};
use std::{sync::Arc, time::Duration};

fn now() -> f64 {
    chrono::Utc::now().timestamp_millis() as f64 / 1000.0
}
fn body(subscriber: &Value, event: &Value) -> Value {
    if subscriber["Transformer"]["Type"] == "WITH_METADATA" {
        event.clone()
    } else {
        event["Data"].clone()
    }
}
fn parameter(params: &Value, key: &str, event: &Value) -> Result<Option<String>, Error> {
    text(params, key)?
        .map(|v| filters::resolve(v, event))
        .transpose()
}
fn queue_input(subscriber: &Value, event: &Value, raw: Option<&str>) -> Result<Value, Error> {
    let value = body(subscriber, event);
    let raw = raw.filter(|_| subscriber["Transformer"]["Type"] != "WITH_METADATA");
    let mut input = json!({"MessageBody":raw.map(str::to_owned).unwrap_or_else(||value.as_str().map(str::to_owned).unwrap_or_else(||value.to_string()))});
    let params = &subscriber["InvokeConfiguration"]["SqsParameters"];
    for key in ["MessageGroupId", "MessageDeduplicationId"] {
        if let Some(v) = parameter(params, key, event)? {
            input[key] = json!(v);
        }
    }
    if let Some(v) = parameter(params, "DelaySeconds", event)? {
        input["DelaySeconds"] = json!(
            v.parse::<i64>()
                .map_err(|_| invalid("DelaySeconds expression must produce an integer"))?
        );
    }
    if let Some(attributes) = params["MessageAttributes"].as_object() {
        let mut resolved = Map::new();
        for (key, value) in attributes {
            let mut attribute = json!({"DataType":value["DataType"].as_str().unwrap_or("String")});
            if let Some(binary) = value.get("BinaryValue").filter(|v| !v.is_null()) {
                attribute["BinaryValue"] = binary.clone();
            } else {
                attribute["StringValue"] = json!(filters::resolve(
                    value["StringValue"].as_str().unwrap_or(""),
                    event
                )?);
            }
            resolved.insert(filters::resolve(key, event)?, attribute);
        }
        input["MessageAttributes"] = Value::Object(resolved);
    }
    Ok(input)
}
fn enqueue(
    db: &Connection,
    ctx: &Context,
    request: &str,
    subscriber: &Value,
    owner: &str,
    kind: &str,
    mut input: Value,
) -> Result<(), Error> {
    if kind == "lambda" {
        // Persist invocation bytes without reparsing arbitrary user JSON as our
        // internal document (notably serde_json's private number marker).
        input["Payload"] = Value::String(input["Payload"].to_string());
    }
    let document = json!({"subscriber":subscriber,"owner":owner,"input":input});
    db.execute("INSERT INTO eventbridgev2_deliveries(account,region,bus,subscriber,kind,publish,document) VALUES(?1,?2,?3,?4,?5,?6,?7)",params![ctx.account,ctx.region,subscriber["EventBusArn"].as_str(),subscriber["SubscriberArn"].as_str(),kind,request,document.to_string()])?;
    Ok(())
}
fn accept(
    store: &Store,
    ctx: &Context,
    input: &Value,
) -> Result<(Value, String, Vec<String>, i64), Error> {
    let bus = required(input, "EventBusArn")?;
    let entries = input["Entries"]
        .as_array()
        .filter(|v| !v.is_empty() && v.len() <= 100)
        .ok_or_else(|| invalid("Entries must hold 1 to 100 entries."))?;
    let mut times = Vec::new();
    for entry in entries {
        required(entry, "Source")?;
        required(entry, "DetailType")?;
        times.push(
            entry
                .get("Time")
                .filter(|v| !v.is_null())
                .map(filters::timestamp)
                .transpose()?,
        );
    }
    let request = uuid::Uuid::new_v4().to_string();
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    super::read(&tx, ctx, bus)?;
    let mut sequence: i64 = tx
        .query_row(
            "SELECT sequence FROM eventbridgev2_sequences WHERE bus=?1",
            [bus],
            |r| r.get(0),
        )
        .optional()?
        .unwrap_or(0);
    let mut output = json!({"Entries":[],"FailedEntryCount":0});
    let mut events = Vec::new();
    for (entry, time) in entries.iter().zip(times) {
        let detail = match entry.get("Detail").filter(|v| !v.is_null()) {
            None => Some(json!({})),
            Some(v) => v
                .as_str()
                .and_then(|s| serde_json::from_str::<Value>(s).ok())
                .filter(Value::is_object),
        };
        let Some(detail) = detail else {
            output["Entries"]
                .as_array_mut()
                .unwrap()
                .push(json!({"ErrorCode":"MalformedDetail","ErrorMessage":"Detail is malformed."}));
            output["FailedEntryCount"] = json!(output["FailedEntryCount"].as_u64().unwrap() + 1);
            continue;
        };
        sequence = sequence
            .checked_add(1)
            .ok_or_else(|| Error::internal("Event sequence exhausted"))?;
        let id = uuid::Uuid::new_v4().to_string();
        let ingested = chrono::Utc::now();
        let event_time = time.unwrap_or(ingested);
        let data = json!({"version":"0","id":id,"detail-type":entry["DetailType"],"source":entry["Source"],"account":ctx.account,"region":ctx.region,
            "time":event_time.to_rfc3339_opts(chrono::SecondsFormat::Secs,true),"resources":entry.get("Resources").filter(|v|v.is_array()).cloned().unwrap_or(json!([])),"detail":detail});
        let mut system = json!({"ContentType":"application/eventbridge+json","aws:EventId":id,"aws:IngestionTime":ingested.to_rfc3339_opts(chrono::SecondsFormat::Nanos,true),"aws:SequenceNumber":sequence.to_string(),"aws:DeliveryType":"LIVE","aws:Source":entry["Source"],"aws:DetailType":entry["DetailType"]});
        for key in ["EventGroupId", "DeduplicationId"] {
            if let Some(value) = entry["SystemMetadata"].get(key).filter(|v| !v.is_null()) {
                system[key] = json!(
                    value
                        .as_str()
                        .map(str::to_owned)
                        .unwrap_or_else(|| value.to_string())
                );
            }
        }
        events.push(json!({"Data":data,"Metadata":{},"SystemMetadata":system}));
        output["Entries"].as_array_mut().unwrap().push(
            json!({"EventId":id,"SequenceNumber":sequence.to_string(),"SuccessCode":"PUBLISHED"}),
        );
    }
    let queues = enqueue_events(&tx,ctx,bus,&request,&events,None)?;
    tx.execute("INSERT INTO eventbridgev2_sequences(bus,sequence) VALUES(?1,?2) ON CONFLICT(bus) DO UPDATE SET sequence=excluded.sequence",params![bus,sequence])?;
    let through = tx.query_row(
        "SELECT coalesce(max(id),0) FROM eventbridgev2_deliveries",
        [],
        |r| r.get(0),
    )?;
    tx.commit()?;
    Ok((output, request, queues, through))
}
pub(super) fn enqueue_events(tx:&Connection,ctx:&Context,bus:&str,request:&str,events:&[Value],raw:Option<&str>)->Result<Vec<String>,Error> {
    let mut subscribers = Vec::new();
    {
        let mut statement=tx.prepare("SELECT document,owner FROM eventbridgev2_subscribers WHERE bus=?1 AND json_extract(document,'$.State')='RUNNING' AND coalesce(json_extract(document,'$.Revoked'),0)=0 ORDER BY name,arn")?;
        for row in statement.query_map([bus], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })? {
            let (document, owner) = row?;
            subscribers.push((serde_json::from_str::<Value>(&document)?, owner));
        }
    }
    let mut queues = Vec::new();
    for (subscriber, owner) in subscribers {
        let lambda = subscriber["InvokeConfiguration"]["TargetArn"]
            .as_str()
            .unwrap()
            .split(':')
            .nth(2)
            == Some("lambda");
        let mut batch = json!({"Payload":[]});
        let mut group: Option<(Option<String>, Option<String>)> = None;
        let max = subscriber["BatchConfiguration"]["MaxBatchSize"]
            .as_u64()
            .unwrap_or(10) as usize;
        for event in events {
            if !filters::matches(&subscriber["FilterConfiguration"], event)? {
                continue;
            }
            if !lambda {
                match queue_input(&subscriber, event, raw) {
                    Ok(input) => enqueue(&tx, ctx, &request, &subscriber, &owner, "sqs", input)?,
                    Err(e) => {
                        tracing::warn!(subscriber=%subscriber["SubscriberArn"],error=%e,"EventBridge V2 target expression failed")
                    }
                }
            } else {
                let params = &subscriber["InvokeConfiguration"]["LambdaParameters"];
                let values = (|| {
                    Ok::<_, Error>((
                        parameter(params, "Qualifier", event)?,
                        parameter(params, "DurableExecutionName", event)?,
                    ))
                })();
                let values = match values {
                    Ok(v) => v,
                    Err(e) => {
                        tracing::warn!(error=%e,"EventBridge V2 Lambda expression failed");
                        continue;
                    }
                };
                if group.as_ref().is_some_and(|g| g != &values)
                    || batch["Payload"].as_array().unwrap().len() >= max
                {
                    enqueue(&tx, ctx, &request, &subscriber, &owner, "lambda", batch)?;
                    batch = json!({"Payload":[]});
                }
                group = Some(values.clone());
                batch["Qualifier"] = json!(values.0);
                batch["DurableExecutionName"] = json!(values.1);
                batch["Payload"]
                    .as_array_mut()
                    .unwrap()
                    .push(body(&subscriber, event));
            }
        }
        if lambda && !batch["Payload"].as_array().unwrap().is_empty() {
            enqueue(&tx, ctx, &request, &subscriber, &owner, "lambda", batch)?;
        }
        if !lambda {
            queues.push(subscriber["SubscriberArn"].as_str().unwrap().to_owned());
        }
    }
    Ok(queues)
}
pub(super) async fn publish(
    store: &Store,
    ctx: &Context,
    input: &Value,
    services: Option<&Discovery>,
) -> Result<Value, Error> {
    let (output, request, queues, through) = accept(store, ctx, input)?;
    deliver_queues(store,ctx,services,queues,through,&request).await;
    Ok(output)
}
pub(super) async fn deliver_queues(store:&Store,ctx:&Context,services:Option<&Discovery>,queues:Vec<String>,through:i64,request:&str) {
    // Admission is durable. Queue sends normally finish before the publisher returns;
    // an unavailable destination keeps its immutable work for the background worker.
    let results = stream::iter(queues)
        .map(|subscriber| async move {
            loop {
                if drain(store, &ctx.endpoint, services, &subscriber, Some(through)).await? {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            Ok::<_, Error>(())
        })
        .buffer_unordered(16)
        .collect::<Vec<_>>()
        .await;
    for result in results {
        if let Err(e) = result {
            tracing::warn!(publish=%request,error=%e,"EventBridge V2 accepted delivery will retry");
        }
    }
}
struct Claim<'a> {
    store: &'a Store,
    subscriber: String,
}
impl Drop for Claim<'_> {
    fn drop(&mut self) {
        if let Ok(mut active) = self.store.eventbridgev2_inflight.lock() {
            active.remove(&self.subscriber);
        }
    }
}
async fn drain(
    store: &Store,
    endpoint: &str,
    services: Option<&Discovery>,
    subscriber: &str,
    through: Option<i64>,
) -> Result<bool, Error> {
    {
        let mut active = store
            .eventbridgev2_inflight
            .lock()
            .map_err(|_| Error::internal("V2 worker lock poisoned"))?;
        if !active.insert(subscriber.to_owned()) {
            return Ok(false);
        }
    }
    let _claim = Claim {
        store,
        subscriber: subscriber.to_owned(),
    };
    let http = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(2))
        .build()
        .map_err(|e| Error::internal(e.to_string()))?;
    for _ in 0..512 {
        let row: Option<(i64, String, String, String, String, f64, i64)> = {
            let db = store.lock()?;
            db.query_row("SELECT id,account,region,kind,document,available,attempts FROM eventbridgev2_deliveries WHERE subscriber=?1 AND (?2 IS NULL OR id<=?2) ORDER BY id LIMIT 1",params![subscriber,through],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?))).optional()?
        };
        let Some((id, account, region, kind, document, available, attempts)) = row else {
            return Ok(true);
        };
        if available > now() {
            return Ok(true);
        }
        let document: Value = serde_json::from_str(&document)?;
        let ctx = Context {
            account,
            region,
            endpoint: endpoint.into(),
            identity: None,
            access_key: String::new(),
        };
        let live = {
            let db = store.lock()?;
            subscribers::read(&db, &ctx, subscriber)
        };
        if live.as_ref().is_ok_and(|v| v["Revoked"] == true)
            || live
                .as_ref()
                .is_err_and(|e| e.status == StatusCode::NOT_FOUND)
        {
            store
                .lock()?
                .execute("DELETE FROM eventbridgev2_deliveries WHERE id=?1", [id])?;
            continue;
        }
        live?;
        let result = send(&http, &ctx, &kind, &document, services).await;
        match result {
            Err(e)
                if e.status.is_server_error()
                    || e.status == StatusCode::TOO_MANY_REQUESTS
                    || e.code == "ServiceDisabled" =>
            {
                let delay = (1u64 << attempts.min(6)).min(60) as f64;
                store.lock()?.execute("UPDATE eventbridgev2_deliveries SET attempts=attempts+1,available=?2 WHERE id=?1",params![id,now()+delay])?;
                tracing::warn!(%subscriber,error=%e,"EventBridge V2 delivery retained for retry");
                return Ok(true);
            }
            result => {
                if let Err(e) = result {
                    tracing::warn!(%subscriber,error=%e,"EventBridge V2 target rejected delivery");
                }
                store
                    .lock()?
                    .execute("DELETE FROM eventbridgev2_deliveries WHERE id=?1", [id])?;
            }
        }
    }
    Ok(false)
}
fn response_error(status: StatusCode, value: &Value) -> Error {
    error(
        value["__type"]
            .as_str()
            .unwrap_or("TargetInvocationFailed")
            .rsplit('#')
            .next()
            .unwrap(),
        value["message"]
            .as_str()
            .unwrap_or("Target invocation failed"),
        status,
    )
}
async fn send(
    http: &reqwest::Client,
    ctx: &Context,
    kind: &str,
    document: &Value,
    services: Option<&Discovery>,
) -> Result<(), Error> {
    let target = &document["subscriber"]["InvokeConfiguration"];
    let arn = required(target, "TargetArn")?;
    let endpoint = if document["owner"] == "local" {
        if !subscribers::local(kind) {
            return Err(Error::new(
                "ServiceDisabled",
                "The locally owned target module is disabled",
            ));
        }
        Discovery::local_endpoint(&ctx.endpoint)?
    } else {
        services
            .ok_or_else(|| Error::new("ServiceDisabled", "Target discovery is unavailable"))?
            .endpoint(kind)?
    };
    let auth = format!(
        "AWS4-HMAC-SHA256 Credential={}/19700101/{}/{kind}/aws4_request, SignedHeaders=host, Signature=local",
        ctx.account, ctx.region
    );
    let request = || {
        http.post(endpoint.clone())
            .header("authorization", &auth)
            .timeout(Duration::from_secs(5))
    };
    let network = |e: reqwest::Error| Error::internal(format!("Calling local V2 target: {e}"));
    if kind == "sqs" {
        let response=request().header("x-amz-target","AmazonSQS.GetQueueUrl").header("content-type","application/x-amz-json-1.0")
            .json(&json!({"QueueName":arn.rsplit(':').next().unwrap(),"QueueOwnerAWSAccountId":ctx.account})).send().await.map_err(network)?;
        let status = response.status();
        let value: Value = response.json().await.map_err(network)?;
        if !status.is_success() {
            return Err(response_error(status, &value));
        }
        let mut input = document["input"].clone();
        input["QueueUrl"] = json!(required(&value, "QueueUrl")?);
        let response = request()
            .header("x-amz-target", "AmazonSQS.SendMessage")
            .header("content-type", "application/x-amz-json-1.0")
            .json(&input)
            .send()
            .await
            .map_err(network)?;
        let status = response.status();
        let value: Value = response.json().await.map_err(network)?;
        if !status.is_success() {
            return Err(response_error(status, &value));
        }
        if !value["MessageId"].is_string() {
            return Err(Error::internal("SQS omitted delivery acknowledgement"));
        }
    } else {
        let mut url = endpoint;
        url.path_segments_mut()
            .map_err(|_| Error::internal("Invalid local Lambda URL"))?
            .clear()
            .extend(["2015-03-31", "functions", arn, "invocations"]);
        if let Some(qualifier) = document["input"]["Qualifier"].as_str() {
            url.query_pairs_mut().append_pair("Qualifier", qualifier);
        }
        if let Some(name) = document["input"]["DurableExecutionName"].as_str() {
            url.query_pairs_mut()
                .append_pair("DurableExecutionName", name);
        }
        let invocation = if target["LambdaParameters"]["InvocationType"] == "EVENT" {
            "Event"
        } else {
            "RequestResponse"
        };
        let response = http
            .post(url)
            .header("authorization", auth)
            .header("content-type", "application/json")
            .header("x-amz-invocation-type", invocation)
            .timeout(Duration::from_secs(910))
            .body(document["input"]["Payload"].as_str().map(str::to_owned)
                // Older saved batches contain the array directly.
                .unwrap_or_else(|| document["input"]["Payload"].to_string()))
            .send()
            .await
            .map_err(network)?;
        let status = response.status();
        let failed = response.headers().contains_key("x-amz-function-error");
        if !status.is_success() {
            let value: Value = response.json().await.map_err(network)?;
            return Err(response_error(status, &value));
        }
        // Consume the body before releasing ordering to the next invocation.
        response.bytes().await.map_err(network)?;
        if failed {
            return Err(Error::new(
                "TargetInvocationFailed",
                "Lambda returned FunctionError",
            ));
        }
    }
    Ok(())
}
pub fn worker(
    store: &Arc<Store>,
    endpoint: &str,
    services: Option<Discovery>,
) -> tokio::task::JoinHandle<()> {
    let store = Arc::downgrade(store);
    let endpoint = endpoint.to_owned();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_millis(100));
        let mut running = tokio::task::JoinSet::new();
        let mut cursor = 0i64;
        loop {
            tokio::select! {
                _=interval.tick()=>{
                    let Some(store)=store.upgrade()else{break};
                    if running.len() >= 64 {continue;}
                    let subscribers=(||{
                        let active = serde_json::to_string(&*store.eventbridgev2_inflight.lock()
                            .map_err(|_| Error::internal("V2 worker lock poisoned"))?)?;
                        let db=store.lock()?;
                        // Only the first pending delivery determines readiness. Rotate
                        // between subscribers and exclude claims held by HTTP publishers.
                        let mut q=db.prepare("SELECT id,subscriber FROM eventbridgev2_deliveries
                            WHERE id IN (SELECT min(id) FROM eventbridgev2_deliveries GROUP BY subscriber)
                            AND available<=?1 AND subscriber NOT IN (SELECT value FROM json_each(?2))
                            ORDER BY (id<=?3),id LIMIT ?4")?;
                        Ok::<_,Error>(q.query_map(params![now(),active,cursor,(64-running.len()) as i64],|r|Ok((r.get::<_,i64>(0)?,r.get::<_,String>(1)?)))?.collect::<Result<Vec<_>,_>>()?)
                    })();
                    match subscribers {
                        Ok(subscribers)=>for (id,subscriber) in subscribers {
                            cursor=id;
                            let store=store.clone();let endpoint=endpoint.clone();let services=services.clone();
                            running.spawn(async move {drain(&store,&endpoint,services.as_ref(),&subscriber,None).await});
                        },
                        Err(e)=>tracing::warn!(error=%e,"EventBridge V2 polling failed"),
                    }
                }
                Some(result)=running.join_next(),if !running.is_empty()=>{
                    match result {Ok(Ok(_))=>{},Ok(Err(e))=>tracing::warn!(error=%e,"EventBridge V2 delivery will retry"),Err(e)=>tracing::warn!(error=%e,"EventBridge V2 worker failed")}
                }
            }
        }
    })
}
