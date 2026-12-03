use super::*;
use crate::discovery::Discovery;
use base64::{Engine, engine::general_purpose::STANDARD};
use std::time::Duration;

#[derive(Clone)]
pub(super) struct Batch {
    pub(super) id: String,
    pub(super) pipe: String,
    pub(super) ctx: Context,
    pub(super) document: Value,
}
// A cancelled tick releases its claims. Receipts and acknowledgements remain
// durable; a subsequent tick can immediately resume them, including after crash.
struct Claim<'a> {
    store: &'a Store,
    pipe: String,
}
impl Drop for Claim<'_> {
    fn drop(&mut self) {
        if let Ok(mut claimed) = self.store.pipes_inflight.lock() {
            claimed.remove(&self.pipe);
        }
    }
}

pub(super) struct Client<'a> {
    store: &'a Store,
    http: reqwest::Client,
    services: Option<&'a Discovery>,
    endpoint: &'a str,
}
impl Client<'_> {
    fn endpoint(&self, b: &Batch, slot: &str) -> Result<url::Url, Error> {
        let service = service(&b.ctx, required(&b.document["config"], slot)?)?;
        if b.document["bindings"][slot] == "local" {
            if !local(service) {
                return Err(Error::new(
                    "ServiceDisabled",
                    format!("Locally bound {service} module is disabled"),
                ));
            }
            Discovery::local_endpoint(self.endpoint)
        } else {
            self.services
                .ok_or_else(|| {
                    Error::new(
                        "ServiceDisabled",
                        "Pipe dependency discovery is unavailable",
                    )
                })?
                .endpoint(service)
        }
    }
    fn request(&self, b: &Batch, slot: &str) -> Result<reqwest::RequestBuilder, Error> {
        let service = service(&b.ctx, required(&b.document["config"], slot)?)?;
        Ok(self.http.post(self.endpoint(b,slot)?).header("authorization",format!("AWS4-HMAC-SHA256 Credential={}/19700101/{}/{service}/aws4_request, SignedHeaders=host, Signature=local",b.ctx.account,b.ctx.region)))
    }
    async fn json(
        &self,
        b: &Batch,
        slot: &str,
        target: &str,
        input: &Value,
    ) -> Result<Value, Error> {
        let logged = slot == "Target" && target != "AmazonSQS.GetQueueUrl";
        if logged {
            logging::record(self.store, b, "TargetInvocationStarted", &json!({}))?;
        }
        let mut reply = None;
        let mut request_id = None;
        let result = async {
            let response = self
                .request(b, slot)?
                .header("content-type", "application/x-amz-json-1.0")
                .header("x-amz-target", target)
                .json(input)
                .timeout(Duration::from_secs(
                    if target == "AWSStepFunctions.StartSyncExecution" {
                        310
                    } else if target.starts_with("AwsEmulatedKafka.") {
                        60
                    } else {
                        5
                    },
                ))
                .send()
                .await
                .map_err(network)?;
            let status = response.status();
            request_id = response
                .headers()
                .get("x-amzn-requestid")
                .or_else(|| response.headers().get("x-amz-request-id"))
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned);
            let body: Value = response.json().await.map_err(network)?;
            reply = Some(body.clone());
            if !status.is_success() {
                return Err(remote(status, &body));
            }
            if target == "AWSStepFunctions.StartSyncExecution" && body["status"] != "SUCCEEDED" {
                let mut error =
                    Error::new("TargetInvocationFailed", "State machine execution failed");
                error.status = status;
                return Err(error);
            }
            if target == "AwsEmulatedEvents.PutPipeEvents"
                && body["FailedEntryCount"].as_u64().unwrap_or(0) > 0
            {
                let mut error = Error::new("TargetInvocationFailed", body["Entries"].to_string());
                error.status = status;
                return Err(error);
            }
            Ok(body)
        }
        .await;
        if logged {
            logging::invocation(
                self.store,
                b,
                slot,
                input,
                reply.as_ref(),
                request_id.as_deref(),
                &result,
            )?;
        }
        result
    }
    async fn source(&self, b: &Batch, action: &str, mut input: Value) -> Result<Value, Error> {
        input["SourceARN"] = b.document["config"]["Source"].clone();
        if let Some(identity) = b.document["bindings"].get("SourceIdentity") {
            input["SourceIdentity"] = identity.clone();
        }
        self.json(b, "Source", &format!("AwsEmulatedSqs.{action}"), &input)
            .await
    }
    pub(super) async fn stream(
        &self,
        b: &Batch,
        action: &str,
        mut input: Value,
    ) -> Result<Value, Error> {
        input["SourceARN"] = b.document["config"]["Source"].clone();
        input["Reader"] = json!(b.pipe);
        if let Some(identity) = b.document["bindings"].get("SourceIdentity") {
            input["Source"] = identity.clone();
        }
        let kafka = required(&b.document["config"], "Source")?.contains(":kafka:");
        let action = if kafka {
            let p = source_parameters(&b.document["config"]);
            input["TopicName"] = p["TopicName"].clone();
            input["ConsumerGroupID"] = p
                .get("ConsumerGroupID")
                .cloned()
                .unwrap_or_else(|| json!(format!("aws-emulated-pipes-{}", b.pipe)));
            input["StartingPosition"] = p
                .get("StartingPosition")
                .cloned()
                .unwrap_or(json!("LATEST"));
            match action {
                "GetLambdaSource" => "DescribePipeSource",
                "ReadLambdaSource" => "ReadPipeSource",
                other => other,
            }
        } else {
            action
        };
        let prefix = if kafka {
            "AwsEmulatedKafka"
        } else if required(&b.document["config"], "Source")?.contains(":dynamodb:") {
            "AwsEmulatedDynamoDb"
        } else {
            "AwsEmulatedKinesis"
        };
        if kafka && action != "ReleasePipeSource" && scram_secret(&b.document["config"]).is_some() {
            match self.scram_credentials(b).await {
                Ok(credentials) => input["Credentials"] = credentials,
                Err(error) if action == "CommitPipeSource" => {
                    // A deleted cluster has no offsets left to acknowledge. Let
                    // MSK confirm that without a secret; a live cluster rejects
                    // these missing credentials instead of using another listener.
                    input["Credentials"] = json!({});
                    return self
                        .json(b, "Source", &format!("{prefix}.{action}"), &input)
                        .await
                        .map_err(|_| error);
                }
                Err(error) => return Err(error),
            }
        }
        self.json(b, "Source", &format!("{prefix}.{action}"), &input)
            .await
    }
    async fn scram_credentials(&self, b: &Batch) -> Result<Value, Error> {
        let arn = scram_secret(&b.document["config"])
            .ok_or_else(|| invalid("Missing SCRAM secret ARN"))?;
        let mut secret = b.clone();
        secret.document["config"]["Credentials"] = json!(arn);
        let value = self
            .json(
                &secret,
                "Credentials",
                "secretsmanager.GetSecretValue",
                &json!({"SecretId":arn}),
            )
            .await?;
        let invalid_secret =
            || invalid("SCRAM secret must contain nonempty username and password fields");
        let data: Value =
            serde_json::from_str(value["SecretString"].as_str().ok_or_else(invalid_secret)?)
                .map_err(|_| invalid_secret())?;
        let username = match &data["username"] {
            Value::String(v) => v.clone(),
            Value::Number(v) => v.to_string(),
            _ => return Err(invalid_secret()),
        };
        let password = match &data["password"] {
            Value::String(v) => v.clone(),
            Value::Bool(v) => v.to_string(),
            _ => return Err(invalid_secret()),
        };
        if username.trim().is_empty()
            || password.trim().is_empty()
            || username.chars().any(char::is_control)
        {
            return Err(invalid_secret());
        }
        Ok(json!({"Username":username,"Password":password}))
    }
    pub(super) async fn dead_letter(&self, b: &Batch, event: &Value) -> Result<(), Error> {
        let arn = dead_letter(&b.document["config"])
            .ok_or_else(|| invalid("Pipe has no dead-letter queue"))?;
        let mut target = b.clone();
        target.document.as_object_mut().unwrap().remove("execution");
        target.document["config"]["Target"] = json!(arn);
        target.document["config"]["TargetParameters"] = json!({});
        target.document["bindings"]["Target"] = b.document["bindings"]["DeadLetter"].clone();
        self.target(&target, event).await
    }
    async fn lambda(
        &self,
        b: &Batch,
        slot: &str,
        payload: String,
        asynchronous: bool,
    ) -> Result<Value, Error> {
        let arn = required(&b.document["config"], slot)?;
        let invocation = if asynchronous {
            "Event"
        } else {
            "RequestResponse"
        };
        let input = json!({"FunctionName":arn,"InvocationType":invocation,"Payload":payload});
        logging::record(
            self.store,
            b,
            &format!("{slot}InvocationStarted"),
            &json!({}),
        )?;
        let mut reply = None;
        let mut request_id = None;
        let result = async {
            let mut url = self.endpoint(b, slot)?;
            url.set_path(&format!(
                "/2015-03-31/functions/{}/invocations",
                percent_encoding::utf8_percent_encode(arn, percent_encoding::NON_ALPHANUMERIC)
            ));
            let mut request = self.request(b, slot)?.build().map_err(network)?;
            *request.url_mut() = url;
            *request.body_mut() = Some(payload.into());
            request
                .headers_mut()
                .insert("content-type", "application/json".parse().unwrap());
            request
                .headers_mut()
                .insert("x-amz-invocation-type", invocation.parse().unwrap());
            *request.timeout_mut() = Some(Duration::from_secs(910));
            let response = self.http.execute(request).await.map_err(network)?;
            let status = response.status();
            request_id = response
                .headers()
                .get("x-amzn-requestid")
                .or_else(|| response.headers().get("x-amz-request-id"))
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned);
            let failed = response.headers().contains_key("x-amz-function-error");
            let body = response.bytes().await.map_err(network)?;
            let value = if body.is_empty() {
                Value::Null
            } else {
                serde_json::from_slice(&body)
                    .unwrap_or_else(|_| json!(String::from_utf8_lossy(&body)))
            };
            reply = Some(value.clone());
            if !status.is_success() {
                return Err(remote(status, &value));
            }
            if failed {
                let mut error =
                    Error::new("TargetInvocationFailed", "Lambda returned FunctionError");
                error.status = status;
                return Err(error);
            }
            Ok(value)
        }
        .await;
        logging::invocation(
            self.store,
            b,
            slot,
            &input,
            reply.as_ref(),
            request_id.as_deref(),
            &result,
        )?;
        result
    }
    pub(super) async fn target(&self, b: &Batch, event: &Value) -> Result<(), Error> {
        let config = &b.document["config"];
        let arn = required(config, "Target")?;
        let params = &config["TargetParameters"];
        logging::record(self.store, b, "TargetTransformationStarted", &json!({}))?;
        let payload = transform::input(
            params,
            event,
            b.document["started"].as_f64().unwrap_or_else(now),
        );
        let transformed=async {
            Ok::<_,Error>(match service(&b.ctx,arn)? {
                "sqs"=>{
                    let url=self.json(b,"Target","AmazonSQS.GetQueueUrl",&json!({"QueueName":arn.rsplit(':').next().unwrap(),"QueueOwnerAWSAccountId":b.ctx.account})).await?;
                    let mut input=json!({"QueueUrl":url["QueueUrl"],"MessageBody":payload});
                    for key in ["MessageGroupId","MessageDeduplicationId"] {
                        if let Some(v)=params["SqsQueueParameters"].get(key) { input[key]=transform::dynamic(v,event)?; }
                    }
                    ("AmazonSQS.SendMessage",input)
                }
                "sns"=>("AwsEmulatedSns.PublishServiceEvent",json!({"TopicArn":arn,"Message":payload,"ChainDepth":0})),
                "lambda"=>("lambda",Value::Null),
                "states"=>(if params["StepFunctionStateMachineParameters"]["InvocationType"]=="REQUEST_RESPONSE" { "AWSStepFunctions.StartSyncExecution" } else { "AWSStepFunctions.StartExecution" },json!({"stateMachineArn":arn,"input":payload})),
                "kinesis"=>{
                    let key=transform::dynamic(&params["KinesisStreamParameters"]["PartitionKey"],event)?;
                    ("Kinesis_20131202.PutRecord",json!({"StreamARN":arn,"PartitionKey":key,"Data":STANDARD.encode(&payload)}))
                }
                "events"=>{
                    let mut entry=json!({"EventBusName":arn,"Detail":payload,"Source":"aws.pipes","DetailType":"PipeForwarded"});
                    for key in ["Source","DetailType"] {
                        if let Some(v)=params["EventBridgeEventBusParameters"].get(key) { entry[key]=transform::dynamic(v,event)?; }
                    }
                    for key in ["Resources","Time"] {
                        if let Some(v)=params["EventBridgeEventBusParameters"].get(key) { entry[key]=v.clone(); }
                    }
                    ("AwsEmulatedEvents.PutPipeEvents",json!({"Entries":[entry]}))
                }
                _=>return Err(invalid("Unsupported target")),
            })
        }.await;
        let (action, input) = match transformed {
            Ok(v) => v,
            Err(error) => {
                logging::record(
                    self.store,
                    b,
                    "TargetTransformationFailed",
                    &logging::failure(&error, service(&b.ctx, arn)?),
                )?;
                return Err(error);
            }
        };
        logging::record(
            self.store,
            b,
            "TargetTransformationSucceeded",
            &json!({"payload":payload}),
        )?;
        if action == "lambda" {
            self.lambda(
                b,
                "Target",
                payload,
                params["LambdaFunctionParameters"]["InvocationType"] == "FIRE_AND_FORGET",
            )
            .await?;
        } else {
            self.json(b, "Target", action, &input).await?;
        }
        Ok(())
    }
}
fn network(e: reqwest::Error) -> Error {
    Error::internal(format!("Pipe service request failed: {e}"))
}
fn remote(status: StatusCode, v: &Value) -> Error {
    let mut e = Error::new(
        v["__type"]
            .as_str()
            .unwrap_or("ServiceRequestFailed")
            .rsplit('#')
            .next()
            .unwrap(),
        v["message"]
            .as_str()
            .or(v["Message"].as_str())
            .unwrap_or("Pipe service request failed"),
    );
    e.status = status;
    e
}
fn receipts(messages: &[Value]) -> Value {
    json!(
        messages
            .iter()
            .map(|m| {
                let mut m = m.clone();
                m.as_object_mut().unwrap().remove("Body");
                m
            })
            .collect::<Vec<_>>()
    )
}
pub(super) fn active(store: &Store, b: &Batch) -> Result<bool, Error> {
    Ok(store.lock()?.query_row("SELECT EXISTS(SELECT 1 FROM pipes WHERE id=?1 AND json_extract(document,'$.CurrentState')='RUNNING')",[&b.pipe],|r|r.get(0))?)
}
fn save(store: &Store, b: &Batch) -> Result<(), Error> {
    // Deletion may have requested release while the worker was awaiting a service.
    store.lock()?.execute("UPDATE pipe_batches SET document=json_set(?2,'$.release',CASE WHEN json_extract(document,'$.release') THEN json('true') ELSE json_extract(?2,'$.release') END) WHERE id=?1",params![b.id,b.document.to_string()])?;
    Ok(())
}
pub(super) fn remove(store: &Store, b: &Batch) -> Result<(), Error> {
    store
        .lock()?
        .execute("DELETE FROM pipe_batches WHERE id=?1", [&b.id])?;
    Ok(())
}
async fn settle_done(store: &Store, client: &Client<'_>, b: &mut Batch) -> Result<(), Error> {
    if b.document["done"].as_array().unwrap().is_empty() {
        return Ok(());
    }
    client
        .source(
            b,
            "SettleLambdaMessages",
            json!({"Messages":b.document["done"],"Retained":[]}),
        )
        .await?;
    b.document["done"] = json!([]);
    save(store, b)
}
async fn release(store: &Store, client: &Client<'_>, b: &mut Batch) -> Result<(), Error> {
    settle_done(store, client, b).await?;
    let ids: Vec<_> = b.document["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["MessageId"].clone())
        .collect();
    if !ids.is_empty() {
        client
            .source(
                b,
                "SettleLambdaMessages",
                json!({"Messages":b.document["messages"],"Retained":ids,"VisibilityTimeout":0}),
            )
            .await?;
    }
    remove(store, b)
}
fn done(store: &Store, b: &mut Batch, ids: &[Value]) -> Result<(), Error> {
    let messages = std::mem::take(b.document["messages"].as_array_mut().unwrap());
    let mut retained = Vec::new();
    for m in messages {
        if ids.contains(&m["MessageId"]) {
            b.document["done"].as_array_mut().unwrap().push(m);
        } else {
            retained.push(m);
        }
    }
    b.document["messages"] = json!(retained);
    save(store, b)
}
async fn run(store: &Store, client: &Client<'_>, b: &mut Batch) -> Result<(), Error> {
    settle_done(store, client, b).await?;
    if b.document["release"] == true || !active(store, b)? {
        return release(store, client, b).await;
    }
    if b.document["bindings"].get("SourceIdentity").is_none() {
        let source = client.source(b, "GetLambdaSource", json!({})).await?;
        let identity = required(&source, "SourceIdentity")?;
        b.document["bindings"]["SourceIdentity"] = json!(identity);
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        tx.execute(
            "UPDATE pipes SET bindings=json_set(bindings,'$.SourceIdentity',?2) WHERE id=?1",
            params![b.pipe, identity],
        )?;
        tx.execute(
            "UPDATE pipe_batches SET document=?2 WHERE id=?1",
            params![b.id, b.document.to_string()],
        )?;
        tx.commit()?;
    }
    if b.document["messages"].as_array().unwrap().is_empty() && !b.document["started"].is_null() {
        return remove(store, b);
    }
    let result = client
        .source(
            b,
            "ReadLambdaMessages",
            json!({"Messages":b.document["messages"]}),
        )
        .await?;
    let mut messages = result["Messages"]
        .as_array()
        .cloned()
        .ok_or_else(|| Error::internal("Invalid source receipt response"))?;
    if messages.is_empty() && !b.document["started"].is_null() {
        return remove(store, b);
    }
    b.document["messages"] = receipts(&messages);
    save(store, b)?;
    if messages.is_empty() {
        b.document["started"] = Value::Null;
    }
    let config = b.document["config"].clone();
    let batch = config["SourceParameters"]["SqsQueueParameters"]["BatchSize"]
        .as_u64()
        .unwrap_or(10) as usize;
    let window = config["SourceParameters"]["SqsQueueParameters"]["MaximumBatchingWindowInSeconds"]
        .as_u64()
        .unwrap_or(0) as f64;
    let mut full = false;
    while messages.len() < batch && !full {
        if !active(store, b)? {
            return release(store, client, b).await;
        }
        if window > 0.0
            && b.document["started"]
                .as_f64()
                .is_some_and(|t| now() - t >= window)
        {
            break;
        }
        let bytes = messages
            .iter()
            .map(|m| {
                crate::sqs_event::record(m, config["Source"].as_str().unwrap(), &b.ctx.region)
                    .to_string()
                    .len()
                    + 1
            })
            .sum::<usize>()
            + 14;
        let result=client.source(b,"ReceiveLambdaMessages",json!({"Bytes":(6*1024*1024usize).saturating_sub(bytes),"MaxNumberOfMessages":(batch-messages.len()).min(10),"VisibilityTimeout":window as u64+30})).await?;
        full = result["Full"] == true;
        let received = result["Messages"].as_array().cloned().unwrap_or_default();
        if messages.is_empty() {
            let revision: Option<f64> = store
                .lock()?
                .query_row(
                    "SELECT json_extract(document,'$.LastModifiedTime') FROM pipes WHERE id=?1",
                    [&b.pipe],
                    |r| r.get(0),
                )
                .optional()?;
            if revision != config["LastModifiedTime"].as_f64() {
                // No batch has been admitted yet. Return these receipts before
                // retrying under the new target/filter/logging configuration.
                b.document["messages"] = receipts(&received);
                b.document["release"] = json!(true);
                save(store, b)?;
                return release(store, client, b).await;
            }
        }
        let empty = received.is_empty();
        for m in received {
            let event =
                crate::sqs_event::record(&m, config["Source"].as_str().unwrap(), &b.ctx.region);
            if transform::matches(&config, &event)? {
                messages.push(m);
            } else {
                let receipt = receipts(&[m]);
                b.document["done"]
                    .as_array_mut()
                    .unwrap()
                    .push(receipt[0].clone());
            }
        }
        if !messages.is_empty() && b.document["started"].is_null() {
            b.document["started"] = json!(now());
        }
        b.document["messages"] = receipts(&messages);
        save(store, b)?;
        settle_done(store, client, b).await?;
        if empty {
            break;
        }
    }
    if messages.is_empty() {
        return remove(store, b);
    }
    if !full
        && messages.len() < batch
        && window > 0.0
        && now() - b.document["started"].as_f64().unwrap() < window
    {
        return Ok(());
    }
    if !active(store, b)? {
        return release(store, client, b).await;
    }
    let events: Vec<_> = messages
        .iter()
        .map(|m| crate::sqs_event::record(m, config["Source"].as_str().unwrap(), &b.ctx.region))
        .collect();
    logging::begin(store, b, &json!(events))?;
    let outcome = {
        let heartbeat = b.clone();
        let send = deliver(store, client, b, &events);
        tokio::pin!(send);
        loop {
            tokio::select! {
                result=&mut send=>break result,
                _=tokio::time::sleep(Duration::from_secs(5))=>{
                    let ids:Vec<_>=messages.iter().map(|m|m["MessageId"].clone()).collect();
                    // Receipt ownership and explicit user visibility changes remain authoritative.
                    if let Err(error)=client.source(&heartbeat,"SettleLambdaMessages",json!({"Messages":receipts(&messages),"Retained":ids,"VisibilityTimeout":30})).await {tracing::debug!(%error,"Pipe source heartbeat will retry");}
                }
            }
        }
    };
    if let Err(error) = outcome {
        logging::record(
            store,
            b,
            if b.document["partial"] == true {
                "ExecutionPartiallyFailed"
            } else {
                "ExecutionFailed"
            },
            &logging::failure(&error, "pipes"),
        )?;
        b.document["release"] = json!(true);
        save(store, b)?;
        return Err(error);
    }
    logging::record(store, b, "ExecutionSucceeded", &json!({}))?;
    let ids: Vec<_> = messages.iter().map(|m| m["MessageId"].clone()).collect();
    done(store, b, &ids)?;
    settle_done(store, client, b).await?;
    remove(store, b)
}
pub(super) fn batched(config: &Value) -> bool {
    config["Enrichment"].as_str().is_some_and(|s| !s.is_empty())
        || config["Target"]
            .as_str()
            .is_some_and(|s| s.contains(":lambda:"))
}

pub(super) async fn payloads(
    client: &Client<'_>,
    b: &Batch,
    events: &[Value],
) -> Result<Vec<Value>, Error> {
    let config = &b.document["config"];
    let target = service(&b.ctx, required(config, "Target")?)?;
    if config["Enrichment"].as_str().is_some_and(|s| !s.is_empty()) {
        logging::record(client.store, b, "EnrichmentStageEntered", &json!({}))?;
        logging::record(
            client.store,
            b,
            "EnrichmentTransformationStarted",
            &json!({}),
        )?;
        let payload = transform::input(
            &config["EnrichmentParameters"],
            &json!(events),
            b.document["started"].as_f64().unwrap(),
        );
        logging::record(
            client.store,
            b,
            "EnrichmentTransformationSucceeded",
            &json!({"payload":payload}),
        )?;
        let v = match client.lambda(b, "Enrichment", payload, false).await {
            Ok(v) => v,
            Err(error) => {
                logging::record(
                    client.store,
                    b,
                    "EnrichmentStageFailed",
                    &logging::failure(&error, "lambda"),
                )?;
                return Err(error);
            }
        };
        logging::record(
            client.store,
            b,
            "EnrichmentStageSucceeded",
            &json!({"payload":v.to_string()}),
        )?;
        if v.is_null()
            || v.as_str() == Some("")
            || v.as_array().is_some_and(Vec::is_empty)
            || v.as_object().is_some_and(serde_json::Map::is_empty)
        {
            return Ok(Vec::new());
        }
        if target == "lambda" {
            return Ok(vec![if v.is_array() { v } else { json!([v]) }]);
        }
        if target == "states" {
            return Ok(vec![v]);
        }
        if let Some(values) = v.as_array() {
            if values.len() > 10 {
                return Err(invalid(
                    "An enrichment may fan out to at most ten target events",
                ));
            }
            return Ok(values.clone());
        }
        return Ok(vec![v]);
    }
    if target == "lambda" {
        Ok(vec![json!({"Records":events})])
    } else {
        Ok(events.to_vec())
    }
}
async fn deliver(
    store: &Store,
    client: &Client<'_>,
    b: &mut Batch,
    events: &[Value],
) -> Result<(), Error> {
    let batched = batched(&b.document["config"]);
    let events = payloads(client, b, events).await?;
    if events.is_empty() {
        logging::record(store, b, "TargetStageSkipped", &json!({}))?;
        return Ok(());
    }
    logging::record(store, b, "TargetStageEntered", &json!({}))?;
    for (completed, event) in events.iter().enumerate() {
        let result = if !active(store, b)? {
            Err(Error::new("PipeStopped", "Pipe stopped during delivery"))
        } else {
            client.target(b, event).await
        };
        if let Err(error) = result {
            b.document["partial"] = json!(completed > 0);
            logging::record(
                store,
                b,
                if b.document["partial"] == true {
                    "TargetStagePartiallyFailed"
                } else {
                    "TargetStageFailed"
                },
                &logging::failure(&error, "pipes"),
            )?;
            return Err(error);
        }
        if !batched {
            done(store, b, &[event["messageId"].clone()])?;
            settle_done(store, client, b).await?;
        }
    }
    logging::record(
        store,
        b,
        "TargetStageSucceeded",
        &json!({"payload":json!(events).to_string()}),
    )?;
    Ok(())
}
/// Process unclaimed due batches once. Concurrent ticks never own the same pipe.
/// Cross-process deliveries are at least once when an acknowledgement is lost.
pub async fn tick(
    store: &Store,
    endpoint: &str,
    services: Option<&Discovery>,
) -> Result<usize, Error> {
    let client = Client {
        store,
        http: reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(2))
            .timeout(Duration::from_secs(5))
            .build()
            .map_err(network)?,
        services,
        endpoint,
    };
    let batches = {
        let mut claimed = store
            .pipes_inflight
            .lock()
            .map_err(|_| Error::internal("Pipes worker lock poisoned"))?;
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        {
            let mut q=tx.prepare("SELECT id,account,region,document,bindings FROM pipes WHERE next<=?1 AND json_extract(document,'$.CurrentState')='RUNNING' AND NOT EXISTS(SELECT 1 FROM pipe_batches WHERE pipe=pipes.id) ORDER BY next LIMIT 100")?;
            for row in q.query_map([now()], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                ))
            })? {
                let (pipe, account, region, config, bindings) = row?;
                let document = json!({"config":serde_json::from_str::<Value>(&config)?,"bindings":serde_json::from_str::<Value>(&bindings)?,"messages":[],"done":[],"started":null,"release":false,"retry_at":0});
                tx.execute("INSERT INTO pipe_batches(id,pipe,account,region,document) VALUES(?1,?2,?3,?4,?5)",params![uuid::Uuid::new_v4().to_string(),pipe,account,region,document.to_string()])?;
            }
        }
        let mut out = Vec::new();
        {
            let mut q=tx.prepare("SELECT id,pipe,account,region,document FROM pipe_batches WHERE coalesce(json_extract(document,'$.retry_at'),0)<=?1")?;
            for row in q.query_map([now()], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                ))
            })? {
                let (id, pipe, account, region, document) = row?;
                if claimed.contains(&pipe) {
                    continue;
                }
                out.push(Batch {
                    id,
                    pipe,
                    ctx: Context {
                        account,
                        region,
                        endpoint: endpoint.into(),
                        identity: None,
                        access_key: String::new(),
                    },
                    document: serde_json::from_str(&document)?,
                });
                if out.len() == 100 {
                    break;
                }
            }
        }
        tx.commit()?;
        out.into_iter()
            .map(|b| {
                claimed.insert(b.pipe.clone());
                let claim = Claim {
                    store,
                    pipe: b.pipe.clone(),
                };
                (b, claim)
            })
            .collect::<Vec<_>>()
    };
    let count = batches.len();
    let results=futures_util::future::join_all(batches.into_iter().map(|(mut b, claim)|{let client=&client;async move{
        let _claim=claim;
        let stream = service(&b.ctx,required(&b.document["config"],"Source")?)? != "sqs";
        let result=if stream { super::streams::run(store,client,&mut b).await }else{run(store,client,&mut b).await};
        if let Err(error)=result {
            tracing::debug!(%error,pipe=%b.pipe,"Pipe batch will retry");
            let db=store.lock()?;
            if !stream { db.execute("DELETE FROM pipe_batches WHERE id=?1 AND json_array_length(document,'$.messages')=0 AND json_array_length(document,'$.done')=0",[&b.id])?; }
            db.execute("UPDATE pipe_batches SET document=json_set(document,'$.retry_at',?2) WHERE id=?1",params![b.id,now()+1.0])?;
            db.execute("UPDATE pipes SET next=?2,document=json_set(document,'$.StateReason',?3) WHERE id=?1",params![b.pipe,now()+1.0,error.message])?;
        }else{store.lock()?.execute("UPDATE pipes SET next=?2,document=json_remove(document,'$.StateReason') WHERE id=?1",params![b.pipe,now()+0.1])?;}
        Ok::<(),Error>(())
    }})).await;
    for r in results {
        r?;
    }
    Ok(count)
}

/// Start independent polling for each pipe. Abort the returned handle to cancel
/// outstanding ticks and release their claims. Other services may finish calls
/// they have already accepted.
pub fn worker(
    store: &std::sync::Arc<Store>,
    endpoint: &str,
    services: Option<Discovery>,
) -> tokio::task::JoinHandle<()> {
    let store = std::sync::Arc::downgrade(store);
    let endpoint = endpoint.to_owned();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_millis(100));
        let mut running = tokio::task::JoinSet::new();
        let logs_store = store.clone();
        let logs_services = services.clone();
        running.spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(200));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let Some(store) = logs_store.upgrade() else {
                    return Ok(0);
                };
                if let Err(error) = super::logging::deliver(&store, logs_services.as_ref()).await {
                    tracing::warn!(%error,"Pipes log delivery will retry");
                }
            }
        });
        loop {
            tokio::select! {
                _=interval.tick()=>{
                    let Some(store)=store.upgrade() else { break; };
                    let endpoint=endpoint.clone();let services=services.clone();
                    running.spawn(async move { tick(&store,&endpoint,services.as_ref()).await });
                }
                Some(result)=running.join_next(), if !running.is_empty()=>{
                    match result {
                        Ok(Ok(_))=>{},
                        Ok(Err(error))=>tracing::error!(%error,"Pipes delivery failed"),
                        Err(error)=>tracing::error!(%error,"Pipes worker failed"),
                    }
                }
            }
        }
    })
}
