#![cfg(all(
    feature = "sns",
    feature = "sqs",
    feature = "kms",
    feature = "discovery"
))]
use aws_mock::{Context, Store, discovery::Discovery, sns, sqs};
use axum::http::HeaderMap;
use serde_json::{Value, json};
use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
struct Gate {
    hold: AtomicBool,
    entered: tokio::sync::Semaphore,
    release: tokio::sync::Semaphore,
    calls: AtomicUsize,
}
impl Gate {
    async fn wait(&self, n: u32) {
        tokio::time::timeout(Duration::from_secs(10), self.entered.acquire_many(n))
            .await
            .unwrap()
            .unwrap()
            .forget();
    }
}
struct Fixture {
    root: PathBuf,
    store: Arc<Store>,
    ctx: Context,
    services: Discovery,
    key: String,
    topic: String,
    gate: Arc<Gate>,
    server: tokio::task::JoinHandle<()>,
    key_endpoint: String,
    messages: tokio::sync::Notify,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
        let _ = std::fs::remove_dir_all(&self.root);
    }
}
impl Fixture {
    async fn new() -> Self {
        let root = std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("sns-local-kms-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let gate = Arc::new(Gate {
            hold: AtomicBool::new(false),
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
            calls: AtomicUsize::new(0),
        });
        let router = aws_mock::kms::router(root.join("kms.sqlite"))
            .unwrap()
            .layer(axum::middleware::from_fn({
                let gate = gate.clone();
                move |request: axum::extract::Request, next: axum::middleware::Next| {
                    let gate = gate.clone();
                    async move {
                        let encrypt = request
                            .headers()
                            .get("x-amz-target")
                            .is_some_and(|h| h == "AwsEmulatedKms.EncryptSqsMessages");
                        let response = next.run(request).await;
                        if encrypt {
                            gate.calls.fetch_add(1, Ordering::SeqCst);
                            if gate.hold.load(Ordering::SeqCst) {
                                gate.entered.add_permits(1);
                                gate.release.acquire().await.unwrap().forget();
                            }
                        }
                        response
                    }
                }
            }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let key_endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let key: Value = reqwest::Client::new()
            .post(&key_endpoint)
            .header("x-amz-target", "TrentService.CreateKey")
            .json(&json!({}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let key = key["KeyMetadata"]["Arn"].as_str().unwrap().to_string();
        std::fs::write(
            root.join("endpoints.json"),
            json!({"services":{"kms":key_endpoint,"sqs":"http://127.0.0.1:1"}}).to_string(),
        )
        .unwrap();
        let services = Discovery::new(root.join("endpoints.json")).unwrap();
        let mut ctx = Context::from_request(
            &HeaderMap::new(),
            &"/".parse().unwrap(),
            "http://127.0.0.1:4566",
        );
        ctx.access_key = "test".into();
        let store = Arc::new(Store::open(&root.join("source.sqlite")).unwrap());
        let topic=sns::handle(&store,&ctx,"CreateTopic",&json!({"Name":"events"})).unwrap()["TopicArn"].as_str().unwrap().to_string();
        Self {
            root,
            store,
            ctx,
            services,
            key,
            topic,
            gate,
            server,
            key_endpoint,
            messages: tokio::sync::Notify::new(),
        }
    }
    async fn sqs(&self, action: &str, input: Value) -> Value {
        sqs::handle_discovered(
            &self.store,
            &self.messages,
            &self.ctx,
            action,
            input,
            Some(&self.services),
        )
        .await
        .unwrap()
    }
    fn sns(&self, action: &str, input: Value) -> Value {
        sns::handle(&self.store, &self.ctx, action, &input).unwrap()
    }
    async fn queue(&self, name: &str) -> (String, String) {
        let mut attrs = json!({"KmsMasterKeyId":self.key});
        if name.ends_with(".fifo") {
            attrs["FifoQueue"] = json!("true");
        }
        let url = self
            .sqs("CreateQueue", json!({"QueueName":name,"Attributes":attrs}))
            .await["QueueUrl"]
            .as_str()
            .unwrap()
            .to_string();
        // Represents a queue created in SQS-only and reopened after KMS was added.
        // The HTTP lifecycle also verifies actual separate minimal executables.
        self.store
            .lock()
            .unwrap()
            .execute("UPDATE queues SET kms_remote=1 WHERE name=?1", [name])
            .unwrap();
        let arn = self
            .sqs(
                "GetQueueAttributes",
                json!({"QueueUrl":url,"AttributeNames":["QueueArn"]}),
            )
            .await["Attributes"]["QueueArn"]
            .as_str()
            .unwrap()
            .to_string();
        (url, arn)
    }
    fn subscribe(&self, arn: &str, raw: bool) -> String {
        self.sns("Subscribe",json!({"TopicArn":self.topic,"Protocol":"sqs","Endpoint":arn,"Attributes.entry.1.key":"RawMessageDelivery","Attributes.entry.1.value":raw.to_string()}))["SubscriptionArn"].as_str().unwrap().into()
    }
    fn publish(&self, body: &str) -> Value {
        self.sns("Publish",json!({"TopicArn":self.topic,"Message":body,"Subject":"test event","MessageAttributes":{"kind":{"DataType":"String","StringValue":"created"}}}))
    }
    async fn deliver(&self) -> usize {
        sns::deliver_discovered(&self.store, &self.ctx.endpoint, &self.services)
            .await
            .unwrap()
    }
    fn count(&self, table: &str) -> i64 {
        self.store
            .lock()
            .unwrap()
            .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
            .unwrap()
    }
    fn retry(&self) {
        self.store
            .lock()
            .unwrap()
            .execute("UPDATE sns_deliveries SET available=0", [])
            .unwrap();
    }
    async fn receive(&self, url: &str) -> Vec<Value> {
        self.sqs(
            "ReceiveMessage",
            json!({"QueueUrl":url,"MaxNumberOfMessages":10,"MessageAttributeNames":["All"]}),
        )
        .await["Messages"]
            .as_array()
            .cloned()
            .unwrap_or_default()
    }
    async fn key_action(&self, action: &str) {
        let response = reqwest::Client::new()
            .post(&self.key_endpoint)
            .header("x-amz-target", format!("TrentService.{action}"))
            .json(&json!({"KeyId":self.key}))
            .send()
            .await
            .unwrap();
        assert!(response.status().is_success());
    }
}
#[tokio::test]
async fn local_raw_and_signed_delivery_use_remote_keys_and_keep_ciphertext() {
    let f = Fixture::new().await;
    let (raw, raw_arn) = f.queue("raw").await;
    let (wrapped, wrapped_arn) = f.queue("wrapped").await;
    f.subscribe(&raw_arn, true);
    f.subscribe(&wrapped_arn, false);
    let body = "unicode 界 and binary attribute envelope";
    let publication = f.publish(body);
    assert_eq!(f.deliver().await, 2);
    assert_eq!(f.count("sns_deliveries"), 0);
    assert_eq!(f.count("messages"), 2);
    assert_eq!(f.count("kms_keys"), 0);
    {
        let db = f.store.lock().unwrap();
        let mut stmt = db.prepare("SELECT body,encryption FROM messages").unwrap();
        for row in stmt
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
            .unwrap()
        {
            let (cipher, metadata) = row.unwrap();
            assert!(!cipher.contains(body));
            let metadata: Value = serde_json::from_str(&metadata).unwrap();
            assert_eq!(metadata["Remote"], true);
            assert_eq!(metadata["KmsKeyId"], f.key);
        }
    }
    f.key_action("DisableKey").await;
    assert_eq!(
        sqs::handle_discovered(
            &f.store,
            &f.messages,
            &f.ctx,
            "ReceiveMessage",
            json!({"QueueUrl":raw}),
            Some(&f.services)
        )
        .await
        .unwrap_err()
        .code,
        "KmsDisabled"
    );
    f.key_action("EnableKey").await;
    let result = f.receive(&raw).await;
    assert_eq!(result[0]["Body"], body);
    assert_eq!(
        result[0]["MessageAttributes"]["kind"]["StringValue"],
        "created"
    );
    let result = f.receive(&wrapped).await;
    let envelope: Value = serde_json::from_str(result[0]["Body"].as_str().unwrap()).unwrap();
    assert_eq!(envelope["Message"], body);
    assert_eq!(envelope["MessageId"], publication["MessageId"]);
    assert!(
        envelope["Signature"]
            .as_str()
            .is_some_and(|s| !s.is_empty())
    );
}
#[tokio::test]
async fn concurrent_workers_commit_exactly_one_local_message() {
    let f = Fixture::new().await;
    let (url, arn) = f.queue("shared").await;
    f.subscribe(&arn, true);
    f.publish("one committed delivery");
    f.gate.hold.store(true, Ordering::SeqCst);
    let (a, b, ()) = tokio::time::timeout(Duration::from_secs(15), async {
        tokio::join!(f.deliver(), f.deliver(), async {
            f.gate.wait(2).await;
            f.gate.release.add_permits(2);
        })
    })
    .await
    .unwrap();
    assert_eq!(a + b, 1);
    assert_eq!(f.count("messages"), 1);
    assert_eq!(f.count("sns_deliveries"), 0);
    assert_eq!(f.gate.calls.load(Ordering::SeqCst), 2);
    assert_eq!(f.receive(&url).await[0]["Body"], "one committed delivery");
}
#[tokio::test]
async fn stale_queue_or_subscription_cannot_commit_prepared_delivery() {
    for change in ["attributes", "replace", "unsubscribe", "topic", "filter"] {
        let f = Fixture::new().await;
        let (url, arn) = f.queue("changed").await;
        let sub = f.subscribe(&arn, true);
        f.publish("saved before mutation");
        f.gate.hold.store(true, Ordering::SeqCst);
        let (count,())=tokio::time::timeout(Duration::from_secs(15),async {tokio::join!(f.deliver(),async {
            f.gate.wait(1).await;
            match change {
                "attributes"=>{f.sqs("SetQueueAttributes",json!({"QueueUrl":url,"Attributes":{"SqsManagedSseEnabled":"true"}})).await;},
                "replace"=>{f.sqs("DeleteQueue",json!({"QueueUrl":url})).await;f.queue("changed").await;},
                "unsubscribe"=>{f.sns("Unsubscribe",json!({"SubscriptionArn":sub}));},
                "topic"=>{f.sns("DeleteTopic",json!({"TopicArn":f.topic}));},
                _=>{f.sns("SetSubscriptionAttributes",json!({"SubscriptionArn":sub,"AttributeName":"FilterPolicy","AttributeValue":"{\"kind\":[\"different\"]}"}));},
            }
            f.gate.hold.store(false,Ordering::SeqCst);f.gate.release.add_permits(1);
        })}).await.unwrap();
        assert_eq!(count, 0, "{change}");
        assert_eq!(f.count("messages"), 0, "{change}");
        if matches!(change, "unsubscribe" | "topic") {
            assert_eq!(f.count("sns_deliveries"), 0);
        } else {
            assert_eq!(f.count("sns_deliveries"), 1);
            f.retry();
            assert_eq!(f.deliver().await, 1);
            assert_eq!(f.receive(&url).await[0]["Body"], "saved before mutation");
        }
    }
}
#[tokio::test]
async fn queue_tags_and_source_appends_survive_key_preparation() {
    let f = Fixture::new().await;
    let (url, arn) = f.queue("tagged").await;
    f.subscribe(&arn, true);
    f.publish("first");
    f.gate.hold.store(true, Ordering::SeqCst);
    let (count, ()) = tokio::join!(f.deliver(), async {
        f.gate.wait(1).await;
        f.sqs(
            "TagQueue",
            json!({"QueueUrl":url,"Tags":{"concurrent":"tag"}}),
        )
        .await;
        f.publish("second");
        f.gate.hold.store(false, Ordering::SeqCst);
        f.gate.release.add_permits(1);
    });
    assert_eq!(count, 1);
    assert_eq!(f.count("sns_deliveries"), 1);
    assert_eq!(f.deliver().await, 1);
    assert_eq!(
        f.sqs("ListQueueTags", json!({"QueueUrl":url})).await["Tags"]["concurrent"],
        "tag"
    );
    assert_eq!(
        f.receive(&url)
            .await
            .iter()
            .map(|m| m["Body"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec!["first", "second"]
    );
}
#[tokio::test]
async fn queue_insert_and_source_acknowledgement_roll_back_together() {
    for target in ["messages", "sns_deliveries"] {
        let f = Fixture::new().await;
        let (url, arn) = f.queue("rollback").await;
        f.subscribe(&arn, true);
        f.publish("retry once");
        let event = if target == "messages" {
            "INSERT"
        } else {
            "DELETE"
        };
        f.store.lock().unwrap().execute_batch(&format!("CREATE TRIGGER fail_sns BEFORE {event} ON {target} BEGIN SELECT RAISE(FAIL,'checkpoint failure'); END;")).unwrap();
        assert_eq!(f.deliver().await, 0);
        assert_eq!(f.count("messages"), 0);
        assert_eq!(f.count("sns_deliveries"), 1);
        f.store
            .lock()
            .unwrap()
            .execute_batch("DROP TRIGGER fail_sns")
            .unwrap();
        f.retry();
        assert_eq!(f.deliver().await, 1);
        assert_eq!(f.receive(&url).await[0]["Body"], "retry once");
    }
}
#[tokio::test]
async fn local_fifo_dead_letters_retry_encryption_without_losing_source() {
    let f = Fixture::new().await;
    let (_, source) = f.queue("removed").await;
    let (url, target) = f.queue("dead.fifo").await;
    let sub = f.subscribe(&source, true);
    f.sns("SetSubscriptionAttributes",json!({"SubscriptionArn":sub,"AttributeName":"RedrivePolicy","AttributeValue":json!({"deadLetterTargetArn":target}).to_string()}));
    f.publish("dead letter payload");
    f.store
        .lock()
        .unwrap()
        .execute("DELETE FROM queues WHERE name='removed'", [])
        .unwrap();
    f.store
        .lock()
        .unwrap()
        .execute("UPDATE sns_deliveries SET attempts=4", [])
        .unwrap();
    f.key_action("DisableKey").await;
    assert_eq!(f.deliver().await, 0);
    assert_eq!(f.count("sns_deliveries"), 1);
    assert_eq!(f.count("messages"), 0);
    f.key_action("EnableKey").await;
    f.retry();
    assert_eq!(f.deliver().await, 1);
    assert_eq!(f.count("sns_deliveries"), 0);
    assert_eq!(f.receive(&url).await[0]["Body"], "dead letter payload");
}
struct HttpDelivery {
    subscription: String,
    inbox: tokio::sync::mpsc::UnboundedReceiver<(String, String)>,
    worker: tokio::task::JoinHandle<()>,
    server: tokio::task::JoinHandle<()>,
}
impl Drop for HttpDelivery {
    fn drop(&mut self) {
        self.worker.abort();
        self.server.abort();
    }
}
impl HttpDelivery {
    async fn new(f: &Fixture, target: &str, raw: bool) -> Self {
        sns::signing::initialize(&f.store).unwrap();
        let (sender, inbox) = tokio::sync::mpsc::unbounded_channel();
        let router = axum::Router::new().route(
            "/",
            axum::routing::post(move |headers: HeaderMap, body: String| {
                let sender = sender.clone();
                async move {
                    let kind = headers["x-amz-sns-message-type"]
                        .to_str()
                        .unwrap()
                        .to_owned();
                    let status = if kind == "Notification" {
                        axum::http::StatusCode::BAD_REQUEST
                    } else {
                        axum::http::StatusCode::OK
                    };
                    let _ = sender.send((kind, body));
                    status
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let subscription = f.sns("Subscribe",json!({"TopicArn":f.topic,"Protocol":"http","Endpoint":endpoint,"ReturnSubscriptionArn":"true",
            "Attributes.entry.1.key":"RedrivePolicy","Attributes.entry.1.value":json!({"deadLetterTargetArn":target}).to_string(),
            "Attributes.entry.2.key":"RawMessageDelivery","Attributes.entry.2.value":raw.to_string(),
            "Attributes.entry.3.key":"DeliveryPolicy","Attributes.entry.3.value":"{\"healthyRetryPolicy\":{\"numRetries\":0}}"}))["SubscriptionArn"].as_str().unwrap().to_owned();
        let worker = tokio::spawn(sns::http::run_discovered(
            Arc::downgrade(&f.store),
            f.ctx.endpoint.clone(),
            sns::http::client().unwrap(),
            Some(f.services.clone()),
        ));
        let mut result = Self {
            subscription,
            inbox,
            worker,
            server,
        };
        let confirmation: Value =
            serde_json::from_str(&result.message("SubscriptionConfirmation").await).unwrap();
        f.sns(
            "ConfirmSubscription",
            json!({"TopicArn":f.topic,"Token":confirmation["Token"]}),
        );
        result
    }
    async fn message(&mut self, kind: &str) -> String {
        loop {
            let (received, body) = tokio::time::timeout(Duration::from_secs(10), self.inbox.recv())
                .await
                .unwrap()
                .unwrap();
            if received == kind {
                return body;
            }
        }
    }
}
async fn wait_http(mut condition: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
}
#[tokio::test]
async fn http_dead_letters_commit_encrypted_queue_and_ack_atomically() {
    for (table, event, raw) in [
        ("messages", "INSERT", true),
        ("sns_http_deliveries", "DELETE", false),
    ] {
        let f = Fixture::new().await;
        let (url, arn) = f.queue("http-dead.fifo").await;
        let mut http = HttpDelivery::new(&f, &arn, raw).await;
        f.store.lock().unwrap().execute_batch(&format!("CREATE TRIGGER fail_http BEFORE {event} ON {table} BEGIN SELECT RAISE(FAIL,'dead letter checkpoint failure'); END;")).unwrap();
        f.publish("HTTP dead letter encrypted through independent KMS 界");
        let body = http.message("Notification").await;
        wait_http(|| f.store.lock().unwrap().query_row("SELECT EXISTS(SELECT 1 FROM sns_http_deliveries WHERE terminal=1 AND lease IS NULL)",[],|r|r.get::<_,bool>(0)).unwrap()).await;
        assert_eq!(f.count("messages"), 0);
        assert_eq!(f.count("sns_http_deliveries"), 1);
        f.store
            .lock()
            .unwrap()
            .execute_batch("DROP TRIGGER fail_http")
            .unwrap();
        wait_http(|| f.count("sns_http_deliveries") == 0).await;
        assert_eq!(f.count("messages"), 1);
        assert_eq!(f.receive(&url).await[0]["Body"], body);
        assert!(
            http.inbox.try_recv().is_err(),
            "A queue retry resent the webhook"
        );
    }
}
#[tokio::test]
async fn http_dead_letters_recheck_redrive_policy_and_queue_replacement_after_kms() {
    for change in ["redrive", "replace"] {
        let f = Fixture::new().await;
        let (url, arn) = f.queue("http-original").await;
        let (other_url, other_arn) = f.queue("http-other").await;
        let mut http = HttpDelivery::new(&f, &arn, false).await;
        f.gate.hold.store(true, Ordering::SeqCst);
        f.publish("Prepared under previous destination configuration");
        let body = http.message("Notification").await;
        f.gate.wait(1).await;
        if change == "redrive" {
            f.sns("SetSubscriptionAttributes",json!({"SubscriptionArn":http.subscription,"AttributeName":"RedrivePolicy","AttributeValue":json!({"deadLetterTargetArn":other_arn}).to_string()}));
        } else {
            f.sqs("DeleteQueue", json!({"QueueUrl":url})).await;
            f.queue("http-original").await;
        }
        f.gate.release.add_permits(1);
        f.gate.wait(1).await;
        assert_eq!(f.count("messages"), 0, "Stale prepared work committed");
        assert_eq!(f.count("sns_http_deliveries"), 1);
        f.gate.hold.store(false, Ordering::SeqCst);
        f.gate.release.add_permits(1);
        wait_http(|| f.count("sns_http_deliveries") == 0).await;
        let expected = if change == "redrive" {
            &other_url
        } else {
            &url
        };
        assert_eq!(f.receive(expected).await[0]["Body"], body);
        assert!(http.inbox.try_recv().is_err());
    }
}
#[tokio::test]
async fn recovered_http_lease_cannot_duplicate_prepared_encrypted_dead_letter() {
    let f = Fixture::new().await;
    let (url, arn) = f.queue("http-recovered").await;
    let mut http = HttpDelivery::new(&f, &arn, true).await;
    f.gate.hold.store(true, Ordering::SeqCst);
    f.publish("One notification after lease recovery");
    let body = http.message("Notification").await;
    f.gate.wait(1).await;
    sns::http::recover(&f.store).unwrap();
    f.gate.wait(1).await;
    f.gate.hold.store(false, Ordering::SeqCst);
    f.gate.release.add_permits(2);
    wait_http(|| f.count("sns_http_deliveries") == 0).await;
    assert_eq!(f.count("messages"), 1);
    assert_eq!(f.receive(&url).await[0]["Body"], body);
    assert!(http.inbox.try_recv().is_err());
}
