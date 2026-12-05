#![cfg(all(
    feature = "eventbridge",
    feature = "sqs",
    feature = "kms",
    feature = "discovery"
))]
use aws_mock::{Context, Store, discovery::Discovery, eventbridge, sqs};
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
    rule: String,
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
            .join(format!("eventbridge-local-kms-{}", uuid::Uuid::new_v4()));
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
        let ctx = Context::from_request(
            &HeaderMap::new(),
            &"/".parse().unwrap(),
            "http://127.0.0.1:4566",
        );
        let store = Arc::new(Store::open(&root.join("source.sqlite")).unwrap());
        let rule = eventbridge::handle(
            &store,
            &ctx,
            "PutRule",
            &json!({"Name":"events","EventPattern":"{\"source\":[\"kms.test\"]}"}),
        )
        .unwrap()["RuleArn"]
            .as_str()
            .unwrap()
            .to_string();
        Self {
            root,
            store,
            ctx,
            services,
            key,
            rule,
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
    fn events(&self, action: &str, input: Value) -> Value {
        eventbridge::handle(&self.store, &self.ctx, action, &input).unwrap()
    }
    async fn queue(&self, name: &str) -> (String, String) {
        let mut attrs = json!({"KmsMasterKeyId":self.key});
        if name.ends_with(".fifo") {
            attrs["FifoQueue"] = json!("true");
            attrs["ContentBasedDeduplication"] = json!("true");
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
    fn target(&self, arn: &str, options: Value) {
        let mut target = json!({"Id":"queue","Arn":arn});
        target
            .as_object_mut()
            .unwrap()
            .extend(options.as_object().unwrap().clone());
        assert_eq!(
            self.events("PutTargets", json!({"Rule":"events","Targets":[target]}))["FailedEntryCount"],
            0
        );
    }
    fn publish(&self, detail: Value) -> String {
        let output=self.events("PutEvents",json!({"Entries":[{"Source":"kms.test","DetailType":"test","Detail":detail.to_string()}]}));
        assert_eq!(output["FailedEntryCount"], 0);
        output["Entries"][0]["EventId"].as_str().unwrap().to_owned()
    }
    async fn deliver(&self) -> usize {
        eventbridge::tick_discovered(&self.store, &self.services)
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
            .execute("UPDATE eventbridge_deliveries SET available=0", [])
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
async fn transformed_local_queue_uses_independent_encryption() {
    let f = Fixture::new().await;
    let (url, arn) = f.queue("events.fifo").await;
    f.target(&arn,json!({"SqsParameters":{"MessageGroupId":"orders"},"InputTransformer":{"InputPathsMap":{"order":"$.detail.order"},"InputTemplate":"{\"order\":<order>,\"original\":<aws.events.event.json>}"}}));
    let id = f.publish(json!({"order":"encrypted 界"}));
    assert_eq!(f.deliver().await, 1);
    assert_eq!(f.count("eventbridge_deliveries"), 0);
    let (cipher, metadata): (String, String) = f
        .store
        .lock()
        .unwrap()
        .query_row("SELECT body,encryption FROM messages", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .unwrap();
    assert!(!cipher.contains("encrypted"));
    assert_eq!(
        serde_json::from_str::<Value>(&metadata).unwrap()["Remote"],
        true
    );
    let messages = f.receive(&url).await;
    assert_eq!(messages.len(), 1);
    let event: Value = serde_json::from_str(messages[0]["Body"].as_str().unwrap()).unwrap();
    assert_eq!(event["order"], "encrypted 界");
    assert_eq!(event["original"]["id"], id);
}

#[tokio::test]
async fn concurrent_workers_commit_one_target_or_dead_letter() {
    for dead in [false, true] {
        let f = Fixture::new().await;
        let (url, arn) = f.queue("concurrent").await;
        if dead {
            f.target(
                "arn:aws:sqs:us-east-1:000000000000:missing",
                json!({"DeadLetterConfig":{"Arn":arn}}),
            );
        } else {
            f.target(&arn, json!({}));
        }
        let id = f.publish(json!({"race":true}));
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
        assert_eq!(f.count("eventbridge_deliveries"), 0);
        let messages = f.receive(&url).await;
        let body: Value = serde_json::from_str(messages[0]["Body"].as_str().unwrap()).unwrap();
        assert_eq!(body["id"], id);
        if dead {
            assert_eq!(
                messages[0]["MessageAttributes"]["RULE_ARN"]["StringValue"],
                f.rule
            );
            assert_eq!(
                messages[0]["MessageAttributes"]["ERROR_CODE"]["StringValue"],
                "NO_RESOURCE"
            );
        }
    }
}

#[tokio::test]
async fn changed_queue_retries_instead_of_committing_stale_ciphertext() {
    for change in ["attributes", "replace"] {
        let f = Fixture::new().await;
        let (url, arn) = f.queue("changed").await;
        f.target(
            &arn,
            json!({"Input":json!("saved before mutation").to_string()}),
        );
        f.publish(json!({}));
        f.gate.hold.store(true, Ordering::SeqCst);
        let (count, ()) = tokio::join!(f.deliver(), async {
            f.gate.wait(1).await;
            if change == "attributes" {
                f.sqs(
                    "SetQueueAttributes",
                    json!({"QueueUrl":url,"Attributes":{"SqsManagedSseEnabled":"true"}}),
                )
                .await;
            } else {
                f.sqs("DeleteQueue", json!({"QueueUrl":url})).await;
                f.queue("changed").await;
            }
            f.gate.hold.store(false, Ordering::SeqCst);
            f.gate.release.add_permits(1);
        });
        assert_eq!(count, 0, "{change}");
        assert_eq!(f.count("messages"), 0);
        assert_eq!(f.count("eventbridge_deliveries"), 1);
        let terminal: Option<String> = f
            .store
            .lock()
            .unwrap()
            .query_row(
                "SELECT terminal_error FROM eventbridge_deliveries",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(terminal.is_none());
        f.retry();
        assert_eq!(f.deliver().await, 1);
        assert_eq!(
            f.receive(&url).await[0]["Body"],
            json!("saved before mutation").to_string()
        );
    }
}

#[tokio::test]
async fn accepted_snapshot_survives_rule_and_target_mutations_during_encryption() {
    for change in ["target", "rule", "delete"] {
        let f = Fixture::new().await;
        let (url, arn) = f.queue("snapshot").await;
        f.target(&arn, json!({"Input":json!("original").to_string()}));
        f.publish(json!({}));
        f.gate.hold.store(true, Ordering::SeqCst);
        let (count, ()) = tokio::join!(f.deliver(), async {
            f.gate.wait(1).await;
            match change {
                "target" => {
                    f.target(&arn, json!({"Input":json!("replacement").to_string()}));
                }
                "rule" => {
                    f.events(
                        "PutRule",
                        json!({"Name":"events","EventPattern":"{\"source\":[\"different\"]}"}),
                    );
                }
                _ => {
                    f.events("RemoveTargets", json!({"Rule":"events","Ids":["queue"]}));
                    f.events("DeleteRule", json!({"Name":"events"}));
                }
            }
            f.gate.hold.store(false, Ordering::SeqCst);
            f.gate.release.add_permits(1);
        });
        assert_eq!(count, 1, "{change}");
        assert_eq!(f.count("eventbridge_deliveries"), 0);
        assert_eq!(
            f.receive(&url).await[0]["Body"],
            json!("original").to_string()
        );
    }
}

#[tokio::test]
async fn queue_tags_and_new_events_survive_encryption() {
    let f = Fixture::new().await;
    let (url, arn) = f.queue("tagged").await;
    f.target(&arn, json!({"InputPath":"$.detail"}));
    f.publish(json!({"order":1}));
    f.gate.hold.store(true, Ordering::SeqCst);
    let (count, ()) = tokio::join!(f.deliver(), async {
        f.gate.wait(1).await;
        f.sqs(
            "TagQueue",
            json!({"QueueUrl":url,"Tags":{"concurrent":"tag"}}),
        )
        .await;
        f.publish(json!({"order":2}));
        f.gate.hold.store(false, Ordering::SeqCst);
        f.gate.release.add_permits(1);
    });
    assert_eq!(count, 1);
    assert_eq!(f.count("eventbridge_deliveries"), 1);
    assert_eq!(f.deliver().await, 1);
    assert_eq!(
        f.sqs("ListQueueTags", json!({"QueueUrl":url})).await["Tags"]["concurrent"],
        "tag"
    );
    assert_eq!(
        f.receive(&url)
            .await
            .iter()
            .map(|m| serde_json::from_str::<Value>(m["Body"].as_str().unwrap()).unwrap())
            .collect::<Vec<_>>(),
        vec![json!({"order":1}), json!({"order":2})]
    );
}

#[tokio::test]
async fn target_and_dead_letter_insertion_roll_back_with_source_acknowledgement() {
    for dead in [false, true] {
        for table in ["messages", "eventbridge_deliveries"] {
            let f = Fixture::new().await;
            let (url, arn) = f.queue("rollback").await;
            if dead {
                f.target(
                    "arn:aws:sqs:us-east-1:000000000000:missing",
                    json!({"DeadLetterConfig":{"Arn":arn}}),
                );
            } else {
                f.target(&arn, json!({}));
            }
            let id = f.publish(json!({"rollback":true}));
            let operation = if table == "messages" {
                "INSERT"
            } else {
                "DELETE"
            };
            f.store.lock().unwrap().execute_batch(&format!("CREATE TRIGGER fail_delivery BEFORE {operation} ON {table} BEGIN SELECT RAISE(FAIL,'checkpoint failure'); END;")).unwrap();
            assert_eq!(f.deliver().await, 0);
            assert_eq!(f.count("messages"), 0);
            assert_eq!(f.count("eventbridge_deliveries"), 1);
            f.store
                .lock()
                .unwrap()
                .execute_batch("DROP TRIGGER fail_delivery")
                .unwrap();
            f.retry();
            assert_eq!(f.deliver().await, 1);
            let messages = f.receive(&url).await;
            assert_eq!(messages.len(), 1);
            assert_eq!(
                serde_json::from_str::<Value>(messages[0]["Body"].as_str().unwrap()).unwrap()["id"],
                id
            );
        }
    }
}

#[tokio::test]
async fn terminal_dead_letter_survives_key_outage_and_original_target_recreation() {
    let f = Fixture::new().await;
    let (url, arn) = f.queue("dead").await;
    let missing = "arn:aws:sqs:us-east-1:000000000000:missing";
    f.target(
        missing,
        json!({"Input":json!("transformed").to_string(),"DeadLetterConfig":{"Arn":arn}}),
    );
    let id = f.publish(json!({"original":"payload"}));
    f.key_action("DisableKey").await;
    assert_eq!(f.deliver().await, 0);
    assert_eq!(f.count("eventbridge_deliveries"), 1);
    assert_eq!(f.count("messages"), 0);
    let terminal: String = f
        .store
        .lock()
        .unwrap()
        .query_row(
            "SELECT terminal_error FROM eventbridge_deliveries",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let (original_url, _) = f.queue("missing").await;
    f.target(
        missing,
        json!({"Input":json!("new configuration").to_string()}),
    );
    f.key_action("EnableKey").await;
    f.retry();
    assert_eq!(f.deliver().await, 1);
    let messages = f.receive(&url).await;
    let body: Value = serde_json::from_str(messages[0]["Body"].as_str().unwrap()).unwrap();
    assert_eq!(body["id"], id);
    assert_eq!(body["detail"]["original"], "payload");
    assert_eq!(
        messages[0]["MessageAttributes"]["TARGET_ARN"]["StringValue"],
        missing
    );
    assert_eq!(
        messages[0]["MessageAttributes"]["ERROR_CODE"]["StringValue"],
        "NO_RESOURCE"
    );
    assert_eq!(
        messages[0]["MessageAttributes"]["ERROR_MESSAGE"]["StringValue"],
        serde_json::from_str::<Value>(&terminal).unwrap()["Message"]
    );
    assert!(f.receive(&original_url).await.is_empty());
}

#[tokio::test]
async fn prepared_target_cannot_override_another_workers_terminal_failure() {
    let f = Fixture::new().await;
    let (url, arn) = f.queue("target").await;
    let (dead_url, dead) = f.queue("dead").await;
    f.target(&arn, json!({"DeadLetterConfig":{"Arn":dead}}));
    f.publish(json!({"race":"terminal"}));
    f.gate.hold.store(true, Ordering::SeqCst);
    let (count, ()) = tokio::join!(f.deliver(), async {
        f.gate.wait(1).await;
        f.gate.hold.store(false, Ordering::SeqCst);
        f.key_action("DisableKey").await;
        assert_eq!(f.deliver().await, 0);
        f.gate.release.add_permits(1);
    });
    assert_eq!(count, 0);
    assert_eq!(f.count("messages"), 0);
    assert_eq!(f.count("eventbridge_deliveries"), 1);
    f.key_action("EnableKey").await;
    f.retry();
    assert_eq!(f.deliver().await, 1);
    assert!(f.receive(&url).await.is_empty());
    assert_eq!(
        f.receive(&dead_url).await[0]["MessageAttributes"]["ERROR_CODE"]["StringValue"],
        "INVALID_PARAMETER"
    );
}
