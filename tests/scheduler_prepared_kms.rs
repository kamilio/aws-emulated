#![cfg(all(
    feature = "scheduler",
    feature = "sqs",
    feature = "kms",
    feature = "iam",
    feature = "sts",
    feature = "discovery"
))]
use aws_mock::{Context, Store, discovery::Discovery, scheduler, sqs};
use axum::{http::HeaderMap, response::IntoResponse};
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
    #[cfg(feature = "ecs")]
    tasks: aws_mock::ecs::Tasks,
    gate: Arc<Gate>,
    servers: Vec<tokio::task::JoinHandle<()>>,
    key_endpoint: String,
    messages: tokio::sync::Notify,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        for server in &self.servers {
            server.abort();
        }
        let _ = std::fs::remove_dir_all(&self.root);
    }
}
impl Fixture {
    async fn new() -> Self {
        let root = std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("scheduler-prepared-kms-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let gate = Arc::new(Gate {
            hold: AtomicBool::new(false),
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
            calls: AtomicUsize::new(0),
        });
        let services = Discovery::new(root.join("endpoints.json")).unwrap();
        let router = aws_mock::kms::router_discovered(root.join("kms.sqlite"), services.clone())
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
        let ctx = Context::from_request(
            &HeaderMap::new(),
            &"/".parse().unwrap(),
            "http://127.0.0.1:4566",
        );
        let store = Arc::new(Store::open(&root.join("source.sqlite")).unwrap());
        aws_mock::iam::handle(&store, &ctx, "CreateRole", &json!({
            "RoleName":"scheduler",
            "AssumeRolePolicyDocument":json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"sts:AssumeRole","Principal":{"Service":"scheduler.amazonaws.com"}}]}).to_string()
        })).unwrap();
        aws_mock::iam::handle(&store, &ctx, "PutRolePolicy", &json!({
            "RoleName":"scheduler", "PolicyName":"queue",
            "PolicyDocument":json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["sqs:SendMessage","kms:GenerateDataKey","kms:Decrypt"],"Resource":"*"}]}).to_string()
        })).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let iam_endpoint = format!("http://{}", listener.local_addr().unwrap());
        let iam = axum::Router::new().route(
            "/",
            axum::routing::post({
                let store = store.clone();
                let ctx = ctx.clone();
                move |body: axum::body::Bytes| {
                    let input: Value = serde_json::from_slice(&body).unwrap();
                    let result = aws_mock::iam::function_url_policies(&store, &ctx, &input);
                    async move {
                        match result {
                            Ok(value) => axum::Json(value).into_response(),
                            Err(error) => error.json_response(),
                        }
                    }
                }
            }),
        );
        let iam_server = tokio::spawn(async move { axum::serve(listener, iam).await.unwrap() });
        std::fs::write(
            root.join("endpoints.json"),
            json!({"services":{
                "kms":key_endpoint,"iam":iam_endpoint,"sqs":"http://127.0.0.1:1"
            }})
            .to_string(),
        )
        .unwrap();
        #[cfg(feature = "ecs")]
        let tasks = aws_mock::ecs::Tasks::new(
            store.clone(),
            "/nonexistent/docker".into(),
            &root.join("source.sqlite"),
        )
        .unwrap();
        Self {
            root,
            store,
            ctx,
            services,
            key,
            #[cfg(feature = "ecs")]
            tasks,
            gate,
            servers: vec![server, iam_server],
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
    async fn scheduler(&self, method: axum::http::Method, path: &str, input: Value) -> Value {
        let response = scheduler::handle(
            &self.store,
            &self.ctx,
            &method,
            &path.parse().unwrap(),
            &HeaderMap::new(),
            input.to_string().into(),
        );
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        assert!(status.is_success(), "{}", String::from_utf8_lossy(&body));
        if body.is_empty() {
            json!({})
        } else {
            serde_json::from_slice(&body).unwrap()
        }
    }
    fn configuration(arn: &str, options: Value) -> Value {
        let mut target = json!({"Arn":arn,"RoleArn":"arn:aws:iam::000000000000:role/scheduler","Input":json!({"kind":"encrypted","attempt":"<aws.scheduler.attempt-number>","execution":"<aws.scheduler.execution-id>","schedule":"<aws.scheduler.schedule-arn>"}).to_string()});
        target
            .as_object_mut()
            .unwrap()
            .extend(options.as_object().unwrap().clone());
        json!({"ScheduleExpression":"rate(1 hour)","FlexibleTimeWindow":{"Mode":"OFF"},"Target":target})
    }
    async fn schedule(&self, name: &str, arn: &str, options: Value) -> String {
        self.scheduler(
            axum::http::Method::POST,
            &format!("/schedules/{name}"),
            Self::configuration(arn, options),
        )
        .await["ScheduleArn"]
            .as_str()
            .unwrap()
            .to_owned()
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
    async fn attempt(&self) -> Result<usize, aws_mock::Error> {
        scheduler::tick_discovered(
            &self.store,
            &self.ctx.endpoint,
            Some(&self.services),
            #[cfg(feature = "ecs")]
            &self.tasks,
        )
        .await
    }
    async fn deliver(&self) -> usize {
        self.attempt().await.unwrap()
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
            .execute("UPDATE scheduler_deliveries SET available=0", [])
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
async fn fifo_context_and_ciphertext_use_independent_key() {
    let f = Fixture::new().await;
    let (url, arn) = f.queue("scheduled.fifo").await;
    let schedule = f
        .schedule(
            "job",
            &arn,
            json!({"SqsParameters":{"MessageGroupId":"group"}}),
        )
        .await;
    assert_eq!(
        f.deliver().await,
        1,
        "{:?}",
        f.store
            .lock()
            .unwrap()
            .query_row("SELECT last_error FROM scheduler_deliveries", [], |r| {
                r.get::<_, String>(0)
            })
    );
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
    let body: Value = serde_json::from_str(messages[0]["Body"].as_str().unwrap()).unwrap();
    assert_eq!(body["kind"], "encrypted");
    assert_eq!(body["attempt"], "1");
    assert_eq!(body["schedule"], schedule);
    assert_eq!(body["execution"].as_str().unwrap().len(), 16);
    assert_eq!(f.count("scheduler_deliveries"), 0);
}
#[tokio::test]
async fn concurrent_workers_commit_one_target_or_dead_letter() {
    for dead in [false, true] {
        let f = Fixture::new().await;
        let (url, arn) = f.queue("concurrent").await;
        if dead {
            f.schedule(
                "job",
                "arn:aws:sqs:us-east-1:000000000000:missing",
                json!({"DeadLetterConfig":{"Arn":arn},"RetryPolicy":{"MaximumRetryAttempts":0}}),
            )
            .await;
            assert_eq!(f.deliver().await, 0);
            f.retry();
        } else {
            f.schedule("job", &arn, json!({})).await;
        }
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
        assert_eq!(f.count("scheduler_deliveries"), 0);
        assert_eq!(f.count("messages"), 1);
        let messages = f.receive(&url).await;
        if dead {
            let request: Value =
                serde_json::from_str(messages[0]["Body"].as_str().unwrap()).unwrap();
            let payload: Value =
                serde_json::from_str(request["MessageBody"].as_str().unwrap()).unwrap();
            assert_eq!(
                payload["execution"],
                messages[0]["MessageAttributes"]["EXECUTION_ID"]["StringValue"]
            );
            assert_eq!(
                messages[0]["MessageAttributes"]["RETRY_ATTEMPTS"]["StringValue"],
                "0"
            );
        }
    }
}
#[tokio::test]
async fn changed_queue_retries_without_stale_ciphertext() {
    for change in ["attributes", "replace"] {
        let f = Fixture::new().await;
        let (url, arn) = f.queue("changed").await;
        f.schedule("job", &arn, json!({})).await;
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
        assert_eq!(count, 0);
        assert_eq!(f.count("messages"), 0);
        assert_eq!(f.count("scheduler_deliveries"), 1);
        f.retry();
        assert_eq!(f.deliver().await, 1);
        let messages = f.receive(&url).await;
        let body: Value = serde_json::from_str(messages[0]["Body"].as_str().unwrap()).unwrap();
        assert_eq!(body["attempt"], "2");
    }
}
#[tokio::test]
async fn updates_preserve_accepted_configuration_but_deletion_cancels_it() {
    for change in ["update", "delete"] {
        let f = Fixture::new().await;
        let (url, arn) = f.queue("snapshot").await;
        f.schedule("job", &arn, json!({"Input":"original"})).await;
        f.gate.hold.store(true, Ordering::SeqCst);
        let (count, ()) = tokio::join!(f.deliver(), async {
            f.gate.wait(1).await;
            if change == "update" {
                let mut config = Fixture::configuration(&arn, json!({"Input":"replacement"}));
                config["State"] = json!("DISABLED");
                f.scheduler(axum::http::Method::PUT, "/schedules/job", config)
                    .await;
            } else {
                f.scheduler(axum::http::Method::DELETE, "/schedules/job", json!({}))
                    .await;
            }
            f.gate.hold.store(false, Ordering::SeqCst);
            f.gate.release.add_permits(1);
        });
        assert_eq!(count, usize::from(change == "update"));
        assert_eq!(f.count("scheduler_deliveries"), 0);
        let messages = f.receive(&url).await;
        if change == "update" {
            assert_eq!(messages[0]["Body"], "original");
        } else {
            assert!(messages.is_empty());
        }
    }
}
#[tokio::test]
async fn failed_insert_or_acknowledgement_rolls_back_target_and_dead_letter() {
    for dead in [false, true] {
        for table in ["messages", "scheduler_deliveries"] {
            let f = Fixture::new().await;
            let (url, arn) = f.queue("rollback").await;
            if dead {
                f.schedule("job","arn:aws:sqs:us-east-1:000000000000:missing",json!({"DeadLetterConfig":{"Arn":arn},"RetryPolicy":{"MaximumRetryAttempts":0}})).await;
                assert_eq!(f.deliver().await, 0);
                f.retry();
            } else {
                f.schedule("job", &arn, json!({})).await;
            }
            let operation = if table == "messages" {
                "INSERT"
            } else {
                "DELETE"
            };
            f.store.lock().unwrap().execute_batch(&format!("CREATE TRIGGER fail_delivery BEFORE {operation} ON {table} BEGIN SELECT RAISE(FAIL,'checkpoint failed'); END;")).unwrap();
            let outcome = f.attempt().await;
            if table == "messages" {
                assert_eq!(outcome.unwrap(), 0);
            } else {
                assert!(outcome.is_err());
            }
            assert_eq!(f.count("messages"), 0);
            assert_eq!(f.count("scheduler_deliveries"), 1);
            f.store
                .lock()
                .unwrap()
                .execute_batch("DROP TRIGGER fail_delivery")
                .unwrap();
            f.retry();
            assert_eq!(f.deliver().await, 1);
            assert_eq!(f.receive(&url).await.len(), 1);
        }
    }
}
#[tokio::test]
async fn terminal_dead_letter_keeps_request_across_key_outage_and_target_recreation() {
    let f = Fixture::new().await;
    let (url, dead) = f.queue("dead").await;
    let missing = "arn:aws:sqs:us-east-1:000000000000:missing";
    f.schedule(
        "job",
        missing,
        json!({"DeadLetterConfig":{"Arn":dead},"RetryPolicy":{"MaximumRetryAttempts":0}}),
    )
    .await;
    assert_eq!(f.deliver().await, 0);
    let raw: String = f
        .store
        .lock()
        .unwrap()
        .query_row("SELECT terminal FROM scheduler_deliveries", [], |r| {
            r.get(0)
        })
        .unwrap();
    let terminal: Value = serde_json::from_str(&raw).unwrap();
    f.key_action("DisableKey").await;
    f.retry();
    assert_eq!(f.deliver().await, 0);
    let (original, _) = f.queue("missing").await;
    f.key_action("EnableKey").await;
    f.retry();
    assert_eq!(f.deliver().await, 1);
    assert!(f.receive(&original).await.is_empty());
    let messages = f.receive(&url).await;
    assert_eq!(
        serde_json::from_str::<Value>(messages[0]["Body"].as_str().unwrap()).unwrap(),
        terminal["Request"]
    );
    for (key, value) in terminal["Attributes"].as_object().unwrap() {
        assert_eq!(&messages[0]["MessageAttributes"][key]["StringValue"], value);
    }
}
#[tokio::test]
async fn prepared_target_cannot_override_another_workers_terminal_failure() {
    let f = Fixture::new().await;
    let (url, arn) = f.queue("target").await;
    let (dead_url, dead) = f.queue("dead").await;
    f.schedule(
        "job",
        &arn,
        json!({"DeadLetterConfig":{"Arn":dead},"RetryPolicy":{"MaximumRetryAttempts":0}}),
    )
    .await;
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
    assert_eq!(f.count("scheduler_deliveries"), 1);
    f.key_action("EnableKey").await;
    f.retry();
    assert_eq!(f.deliver().await, 1);
    assert!(f.receive(&url).await.is_empty());
    assert_eq!(
        f.receive(&dead_url).await[0]["MessageAttributes"]["ERROR_CODE"]["StringValue"],
        "KmsDisabled"
    );
}

#[tokio::test]
async fn expiry_during_encryption_never_sends_prepared_target_as_dead_letter() {
    let f = Fixture::new().await;
    let (url, arn) = f.queue("expired").await;
    let (dead_url, dead) = f.queue("dead").await;
    f.schedule(
        "job",
        &arn,
        json!({"DeadLetterConfig":{"Arn":dead},"RetryPolicy":{"MaximumEventAgeInSeconds":60}}),
    )
    .await;
    f.key_action("DisableKey").await;
    assert_eq!(f.deliver().await, 0);
    f.key_action("EnableKey").await;
    let created = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs_f64()
        - 59.75;
    f.store
        .lock()
        .unwrap()
        .execute(
            "UPDATE scheduler_deliveries SET created=?1,available=0",
            [created],
        )
        .unwrap();
    f.gate.hold.store(true, Ordering::SeqCst);
    let (count, ()) = tokio::join!(f.deliver(), async {
        f.gate.wait(1).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        f.gate.hold.store(false, Ordering::SeqCst);
        f.gate.release.add_permits(1);
    });
    assert_eq!(count, 0);
    assert_eq!(f.count("messages"), 0);
    f.retry();
    assert_eq!(f.deliver().await, 1);
    assert!(f.receive(&url).await.is_empty());
    let message = &f.receive(&dead_url).await[0];
    assert_eq!(
        message["MessageAttributes"]["ERROR_CODE"]["StringValue"],
        "EventAgeExceeded"
    );
    assert_eq!(
        message["MessageAttributes"]["EXHAUSTED_RETRY_CONDITION"]["StringValue"],
        "MaximumEventAgeInSeconds"
    );
    let request: Value = serde_json::from_str(message["Body"].as_str().unwrap()).unwrap();
    let payload: Value = serde_json::from_str(request["MessageBody"].as_str().unwrap()).unwrap();
    assert_eq!(
        payload["execution"],
        message["MessageAttributes"]["EXECUTION_ID"]["StringValue"]
    );
}

#[tokio::test]
async fn synchronous_delivery_rechecks_execution_role_trust() {
    let f = Fixture::new().await;
    let url = f.sqs("CreateQueue", json!({"QueueName":"plain"})).await["QueueUrl"].clone();
    let arn = f
        .sqs(
            "GetQueueAttributes",
            json!({"QueueUrl":url,"AttributeNames":["QueueArn"]}),
        )
        .await["Attributes"]["QueueArn"]
        .as_str()
        .unwrap()
        .to_owned();
    f.schedule("sync", &arn, json!({"Input":"authorized"}))
        .await;
    for (principal, expected) in [("events.amazonaws.com", 0), ("scheduler.amazonaws.com", 1)] {
        aws_mock::iam::handle(
            &f.store,
            &f.ctx,
            "UpdateAssumeRolePolicy",
            &json!({
                "RoleName":"scheduler",
                "PolicyDocument":json!({"Version":"2012-10-17","Statement":[{
                    "Effect":"Allow","Action":"sts:AssumeRole","Principal":{"Service":principal}
                }]}).to_string()
            }),
        )
        .unwrap();
        f.store
            .lock()
            .unwrap()
            .execute("UPDATE scheduler_deliveries SET available=0", [])
            .unwrap();
        assert_eq!(
            scheduler::tick(
                &f.store,
                &f.ctx.endpoint,
                #[cfg(feature = "ecs")]
                &f.tasks,
            )
            .unwrap(),
            expected
        );
        assert_eq!(f.count("messages"), expected as i64);
        if expected == 0 {
            let error: String = f
                .store
                .lock()
                .unwrap()
                .query_row("SELECT last_error FROM scheduler_deliveries", [], |r| {
                    r.get(0)
                })
                .unwrap();
            assert!(error.contains("AccessDenied"), "{error}");
        }
    }
    assert_eq!(f.count("scheduler_deliveries"), 0);
}

#[tokio::test]
async fn concurrent_queue_tags_and_new_schedules_survive_preparation() {
    let f = Fixture::new().await;
    let (url, arn) = f.queue("tagged").await;
    f.schedule("first", &arn, json!({"Input":"first"})).await;
    f.gate.hold.store(true, Ordering::SeqCst);
    let (count, ()) = tokio::join!(f.deliver(), async {
        f.gate.wait(1).await;
        f.sqs(
            "TagQueue",
            json!({"QueueUrl":url,"Tags":{"concurrent":"tag"}}),
        )
        .await;
        f.schedule("second", &arn, json!({"Input":"second"})).await;
        f.gate.hold.store(false, Ordering::SeqCst);
        f.gate.release.add_permits(1);
    });
    assert_eq!(count, 1);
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
