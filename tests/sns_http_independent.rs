#![cfg(all(feature = "sns", feature = "discovery"))]
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    process::{Child, Command},
    time::{Duration, Instant},
};

struct Process(Child);
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
struct Directory(PathBuf);
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
async fn start(root: &Path, name: &str, binary: &str) -> (Process, Value) {
    let dir = root.join(name);
    std::fs::create_dir_all(&dir).unwrap();
    let log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir.join("server.log"))
        .unwrap();
    let mut process = Process(
        Command::new(binary)
            .args(["--bind", "127.0.0.1:0", "--data"])
            .arg(dir.join("state.sqlite"))
            .arg("--endpoint-file")
            .arg(dir.join("endpoint.json"))
            .arg("--service-endpoints")
            .arg(root.join("discovery.json"))
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        assert!(
            process.0.try_wait().unwrap().is_none(),
            "{}",
            std::fs::read_to_string(dir.join("server.log")).unwrap()
        );
        if let Ok(bytes) = std::fs::read(dir.join("endpoint.json")) {
            if let Ok(doc) = serde_json::from_slice::<Value>(&bytes) {
                if doc["pid"] == process.0.id() {
                    return (process, doc["services"].clone());
                }
            }
        }
        assert!(Instant::now() < deadline, "Startup timed out");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}
fn aws(endpoint: &str, service: &str, operation: &str, input: Value) -> Value {
    let output = Command::new("aws")
        .args([
            "--endpoint-url",
            endpoint,
            service,
            operation,
            "--cli-input-json",
            &input.to_string(),
            "--output",
            "json",
        ])
        .env("AWS_ACCESS_KEY_ID", "test")
        .env("AWS_SECRET_ACCESS_KEY", "test")
        .env_remove("AWS_SESSION_TOKEN")
        .env("AWS_DEFAULT_REGION", "us-east-1")
        .env("AWS_PAGER", "")
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{service} {operation}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    if output.stdout.is_empty() {
        json!({})
    } else {
        serde_json::from_slice(&output.stdout).unwrap()
    }
}
fn db(root: &Path, name: &str) -> rusqlite::Connection {
    rusqlite::Connection::open(root.join(name).join("state.sqlite")).unwrap()
}
async fn wait(mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while !condition() {
        assert!(Instant::now() < deadline, "Condition timed out");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
async fn notification(
    inbox: &mut tokio::sync::mpsc::UnboundedReceiver<(String, String)>,
    kind: &str,
) -> String {
    loop {
        let (received, body) = tokio::time::timeout(Duration::from_secs(10), inbox.recv())
            .await
            .unwrap()
            .unwrap();
        if received == kind {
            return body;
        }
    }
}
async fn webhook() -> (
    String,
    tokio::sync::mpsc::UnboundedReceiver<(String, String)>,
    tokio::task::JoinHandle<()>,
) {
    let (tx, inbox) = tokio::sync::mpsc::unbounded_channel();
    let router = axum::Router::new().route(
        "/",
        axum::routing::post(move |headers: axum::http::HeaderMap, body: String| {
            let tx = tx.clone();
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
                tx.send((kind, body)).unwrap();
                status
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let webhook = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (webhook, inbox, server)
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "Requires standalone SNS and SQS executables and AWS CLI"]
async fn independent_http_dead_letters_survive_outage_restart_and_fifo_replay() {
    let source = std::env::var("AWS_MOCK_SNS_BINARY").unwrap();
    let destination = std::env::var("AWS_MOCK_SQS_BINARY").unwrap();
    let root = Directory(
        std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("sns-http-{}", uuid::Uuid::new_v4())),
    );
    std::fs::create_dir_all(&root.0).unwrap();
    let (webhook, mut inbox, server) = webhook().await;
    let (_queue_process, queues) = start(&root.0, "sqs", &destination).await;
    let qe = queues["sqs"].as_str().unwrap();
    let url = aws(
        qe,
        "sqs",
        "create-queue",
        json!({"QueueName":"webhook-deadletters.fifo","Attributes":{"FifoQueue":"true"}}),
    )["QueueUrl"]
        .as_str()
        .unwrap()
        .to_owned();
    let arn = aws(
        qe,
        "sqs",
        "get-queue-attributes",
        json!({"QueueUrl":url,"AttributeNames":["QueueArn"]}),
    )["Attributes"]["QueueArn"]
        .as_str()
        .unwrap()
        .to_owned();
    std::fs::write(
        root.0.join("discovery.json"),
        json!({"services":{}}).to_string(),
    )
    .unwrap();
    let (mut process, endpoints) = start(&root.0, "sns", &source).await;
    let se = endpoints["sns"].as_str().unwrap();
    let topic = aws(se, "sns", "create-topic", json!({"Name":"webhook-events"}))["TopicArn"]
        .as_str()
        .unwrap()
        .to_owned();
    let sub = aws(se, "sns", "subscribe", json!({"TopicArn":topic,"Protocol":"http","Endpoint":webhook,"ReturnSubscriptionArn":true,"Attributes":{"DeliveryPolicy":"{\"healthyRetryPolicy\":{\"numRetries\":0}}","RedrivePolicy":json!({"deadLetterTargetArn":arn}).to_string()}}))["SubscriptionArn"].as_str().unwrap().to_owned();
    let confirmation: Value =
        serde_json::from_str(&notification(&mut inbox, "SubscriptionConfirmation").await).unwrap();
    aws(
        se,
        "sns",
        "confirm-subscription",
        json!({"TopicArn":topic,"Token":confirmation["Token"]}),
    );
    let published = aws(
        se,
        "sns",
        "publish",
        json!({"TopicArn":topic,"Message":"dead letter after queue discovery recovers 界"}),
    );
    let envelope = notification(&mut inbox, "Notification").await;
    assert_eq!(
        serde_json::from_str::<Value>(&envelope).unwrap()["MessageId"],
        published["MessageId"]
    );
    wait(|| {
        db(&root.0, "sns")
            .query_row(
                "SELECT count(*) FROM sns_http_deliveries WHERE terminal=1",
                [],
                |r| r.get::<_, i64>(0),
            )
            .unwrap()
            == 1
    })
    .await;
    drop(process);
    let (restarted, current) = start(&root.0, "sns", &source).await;
    process = restarted;
    assert_eq!(current, endpoints);
    db(&root.0,"sns").execute_batch("CREATE TRIGGER fail_ack BEFORE DELETE ON sns_http_deliveries BEGIN SELECT RAISE(FAIL,'injected acknowledgement failure'); END;").unwrap();
    std::fs::write(
        root.0.join("discovery.json"),
        json!({"services":{"sqs":qe}}).to_string(),
    )
    .unwrap();
    wait(|| {
        db(&root.0, "sqs")
            .query_row("SELECT count(*) FROM messages", [], |r| r.get::<_, i64>(0))
            .unwrap()
            == 1
    })
    .await;
    tokio::time::sleep(Duration::from_millis(1300)).await;
    assert_eq!(
        db(&root.0, "sqs")
            .query_row("SELECT count(*) FROM messages", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        1
    );
    assert_eq!(
        db(&root.0, "sns")
            .query_row("SELECT count(*) FROM sns_http_deliveries", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        1
    );
    assert!(
        inbox.try_recv().is_err(),
        "Dead-letter retries must not resend HTTP"
    );
    db(&root.0, "sns")
        .execute_batch("DROP TRIGGER fail_ack")
        .unwrap();
    wait(|| {
        db(&root.0, "sns")
            .query_row("SELECT count(*) FROM sns_http_deliveries", [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap()
            == 0
    })
    .await;
    let result = aws(
        qe,
        "sqs",
        "receive-message",
        json!({"QueueUrl":url,"WaitTimeSeconds":1,"MaxNumberOfMessages":10}),
    );
    assert_eq!(result["Messages"].as_array().unwrap().len(), 1);
    assert_eq!(result["Messages"][0]["Body"], envelope);
    aws(
        qe,
        "sqs",
        "delete-message",
        json!({"QueueUrl":url,"ReceiptHandle":result["Messages"][0]["ReceiptHandle"]}),
    );
    // Independent stores allocate the same row ID; FIFO deduplication must
    // distinguish their subscriptions even after the first message is consumed.
    let (_second, second_endpoints) = start(&root.0, "sns2", &source).await;
    let second = second_endpoints["sns"].as_str().unwrap();
    let second_topic = aws(
        second,
        "sns",
        "create-topic",
        json!({"Name":"webhook-events"}),
    )["TopicArn"]
        .as_str()
        .unwrap()
        .to_owned();
    aws(
        second,
        "sns",
        "subscribe",
        json!({"TopicArn":second_topic,"Protocol":"http","Endpoint":webhook,"Attributes":{
        "RawMessageDelivery":"true","RedrivePolicy":json!({"deadLetterTargetArn":arn}).to_string()}}),
    );
    let confirmation: Value =
        serde_json::from_str(&notification(&mut inbox, "SubscriptionConfirmation").await).unwrap();
    aws(
        second,
        "sns",
        "confirm-subscription",
        json!({"TopicArn":second_topic,"Token":confirmation["Token"]}),
    );
    aws(
        second,
        "sns",
        "publish",
        json!({"TopicArn":second_topic,"Message":"raw body from another source"}),
    );
    assert_eq!(
        notification(&mut inbox, "Notification").await,
        "raw body from another source"
    );
    wait(|| {
        db(&root.0, "sns2")
            .query_row("SELECT count(*) FROM sns_http_deliveries", [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap()
            == 0
    })
    .await;
    let id = |name| {
        db(&root.0, name)
            .query_row(
                "SELECT seq FROM sqlite_sequence WHERE name='sns_http_deliveries'",
                [],
                |r| r.get::<_, i64>(0),
            )
            .unwrap()
    };
    assert_eq!(id("sns"), id("sns2"));
    let delivered = aws(
        qe,
        "sqs",
        "receive-message",
        json!({"QueueUrl":url,"WaitTimeSeconds":1}),
    );
    assert_eq!(
        delivered["Messages"][0]["Body"],
        "raw body from another source"
    );
    aws(se, "sns", "unsubscribe", json!({"SubscriptionArn":sub}));
    aws(se, "sns", "delete-topic", json!({"TopicArn":topic}));
    drop(process);
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "Requires SNS/SQS, SNS-only, SNS/SQS/KMS, SQS and KMS executables and AWS CLI"]
async fn local_http_dead_letter_retains_independent_key_and_queue_ownership() {
    let source = std::env::var("AWS_MOCK_SNS_SQS_BINARY").unwrap();
    let only = std::env::var("AWS_MOCK_SNS_BINARY").unwrap();
    let full = std::env::var("AWS_MOCK_SNS_SQS_KMS_BINARY").unwrap();
    let kms = std::env::var("AWS_MOCK_KMS_BINARY").unwrap();
    let sqs = std::env::var("AWS_MOCK_SQS_BINARY").unwrap();
    let root = Directory(
        std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("sns-http-kms-{}", uuid::Uuid::new_v4())),
    );
    std::fs::create_dir_all(&root.0).unwrap();
    let (_keys, endpoints) = start(&root.0, "kms", &kms).await;
    let ke = endpoints["kms"].as_str().unwrap();
    let key = aws(ke, "kms", "create-key", json!({}))["KeyMetadata"]["Arn"]
        .as_str()
        .unwrap()
        .to_owned();
    std::fs::write(
        root.0.join("discovery.json"),
        json!({"services":{"kms":ke}}).to_string(),
    )
    .unwrap();
    let (process, source_endpoints) = start(&root.0, "source", &source).await;
    let se = source_endpoints["sns"].as_str().unwrap();
    let url = aws(
        se,
        "sqs",
        "create-queue",
        json!({"QueueName":"http-owned","Attributes":{"KmsMasterKeyId":key}}),
    )["QueueUrl"]
        .as_str()
        .unwrap()
        .to_owned();
    let arn = aws(
        se,
        "sqs",
        "get-queue-attributes",
        json!({"QueueUrl":url,"AttributeNames":["QueueArn"]}),
    )["Attributes"]["QueueArn"]
        .as_str()
        .unwrap()
        .to_owned();
    let (webhook, mut inbox, server) = webhook().await;
    let topic = aws(se, "sns", "create-topic", json!({"Name":"owned"}))["TopicArn"]
        .as_str()
        .unwrap()
        .to_owned();
    aws(
        se,
        "sns",
        "subscribe",
        json!({"TopicArn":topic,"Protocol":"http","Endpoint":webhook,"Attributes":{"RedrivePolicy":json!({"deadLetterTargetArn":arn}).to_string()}}),
    );
    let confirmation: Value =
        serde_json::from_str(&notification(&mut inbox, "SubscriptionConfirmation").await).unwrap();
    aws(
        se,
        "sns",
        "confirm-subscription",
        json!({"TopicArn":topic,"Token":confirmation["Token"]}),
    );
    aws(ke, "kms", "disable-key", json!({"KeyId":key}));
    aws(
        se,
        "sns",
        "publish",
        json!({"TopicArn":topic,"Message":"retained encrypted HTTP dead letter"}),
    );
    let envelope = notification(&mut inbox, "Notification").await;
    wait(|| db(&root.0,"source").query_row("SELECT EXISTS(SELECT 1 FROM sns_http_deliveries WHERE terminal=1 AND lease IS NULL)",[],|r|r.get::<_,bool>(0)).unwrap()).await;
    assert_eq!(
        db(&root.0, "source")
            .query_row("SELECT count(*) FROM messages", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
    drop(process);
    let (omitted, _) = start(&root.0, "source", &only).await;
    let (_remote, remote_endpoints) = start(&root.0, "remote", &sqs).await;
    let qe = remote_endpoints["sqs"].as_str().unwrap();
    aws(qe, "sqs", "create-queue", json!({"QueueName":"http-owned"}));
    std::fs::write(
        root.0.join("discovery.json"),
        json!({"services":{"kms":ke,"sqs":qe}}).to_string(),
    )
    .unwrap();
    aws(ke, "kms", "enable-key", json!({"KeyId":key}));
    tokio::time::sleep(Duration::from_millis(1300)).await;
    assert_eq!(
        db(&root.0, "remote")
            .query_row("SELECT count(*) FROM messages", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
    assert_eq!(
        db(&root.0, "source")
            .query_row("SELECT count(*) FROM sns_http_deliveries", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        1
    );
    assert!(inbox.try_recv().is_err());
    drop(omitted);
    let (_restored, current) = start(&root.0, "source", &full).await;
    assert_eq!(current["sns"], se);
    wait(|| {
        db(&root.0, "source")
            .query_row("SELECT count(*) FROM sns_http_deliveries", [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap()
            == 0
    })
    .await;
    let (body, encryption): (String, String) = db(&root.0, "source")
        .query_row("SELECT body,encryption FROM messages", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .unwrap();
    assert!(!body.contains("retained encrypted"));
    assert_eq!(
        serde_json::from_str::<Value>(&encryption).unwrap()["Remote"],
        true
    );
    assert_eq!(
        db(&root.0, "source")
            .query_row("SELECT count(*) FROM kms_keys", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
    let received = aws(
        se,
        "sqs",
        "receive-message",
        json!({"QueueUrl":url,"WaitTimeSeconds":1}),
    );
    assert_eq!(received["Messages"][0]["Body"], envelope);
    assert!(inbox.try_recv().is_err());
    server.abort();
}
