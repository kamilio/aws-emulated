#![cfg(all(feature = "eventbridge", feature = "discovery"))]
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
async fn start(root: &Path, storage: &str, binary: &str) -> (Process, Value) {
    let directory = root.join(storage);
    std::fs::create_dir_all(&directory).unwrap();
    let output = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(directory.join("server.log"))
        .unwrap();
    let mut process = Process(
        Command::new(binary)
            .args(["--bind", "127.0.0.1:0", "--data"])
            .arg(directory.join("state.sqlite"))
            .arg("--endpoint-file")
            .arg(directory.join("endpoint.json"))
            .arg("--service-endpoints")
            .arg(root.join("endpoints.json"))
            .env("AWS_MOCK_DOCKER", "/nonexistent/eventbridge-kms-docker")
            .stdout(output.try_clone().unwrap())
            .stderr(output)
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        assert!(
            process.0.try_wait().unwrap().is_none(),
            "{}",
            std::fs::read_to_string(directory.join("server.log")).unwrap()
        );
        if let Ok(bytes) = std::fs::read(directory.join("endpoint.json")) {
            if let Ok(doc) = serde_json::from_slice::<Value>(&bytes) {
                if doc["pid"] == process.0.id() {
                    return (process, doc["services"].clone());
                }
            }
        }
        assert!(Instant::now() < deadline, "Startup timed out");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
async fn call(endpoint: &str, action: &str, input: Value) -> Value {
    let response = reqwest::Client::new()
        .post(endpoint)
        .header("x-amz-target", action)
        .json(&input)
        .send()
        .await
        .unwrap();
    let status = response.status();
    let body = response.text().await.unwrap();
    assert!(status.is_success(), "{action}: {status} {body}");
    serde_json::from_str(&body).unwrap()
}
fn db(root: &Path) -> rusqlite::Connection {
    rusqlite::Connection::open(root.join("source/state.sqlite")).unwrap()
}
fn count(root: &Path, table: &str) -> i64 {
    db(root)
        .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
        .unwrap()
}
async fn wait(mut predicate: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !predicate() {
        assert!(Instant::now() < deadline, "Delivery did not converge");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
fn discover(root: &Path, endpoints: Value) {
    std::fs::write(
        root.join("endpoints.new"),
        json!({"services":endpoints}).to_string(),
    )
    .unwrap();
    std::fs::rename(root.join("endpoints.new"), root.join("endpoints.json")).unwrap();
}
async fn queue(endpoint: &str, name: &str, key: Option<&str>) -> (String, String) {
    let mut input = json!({"QueueName":name});
    if let Some(key) = key {
        input["Attributes"] = json!({"KmsMasterKeyId":key});
    }
    let url = call(endpoint, "AmazonSQS.CreateQueue", input).await["QueueUrl"]
        .as_str()
        .unwrap()
        .to_owned();
    let arn = call(
        endpoint,
        "AmazonSQS.GetQueueAttributes",
        json!({"QueueUrl":url,"AttributeNames":["QueueArn"]}),
    )
    .await["Attributes"]["QueueArn"]
        .as_str()
        .unwrap()
        .to_owned();
    (url, arn)
}
async fn target(endpoint: &str, arn: &str, dead: Option<&str>) {
    let mut target = json!({"Id":"queue","Arn":arn,"InputPath":"$.detail"});
    if let Some(dead) = dead {
        target["DeadLetterConfig"] = json!({"Arn":dead});
    }
    assert_eq!(
        call(
            endpoint,
            "AWSEvents.PutTargets",
            json!({"Rule":"events","Targets":[target]})
        )
        .await["FailedEntryCount"],
        0
    );
}
async fn publish(endpoint: &str, bus: &str, source: &str, detail: Value) -> String {
    let result=call(endpoint,"AWSEvents.PutEvents",json!({"Entries":[{"Source":source,"DetailType":"test","EventBusName":bus,"Detail":detail.to_string()}]})).await;
    assert_eq!(result["FailedEntryCount"], 0);
    result["Entries"][0]["EventId"].as_str().unwrap().to_owned()
}
async fn receive(endpoint: &str, url: &str) -> Value {
    let result=call(endpoint,"AmazonSQS.ReceiveMessage",json!({"QueueUrl":url,"WaitTimeSeconds":5,"MaxNumberOfMessages":10,"MessageAttributeNames":["All"]})).await;
    let messages = result["Messages"].as_array().unwrap();
    assert_eq!(messages.len(), 1, "{result}");
    call(
        endpoint,
        "AmazonSQS.DeleteMessage",
        json!({"QueueUrl":url,"ReceiptHandle":messages[0]["ReceiptHandle"]}),
    )
    .await;
    messages[0].clone()
}
#[tokio::test]
#[ignore = "Requires minimal EventBridge/SQS, EventBridge, SQS and KMS executables plus a build adding KMS"]
async fn independent_key_outages_restarts_module_changes_and_terminal_dead_letters() {
    let source = std::env::var("AWS_MOCK_EVENTS_SQS_BINARY").unwrap();
    let only = std::env::var("AWS_MOCK_EVENTS_BINARY").unwrap();
    let full = std::env::var("AWS_MOCK_EVENTS_KMS_BINARY").unwrap();
    let sqs = std::env::var("AWS_MOCK_SQS_BINARY").unwrap();
    let kms = std::env::var("AWS_MOCK_KMS_BINARY").unwrap();
    let root = Directory(
        std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("events-kms-native-{}", uuid::Uuid::new_v4())),
    );
    std::fs::create_dir_all(&root.0).unwrap();
    let (key_process, keys) = start(&root.0, "kms", &kms).await;
    let ke = keys["kms"].as_str().unwrap();
    discover(&root.0, keys.clone());
    let key = call(ke, "TrentService.CreateKey", json!({})).await["KeyMetadata"]["Arn"]
        .as_str()
        .unwrap()
        .to_owned();
    let (process, endpoints) = start(&root.0, "source", &source).await;
    assert_eq!(endpoints.as_object().unwrap().len(), 2);
    let se = endpoints["events"].as_str().unwrap();
    assert_eq!(endpoints["sqs"], se);
    let (url, arn) = queue(se, "events", Some(&key)).await;
    let (dead_url, dead) = queue(se, "dead", Some(&key)).await;
    call(
        se,
        "AWSEvents.PutRule",
        json!({"Name":"events","EventPattern":"{\"source\":[\"kms.test\"]}"}),
    )
    .await;
    target(se, &arn, None).await;
    publish(se, "default", "kms.test", json!({"phase":"baseline"})).await;
    wait(|| count(&root.0, "messages") == 1).await;
    let (cipher, metadata): (String, String) = db(&root.0)
        .query_row("SELECT body,encryption FROM messages", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .unwrap();
    assert!(!cipher.contains("baseline"));
    assert_eq!(
        serde_json::from_str::<Value>(&metadata).unwrap()["Remote"],
        true
    );
    assert_eq!(
        serde_json::from_str::<Value>(receive(se, &url).await["Body"].as_str().unwrap()).unwrap(),
        json!({"phase":"baseline"})
    );
    let local_keys: bool = db(&root.0)
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='kms_keys')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(!local_keys);

    discover(&root.0, json!({}));
    publish(se, "default", "kms.test", json!({"phase":"retained owner"})).await;
    wait(||db(&root.0).query_row("SELECT EXISTS(SELECT 1 FROM eventbridge_deliveries WHERE last_error LIKE '%ServiceDisabled%')",[],|r|r.get::<_,bool>(0)).unwrap()).await;
    drop(process);
    drop(key_process);
    let (_key_process, new_keys) = start(&root.0, "kms", &kms).await;
    assert_eq!(keys, new_keys);
    let (_remote, remote) = start(&root.0, "remote", &sqs).await;
    let (remote_url, _) = queue(remote["sqs"].as_str().unwrap(), "events", None).await;
    discover(&root.0, json!({"kms":ke,"sqs":remote["sqs"]}));
    let (omitted, current) = start(&root.0, "source", &only).await;
    assert_eq!(current["events"], se);
    wait(||db(&root.0).query_row("SELECT EXISTS(SELECT 1 FROM eventbridge_deliveries WHERE last_error LIKE '%retained local SQS%')",[],|r|r.get::<_,bool>(0)).unwrap()).await;
    assert_eq!(count(&root.0, "eventbridge_deliveries"), 1);
    assert_eq!(count(&root.0, "messages"), 0);
    let wrong = call(
        remote["sqs"].as_str().unwrap(),
        "AmazonSQS.ReceiveMessage",
        json!({"QueueUrl":remote_url}),
    )
    .await;
    assert!(wrong["Messages"].as_array().is_none_or(|v| v.is_empty()));
    drop(omitted);
    let (process, current) = start(&root.0, "source", &full).await;
    assert_eq!(current["events"], se);
    assert_eq!(current["sqs"], se);
    assert_eq!(
        serde_json::from_str::<Value>(receive(se, &url).await["Body"].as_str().unwrap()).unwrap(),
        json!({"phase":"retained owner"})
    );
    assert_eq!(count(&root.0, "kms_keys"), 0);

    // Once terminal, key recovery or recreating the original queue must not resend it.
    let missing = "arn:aws:sqs:us-east-1:000000000000:missing";
    target(se, missing, Some(&dead)).await;
    call(ke, "TrentService.DisableKey", json!({"KeyId":key})).await;
    let id = publish(se, "default", "kms.test", json!({"phase":"dead letter"})).await;
    wait(||db(&root.0).query_row("SELECT EXISTS(SELECT 1 FROM eventbridge_deliveries WHERE terminal_error IS NOT NULL AND last_error LIKE '%KmsDisabled%')",[],|r|r.get::<_,bool>(0)).unwrap()).await;
    drop(process);
    call(ke, "TrentService.EnableKey", json!({"KeyId":key})).await;
    db(&root.0)
        .execute("UPDATE eventbridge_deliveries SET available=0", [])
        .unwrap();
    let (_process, current) = start(&root.0, "source", &source).await;
    assert_eq!(current, endpoints);
    let (missing_url, _) = queue(se, "missing", None).await;
    let message = receive(se, &dead_url).await;
    assert_eq!(
        serde_json::from_str::<Value>(message["Body"].as_str().unwrap()).unwrap()["id"],
        id
    );
    assert_eq!(
        message["MessageAttributes"]["ERROR_CODE"]["StringValue"],
        "NO_RESOURCE"
    );
    assert_eq!(
        message["MessageAttributes"]["RETRY_ATTEMPTS"]["StringValue"],
        "0"
    );
    assert!(
        call(
            se,
            "AmazonSQS.ReceiveMessage",
            json!({"QueueUrl":missing_url})
        )
        .await["Messages"]
            .as_array()
            .is_none_or(|v| v.is_empty())
    );
    wait(|| count(&root.0, "eventbridge_deliveries") == 0).await;
}

fn terraform(work: &Path, args: &[&str], variables: &[String]) -> String {
    let mut cmd = Command::new(std::env::current_dir().unwrap().join(".tools/terraform"));
    cmd.current_dir(work)
        .arg(args[0])
        .env("TMPDIR", work.parent().unwrap().join("s"));
    if matches!(args[0], "init" | "apply" | "plan" | "import" | "destroy") {
        cmd.args(["-input=false", "-no-color"]);
        if args[0] != "init" {
            cmd.args(variables);
        }
    }
    let output = cmd.args(&args[1..]).output().unwrap();
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.status.success(), "Terraform {args:?}: {text}");
    text
}
#[tokio::test]
#[ignore = "Requires EventBridge/SQS, KMS, SNS and STS executables and Terraform"]
async fn terraform_encrypted_targets_import_update_restart_and_destroy() {
    let source = std::env::var("AWS_MOCK_EVENTS_SQS_BINARY").unwrap();
    for version in ["6.74.0", "5.100.0"] {
        let root = Directory(
            std::env::current_dir()
                .unwrap()
                .join(".work")
                .join(format!("ebtf-{}", uuid::Uuid::new_v4())),
        );
        std::fs::create_dir_all(root.0.join("s")).unwrap();
        let mut children = Vec::new();
        let mut endpoints = json!({});
        for service in ["kms", "sns", "sts"] {
            let binary =
                std::env::var(format!("AWS_MOCK_{}_BINARY", service.to_uppercase())).unwrap();
            let (process, found) = start(&root.0, service, &binary).await;
            endpoints
                .as_object_mut()
                .unwrap()
                .extend(found.as_object().unwrap().clone());
            children.push((service, binary, process, found));
        }
        discover(&root.0, endpoints.clone());
        let (process, found) = start(&root.0, "source", &source).await;
        endpoints
            .as_object_mut()
            .unwrap()
            .extend(found.as_object().unwrap().clone());
        discover(&root.0, endpoints.clone());
        let se = endpoints["events"].as_str().unwrap();
        let ke = endpoints["kms"].as_str().unwrap();
        let work = root.0.join("terraform");
        std::fs::create_dir_all(&work).unwrap();
        std::fs::write(
            work.join("main.tf"),
            std::fs::read_to_string("tests/terraform/eventbridge/main.tf")
                .unwrap()
                .replace("= 6.70.0", &format!("= {version}")),
        )
        .unwrap();
        std::fs::copy(
            format!("tests/terraform/provider-compatibility/{version}.lock.hcl"),
            work.join(".terraform.lock.hcl"),
        )
        .unwrap();
        let mut vars = vec![
            format!("-var=endpoint={se}"),
            format!("-var=service_endpoints={endpoints}"),
            "-var=encrypt_queues=true".into(),
        ];
        terraform(&work, &["init", "-lockfile=readonly"], &vars);
        terraform(&work, &["apply", "-auto-approve"], &vars);
        terraform(&work, &["plan", "-detailed-exitcode"], &vars);
        let outputs: Value =
            serde_json::from_str(&terraform(&work, &["output", "-json"], &vars)).unwrap();
        let url = outputs["queue_url"]["value"].as_str().unwrap();
        let forwarded = outputs["forwarded_queue_url"]["value"].as_str().unwrap();
        let dead = outputs["dead_queue_url"]["value"].as_str().unwrap();
        let key = outputs["queue_key_arn"]["value"].as_str().unwrap();
        publish(
            se,
            "application",
            "application",
            json!({"order":42,"amount":7}),
        )
        .await;
        wait(|| count(&root.0, "messages") == 2).await;
        let encrypted: i64 = db(&root.0)
            .query_row(
                "SELECT count(*) FROM messages WHERE json_extract(encryption,'$.Remote')=1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(encrypted, 2);
        assert_eq!(
            serde_json::from_str::<Value>(receive(se, url).await["Body"].as_str().unwrap())
                .unwrap(),
            json!({"order":42,"amount":7,"environment":"development"})
        );
        assert_eq!(
            serde_json::from_str::<Value>(receive(se, forwarded).await["Body"].as_str().unwrap())
                .unwrap(),
            json!({"order":42,"amount":7})
        );
        for (address, id) in [
            ("aws_cloudwatch_event_bus.app", "application"),
            ("aws_cloudwatch_event_rule.orders", "application/orders"),
            (
                "aws_cloudwatch_event_target.queue",
                "application/orders/orders-queue",
            ),
            (
                "aws_cloudwatch_event_target.scheduled",
                "scheduled/scheduled-queue",
            ),
            (
                "aws_sqs_queue.orders",
                "https://sqs.us-east-1.amazonaws.com/000000000000/event-orders",
            ),
            (
                "aws_sqs_queue.dead",
                "https://sqs.us-east-1.amazonaws.com/000000000000/event-dead-letters",
            ),
            (
                "aws_sqs_queue.forwarded",
                "https://sqs.us-east-1.amazonaws.com/000000000000/event-forwarded",
            ),
            ("aws_kms_key.queues[0]", key),
        ] {
            terraform(&work, &["state", "rm", address], &vars);
            terraform(&work, &["import", address, id], &vars);
            if address == "aws_sqs_queue.orders" {
                // The provider retains the canonical import URL as resource identity.
                // Import its separate policy with that same ID before checking drift.
                terraform(
                    &work,
                    &["state", "rm", "aws_sqs_queue_policy.orders"],
                    &vars,
                );
                terraform(&work, &["import", "aws_sqs_queue_policy.orders", id], &vars);
            }
            terraform(&work, &["plan", "-detailed-exitcode"], &vars);
        }
        vars.push("-var=environment=staging".into());
        vars.push("-var=event_source=application.new".into());
        terraform(&work, &["apply", "-auto-approve"], &vars);
        // Missing key discovery retains all accepted delivery snapshots across restarts.
        discover(
            &root.0,
            json!({"sns":endpoints["sns"],"sts":endpoints["sts"]}),
        );
        publish(
            se,
            "application",
            "application.new",
            json!({"order":43,"amount":8}),
        )
        .await;
        wait(||db(&root.0).query_row("SELECT count(*) FROM eventbridge_deliveries WHERE last_error LIKE '%ServiceDisabled%'",[],|r|r.get::<_,i64>(0)).unwrap()==2).await;
        drop(process);
        let mut restarted = Vec::new();
        for (service, binary, process, previous) in children {
            drop(process);
            let (process, current) = start(&root.0, service, &binary).await;
            assert_eq!(current, previous);
            restarted.push(process);
        }
        let (_process, current) = start(&root.0, "source", &source).await;
        assert_eq!(current, found);
        discover(&root.0, endpoints.clone());
        assert_eq!(
            serde_json::from_str::<Value>(receive(se, url).await["Body"].as_str().unwrap())
                .unwrap(),
            json!({"order":43,"amount":8,"environment":"staging"})
        );
        assert_eq!(
            serde_json::from_str::<Value>(receive(se, forwarded).await["Body"].as_str().unwrap())
                .unwrap(),
            json!({"order":43,"amount":8})
        );
        terraform(&work, &["plan", "-detailed-exitcode"], &vars);
        // Exercise the encrypted scheduled target as well as event-pattern routing.
        db(&root.0)
            .execute("UPDATE eventbridge_schedules SET due=0", [])
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(receive(se, url).await["Body"].as_str().unwrap())
                .unwrap(),
            json!({"scheduled":true,"environment":"staging"})
        );
        // Delete the target queue externally; its original event must reach the encrypted DLQ.
        call(se, "AmazonSQS.DeleteQueue", json!({"QueueUrl":url})).await;
        let id = publish(
            se,
            "application",
            "application.new",
            json!({"order":44,"amount":9}),
        )
        .await;
        let message = receive(se, dead).await;
        assert_eq!(
            serde_json::from_str::<Value>(message["Body"].as_str().unwrap()).unwrap()["id"],
            id
        );
        assert_eq!(
            message["MessageAttributes"]["ERROR_CODE"]["StringValue"],
            "NO_RESOURCE"
        );
        receive(se, forwarded).await;
        terraform(&work, &["apply", "-auto-approve"], &vars);
        terraform(&work, &["plan", "-detailed-exitcode"], &vars);
        terraform(&work, &["destroy", "-auto-approve"], &vars);
        assert_eq!(count(&root.0, "queues"), 0);
        assert_eq!(count(&root.0, "eventbridge_deliveries"), 0);
        assert_eq!(
            call(ke, "TrentService.DescribeKey", json!({"KeyId":key})).await["KeyMetadata"]["KeyState"],
            "PendingDeletion"
        );
        eprintln!("Terraform AWS {version}: encrypted EventBridge lifecycle passed");
    }
}
