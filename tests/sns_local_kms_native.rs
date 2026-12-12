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
            .env("AWS_MOCK_DOCKER", "/nonexistent/sns-kms-docker")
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
        "AWS {service} {operation}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    if output.stdout.is_empty() {
        json!({})
    } else {
        serde_json::from_slice(&output.stdout).unwrap()
    }
}
fn count(root: &Path, storage: &str, table: &str) -> i64 {
    rusqlite::Connection::open(root.join(storage).join("state.sqlite"))
        .unwrap()
        .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
        .unwrap()
}
fn publish(endpoint: &str, topic: &str, body: &str, stage: &str) -> Value {
    aws(
        endpoint,
        "sns",
        "publish",
        json!({"TopicArn":topic,"Message":body,"MessageAttributes":{"stage":{"DataType":"String","StringValue":stage}}}),
    )
}
fn receive(endpoint: &str, url: &str, expected: &str, raw: bool, published: &Value) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let result = aws(
            endpoint,
            "sqs",
            "receive-message",
            json!({"QueueUrl":url,"MaxNumberOfMessages":10,"WaitTimeSeconds":1,"MessageAttributeNames":["All"]}),
        );
        if let Some(messages) = result["Messages"].as_array().filter(|a| !a.is_empty()) {
            assert_eq!(messages.len(), 1, "Unexpected duplicate: {messages:?}");
            let message = &messages[0];
            if raw {
                assert_eq!(message["Body"], expected);
            } else {
                let envelope: Value =
                    serde_json::from_str(message["Body"].as_str().unwrap()).unwrap();
                assert_eq!(envelope["Message"], expected);
                assert_eq!(envelope["MessageId"], published["MessageId"]);
                assert!(envelope["Signature"].is_string());
            }
            aws(
                endpoint,
                "sqs",
                "delete-message",
                json!({"QueueUrl":url,"ReceiptHandle":message["ReceiptHandle"]}),
            );
            break;
        }
        assert!(Instant::now() < deadline, "Notification was not delivered");
    }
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
#[ignore = "Requires SNS/SQS, SNS-only, SNS/SQS/KMS, KMS and STS binaries, AWS CLI and Terraform"]
async fn local_fanout_with_independent_kms_survives_terraform_restart_and_module_changes() {
    let source = std::env::var("AWS_MOCK_SNS_SQS_BINARY").unwrap();
    let kms = std::env::var("AWS_MOCK_KMS_BINARY").unwrap();
    let sts = std::env::var("AWS_MOCK_STS_BINARY").unwrap();
    let only = std::env::var("AWS_MOCK_SNS_ONLY_BINARY").unwrap();
    let full = std::env::var("AWS_MOCK_SNS_SQS_KMS_BINARY").unwrap();
    let legacy = std::env::var("AWS_MOCK_SNS_LEGACY_BINARY").ok();
    for version in ["5.100.0", "6.74.0"] {
        eprintln!("Terraform AWS {version}: local SNS/SQS with independent KMS");
        let root = Directory(
            std::env::current_dir()
                .unwrap()
                .join(".work")
                .join(format!("sns-kms-tf-{}", uuid::Uuid::new_v4())),
        );
        std::fs::create_dir_all(root.0.join("s")).unwrap();
        let (mut key_process, key_endpoints) = start(&root.0, "kms", &kms).await;
        let ke = key_endpoints["kms"].as_str().unwrap();
        let (_sts_process, sts_endpoints) = start(&root.0, "sts", &sts).await;
        std::fs::write(
            root.0.join("endpoints.json"),
            json!({"services":{"kms":ke}}).to_string(),
        )
        .unwrap();
        let (mut process, endpoints) =
            start(&root.0, "source", legacy.as_deref().unwrap_or(&source)).await;
        let se = endpoints["sns"].as_str().unwrap();
        assert_eq!(endpoints["sqs"], se);
        std::fs::write(
            root.0.join("terraform-endpoints.json"),
            json!({"services":{"sns":se,"sqs":se,"kms":ke,"sts":sts_endpoints["sts"]}}).to_string(),
        )
        .unwrap();
        let work = root.0.join("terraform");
        std::fs::create_dir_all(&work).unwrap();
        std::fs::write(
            work.join("main.tf"),
            std::fs::read_to_string("tests/terraform/sns-independent-kms/main.tf")
                .unwrap()
                .replace("= 6.74.0", &format!("= {version}")),
        )
        .unwrap();
        std::fs::copy(
            format!("tests/terraform/provider-compatibility/{version}.lock.hcl"),
            work.join(".terraform.lock.hcl"),
        )
        .unwrap();
        let mut vars = vec![
            format!(
                "-var=discovery_file={}",
                root.0.join("terraform-endpoints.json").display()
            ),
            "-var=revision=one".into(),
        ];
        terraform(&work, &["init", "-lockfile=readonly"], &vars);
        terraform(&work, &["apply", "-auto-approve"], &vars);
        terraform(&work, &["plan", "-detailed-exitcode"], &vars);
        let output: Value =
            serde_json::from_str(&terraform(&work, &["output", "-json", "resources"], &vars))
                .unwrap();
        let url = output["queue_url"].as_str().unwrap();
        let topic = output["topic"].as_str().unwrap();
        let key = output["key_arn"].as_str().unwrap();
        let published = publish(se, topic, "upgrade and native encryption 界", "one");
        if legacy.is_some() {
            tokio::time::sleep(Duration::from_millis(500)).await;
            assert_eq!(count(&root.0, "source", "sns_deliveries"), 1);
            assert_eq!(count(&root.0, "source", "messages"), 0);
            drop(process);
            let (new, current) = start(&root.0, "source", &source).await;
            process = new;
            assert_eq!(current, endpoints);
        }
        receive(
            se,
            url,
            "upgrade and native encryption 界",
            true,
            &published,
        );
        for (address, id) in [
            ("aws_kms_key.queue", output["key_id"].as_str().unwrap()),
            ("aws_kms_alias.queue", "alias/sns-queue"),
            (
                "aws_sqs_queue.events",
                "https://sqs.us-east-1.amazonaws.com/000000000000/sns-encrypted-events",
            ),
            ("aws_sns_topic.events", topic),
            (
                "aws_sns_topic_subscription.events",
                output["subscription"].as_str().unwrap(),
            ),
        ] {
            terraform(&work, &["state", "rm", address], &vars);
            terraform(&work, &["import", address, id], &vars);
            if address == "aws_sns_topic_subscription.events" {
                // These are provider-only confirmation settings, absent from SNS reads.
                // The provider's own import tests exclude both fields.
                terraform(&work, &["plan", "-out=import.tfplan"], &vars);
                let plan: Value = serde_json::from_str(&terraform(
                    &work,
                    &["show", "-json", "import.tfplan"],
                    &vars,
                ))
                .unwrap();
                let changes: Vec<_> = plan["resource_changes"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|change| change["change"]["actions"] != json!(["no-op"]))
                    .collect();
                assert_eq!(changes.len(), 1, "{plan}");
                assert_eq!(changes[0]["address"], address);
                let change = &changes[0]["change"];
                assert_eq!(change["actions"], json!(["update"]));
                let mut expected = change["before"].clone();
                assert!(expected["confirmation_timeout_in_minutes"].is_null());
                assert!(expected["endpoint_auto_confirms"].is_null());
                expected["confirmation_timeout_in_minutes"] = json!(1);
                expected["endpoint_auto_confirms"] = json!(false);
                assert_eq!(change["after"], expected);
                terraform(&work, &["apply", "-auto-approve"], &vars);
                std::fs::remove_file(work.join("import.tfplan")).unwrap();
            }
            terraform(&work, &["plan", "-detailed-exitcode"], &vars);
        }
        vars[1] = "-var=revision=two".into();
        terraform(&work, &["apply", "-auto-approve"], &vars);
        terraform(&work, &["plan", "-detailed-exitcode"], &vars);
        let published = publish(se, topic, "signed updated delivery", "two");
        receive(se, url, "signed updated delivery", false, &published);
        aws(ke, "kms", "disable-key", json!({"KeyId":key}));
        // Restart SQS to clear its reusable data key before testing a KMS failure.
        drop(process);
        let (new, current) = start(&root.0, "source", &source).await;
        process = new;
        assert_eq!(current, endpoints);
        let pending = publish(se, topic, "retained through independent restarts", "two");
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(count(&root.0, "source", "sns_deliveries"), 1);
        assert_eq!(count(&root.0, "source", "messages"), 0);
        drop(process);
        drop(key_process);
        let (new, keys) = start(&root.0, "kms", &kms).await;
        key_process = new;
        assert_eq!(keys, key_endpoints);
        let (new, current) = start(&root.0, "source", &source).await;
        process = new;
        assert_eq!(current, endpoints);
        aws(ke, "kms", "enable-key", json!({"KeyId":key}));
        receive(
            se,
            url,
            "retained through independent restarts",
            false,
            &pending,
        );
        terraform(&work, &["plan", "-detailed-exitcode"], &vars);
        let db = rusqlite::Connection::open(root.0.join("source/state.sqlite")).unwrap();
        let local_keys: i64 = db
            .query_row(
                "SELECT count(*) FROM sqlite_master WHERE name='kms_keys'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(local_keys, 0);
        drop(db);
        aws(ke, "kms", "disable-key", json!({"KeyId":key}));
        drop(process);
        let (new, current) = start(&root.0, "source", &source).await;
        process = new;
        assert_eq!(current, endpoints);
        let pending = publish(
            se,
            topic,
            "retained local owner while SQS is omitted",
            "two",
        );
        drop(process);
        let (omitted, _) = start(&root.0, "source", &only).await;
        let (remote, remote_endpoints) = start(&root.0, "remote", &source).await;
        aws(
            remote_endpoints["sqs"].as_str().unwrap(),
            "sqs",
            "create-queue",
            json!({"QueueName":"sns-encrypted-events"}),
        );
        std::fs::write(
            root.0.join("endpoints.json"),
            json!({"services":{"kms":ke,"sqs":remote_endpoints["sqs"]}}).to_string(),
        )
        .unwrap();
        aws(ke, "kms", "enable-key", json!({"KeyId":key}));
        tokio::time::sleep(Duration::from_millis(1500)).await;
        assert_eq!(count(&root.0, "source", "sns_deliveries"), 1);
        assert_eq!(count(&root.0, "remote", "messages"), 0);
        drop(omitted);
        drop(remote);
        let (_restored, current) = start(&root.0, "source", &full).await;
        assert_eq!(current["sns"], se);
        assert_eq!(current["sqs"], se);
        receive(
            se,
            url,
            "retained local owner while SQS is omitted",
            false,
            &pending,
        );
        assert_eq!(count(&root.0, "source", "kms_keys"), 0);
        let published = publish(
            se,
            topic,
            "adding KMS does not steal remote key ownership",
            "two",
        );
        receive(
            se,
            url,
            "adding KMS does not steal remote key ownership",
            false,
            &published,
        );
        terraform(&work, &["plan", "-detailed-exitcode"], &vars);
        terraform(&work, &["destroy", "-auto-approve"], &vars);
        assert_eq!(count(&root.0, "source", "sns_deliveries"), 0);
        assert_eq!(count(&root.0, "source", "sns_topics"), 0);
        assert_eq!(count(&root.0, "source", "queues"), 0);
        assert_eq!(
            aws(ke, "kms", "describe-key", json!({"KeyId":key}))["KeyMetadata"]["KeyState"],
            "PendingDeletion"
        );
        drop(key_process);
        eprintln!("Terraform AWS {version}: passed");
    }
}
