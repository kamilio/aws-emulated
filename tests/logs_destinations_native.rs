#![cfg(all(feature = "logs", feature = "discovery"))]
use base64::{Engine, engine::general_purpose::STANDARD};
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
fn binary(service: &str) -> String {
    std::env::var(format!("AWS_MOCK_{}_BINARY", service.to_uppercase())).unwrap()
}
async fn start(root: &Path, service: &str, binary: &str) -> (Process, String) {
    let dir = root.join(service);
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
            .arg(root.join("endpoints.json"))
            .env("AWS_MOCK_DOCKER", "/nonexistent/logs-cross-account-docker")
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        assert!(
            process.0.try_wait().unwrap().is_none(),
            "{}",
            std::fs::read_to_string(dir.join("server.log")).unwrap()
        );
        if let Ok(bytes) = std::fs::read(dir.join("endpoint.json")) {
            if let Ok(doc) = serde_json::from_slice::<Value>(&bytes) {
                if doc["pid"] == process.0.id() {
                    return (process, doc["services"][service].as_str().unwrap().into());
                }
            }
        }
        assert!(Instant::now() < deadline, "startup timed out");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
async fn request(
    endpoint: &str,
    service: &str,
    account: &str,
    action: &str,
    input: Value,
) -> (u16, Value) {
    let prefix = match service {
        "logs" => "Logs_20140328",
        "kinesis" => "Kinesis_20131202",
        "firehose" => "Firehose_20150804",
        _ => panic!("service"),
    };
    let response=reqwest::Client::new().post(endpoint).header("Content-Type","application/x-amz-json-1.1").header("X-Amz-Target",format!("{prefix}.{action}"))
        .header("Authorization",format!("AWS4-HMAC-SHA256 Credential={account}/20261204/us-east-1/{service}/aws4_request, SignedHeaders=host, Signature=local"))
        .json(&input).send().await.unwrap();
    let status = response.status().as_u16();
    let body = response.text().await.unwrap();
    (
        status,
        serde_json::from_str(&body).unwrap_or_else(|_| panic!("{body}")),
    )
}
async fn call(endpoint: &str, service: &str, account: &str, action: &str, input: Value) -> Value {
    let (status, body) = request(endpoint, service, account, action, input).await;
    assert_eq!(status, 200, "{action}: {body}");
    body
}
async fn put(endpoint: &str, group: &str, message: &str) {
    call(endpoint,"logs","111111111111","PutLogEvents",json!({"logGroupName":group,"logStreamName":"app","logEvents":[{"timestamp":chrono::Utc::now().timestamp_millis(),"message":message}]})).await;
}
async fn records(endpoint: &str, stream: &str, minimum: usize) -> Vec<Value> {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let token=call(endpoint,"kinesis","222222222222","GetShardIterator",json!({"StreamName":stream,"ShardId":"shardId-000000000000","ShardIteratorType":"TRIM_HORIZON"})).await["ShardIterator"].clone();
        let page = call(
            endpoint,
            "kinesis",
            "222222222222",
            "GetRecords",
            json!({"ShardIterator":token}),
        )
        .await;
        let records: Vec<Value> = page["Records"]
            .as_array()
            .unwrap()
            .iter()
            .map(|record| {
                let bytes = STANDARD.decode(record["Data"].as_str().unwrap()).unwrap();
                serde_json::from_reader(flate2::read::GzDecoder::new(bytes.as_slice())).unwrap()
            })
            .collect();
        if records.len() >= minimum {
            return records;
        }
        assert!(
            Instant::now() < deadline,
            "Expected {minimum} records, got {records:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}
fn aws(endpoint: &str, service: &str, action: &str, input: Value) -> Value {
    let output = Command::new("aws")
        .args([
            "--endpoint-url",
            endpoint,
            "--region",
            "us-east-1",
            service,
            action,
            "--cli-input-json",
            &input.to_string(),
            "--output",
            "json",
        ])
        .env("AWS_ACCESS_KEY_ID", "222222222222")
        .env("AWS_SECRET_ACCESS_KEY", "test")
        .env_remove("AWS_SESSION_TOKEN")
        .env("AWS_PAGER", "")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{action}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    if output.stdout.is_empty() {
        json!({})
    } else {
        serde_json::from_slice(&output.stdout).unwrap()
    }
}
fn terraform(work: &Path, args: &[&str]) -> String {
    let mut cmd = Command::new(std::env::current_dir().unwrap().join(".tools/terraform"));
    cmd.current_dir(work)
        .arg(args[0])
        .env("TMPDIR", work.parent().unwrap().join("s"));
    if matches!(args[0], "init" | "apply" | "plan" | "import" | "destroy") {
        cmd.args(["-input=false", "-no-color"]);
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
#[ignore = "Requires standalone Logs/Kinesis/Firehose/S3/IAM/STS binaries, mixed Logs binary, AWS CLI and Terraform"]
async fn independent_cross_account_delivery_and_terraform_lifecycles() {
    let root = Directory(std::env::current_dir().unwrap().join(".work").join(format!(
        "lx-{}",
        &uuid::Uuid::new_v4().simple().to_string()[..10]
    )));
    std::fs::create_dir_all(root.0.join("s")).unwrap();
    let (mut logs_process, logs) = start(&root.0, "logs", &binary("logs")).await;
    let (mut kinesis_process, kinesis) = start(&root.0, "kinesis", &binary("kinesis")).await;
    let (_firehose_process, firehose) = start(&root.0, "firehose", &binary("firehose")).await;
    let (_s3_process, s3) = start(&root.0, "s3", &binary("s3")).await;
    let (_iam_process, iam) = start(&root.0, "iam", &binary("iam")).await;
    let (_sts_process, sts) = start(&root.0, "sts", &binary("sts")).await;
    let endpoints =
        json!({"logs":logs,"kinesis":kinesis,"firehose":firehose,"s3":s3,"iam":iam,"sts":sts});
    std::fs::write(
        root.0.join("endpoints.json"),
        json!({"services":endpoints}).to_string(),
    )
    .unwrap();
    for version in ["5.100.0", "6.74.0"] {
        eprintln!("Provider {version}: cross-account lifecycle starting");
        let work = root.0.join(format!("tf-{version}"));
        std::fs::create_dir_all(&work).unwrap();
        std::fs::write(
            work.join("main.tf"),
            std::fs::read_to_string("tests/terraform/logs-cross-account/main.tf")
                .unwrap()
                .replace("= 6.74.0", &format!("= {version}")),
        )
        .unwrap();
        std::fs::copy(
            format!("tests/terraform/provider-compatibility/{version}.lock.hcl"),
            work.join(".terraform.lock.hcl"),
        )
        .unwrap();
        std::fs::write(
            work.join("local.auto.tfvars.json"),
            json!({"endpoints":endpoints}).to_string(),
        )
        .unwrap();
        terraform(&work, &["init", "-lockfile=readonly"]);
        terraform(&work, &["apply", "-auto-approve"]);
        assert!(terraform(&work, &["plan", "-detailed-exitcode"]).contains("No changes"));
        put(&logs, "/cross-account/application", "ERROR first").await;
        let first = records(&kinesis, "cross-account-logs", 1).await;
        assert_eq!(first[0]["owner"], "111111111111");
        assert_eq!(first[0]["logEvents"][0]["message"], "ERROR first");
        assert_eq!(
            request(
                &kinesis,
                "kinesis",
                "111111111111",
                "DescribeStreamSummary",
                json!({"StreamName":"cross-account-logs"})
            )
            .await
            .1["__type"],
            "ResourceNotFoundException"
        );
        for (resource, id) in [
            (
                "aws_cloudwatch_log_destination.receiver",
                "cross-account-logs",
            ),
            (
                "aws_cloudwatch_log_destination_policy.sender",
                "cross-account-logs",
            ),
            (
                "aws_cloudwatch_log_subscription_filter.receiver",
                "/cross-account/application|central",
            ),
        ] {
            terraform(&work, &["state", "rm", resource]);
            terraform(&work, &["import", resource, id]);
        }
        assert!(terraform(&work, &["plan", "-detailed-exitcode"]).contains("No changes"));
        std::fs::write(
            work.join("local.auto.tfvars.json"),
            json!({"endpoints":endpoints,"updated":true}).to_string(),
        )
        .unwrap();
        terraform(&work, &["apply", "-auto-approve"]);
        // Pending remote batches and their ownership survive both source and target crashes.
        drop(kinesis_process);
        put(
            &logs,
            "/cross-account/application",
            "INFO queued during outage",
        )
        .await;
        let db = rusqlite::Connection::open(root.0.join("logs/state.sqlite")).unwrap();
        assert!(
            db.query_row("SELECT count(*) FROM logs_subscription_pending", [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap()
                > 0
        );
        drop(db);
        drop(logs_process);
        let (new_logs, address) = start(&root.0, "logs", &binary("logs_combined")).await;
        logs_process = new_logs;
        assert_eq!(address, logs);
        let (new_kinesis, address) = start(&root.0, "kinesis", &binary("kinesis")).await;
        kinesis_process = new_kinesis;
        assert_eq!(address, kinesis);
        let delivered = records(&kinesis, "cross-account-logs", 2).await;
        assert!(
            delivered
                .iter()
                .any(|v| v["logEvents"][0]["message"] == "INFO queued during outage")
        );
        // Adding the Kinesis module must not redirect saved remote bindings into an empty local catalog.
        let current =
            aws(&logs, "logs", "describe-destinations", json!({}))["destinations"][0].clone();
        aws(
            &logs,
            "logs",
            "put-destination",
            json!({"destinationName":current["destinationName"],"targetArn":current["targetArn"],"roleArn":current["roleArn"]}),
        );
        put(&logs, "/cross-account/application", "INFO still remote").await;
        records(&kinesis, "cross-account-logs", 3).await;
        drop(logs_process);
        let (new_logs, address) = start(&root.0, "logs", &binary("logs")).await;
        logs_process = new_logs;
        assert_eq!(address, logs);
        assert!(terraform(&work, &["plan", "-detailed-exitcode"]).contains("No changes"));
        terraform(&work, &["destroy", "-auto-approve"]);
        assert_eq!(
            aws(&logs, "logs", "describe-destinations", json!({}))["destinations"],
            json!([])
        );
        eprintln!(
            "Provider {version}: cross-account delivery, imports, update, outage/restart and destroy passed"
        );
    }
    // Firehose is also a real cross-account target, delivering compressed Logs envelopes into independent S3.
    aws(
        &s3,
        "s3api",
        "create-bucket",
        json!({"Bucket":"cross-account-firehose"}),
    );
    let stream=call(&firehose,"firehose","222222222222","CreateDeliveryStream",json!({"DeliveryStreamName":"cross-account-firehose","ExtendedS3DestinationConfiguration":{"BucketARN":"arn:aws:s3:::cross-account-firehose","RoleARN":"arn:aws:iam::222222222222:role/firehose","BufferingHints":{"IntervalInSeconds":1,"SizeInMBs":1}}})).await["DeliveryStreamARN"].clone();
    let destination=aws(&logs,"logs","put-destination",json!({"destinationName":"firehose","targetArn":stream,"roleArn":"arn:aws:iam::222222222222:role/logs"}))["destination"].clone();
    aws(
        &logs,
        "logs",
        "put-destination-policy",
        json!({"destinationName":"firehose","accessPolicy":json!({"Statement":[{"Effect":"Allow","Principal":{"AWS":"111111111111"},"Action":"logs:PutSubscriptionFilter","Resource":destination["arn"]}]}).to_string()}),
    );
    call(
        &logs,
        "logs",
        "111111111111",
        "CreateLogGroup",
        json!({"logGroupName":"firehose"}),
    )
    .await;
    call(
        &logs,
        "logs",
        "111111111111",
        "CreateLogStream",
        json!({"logGroupName":"firehose","logStreamName":"app"}),
    )
    .await;
    call(&logs,"logs","111111111111","PutSubscriptionFilter",json!({"logGroupName":"firehose","filterName":"central","filterPattern":"","destinationArn":destination["arn"]})).await;
    put(&logs, "firehose", "real cross-account Firehose").await;
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let objects = aws(
            &s3,
            "s3api",
            "list-objects-v2",
            json!({"Bucket":"cross-account-firehose"}),
        );
        if let Some(key) = objects["Contents"][0]["Key"].as_str() {
            let response=reqwest::Client::new().get(format!("{s3}/cross-account-firehose/{key}"))
                .header("Authorization","AWS4-HMAC-SHA256 Credential=222222222222/20261204/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=local").send().await.unwrap();
            assert!(response.status().is_success());
            let bytes = response.bytes().await.unwrap();
            let envelope: Value =
                serde_json::from_reader(flate2::read::GzDecoder::new(bytes.as_ref())).unwrap();
            assert_eq!(envelope["owner"], "111111111111");
            assert_eq!(
                envelope["logEvents"][0]["message"],
                "real cross-account Firehose"
            );
            break;
        }
        assert!(Instant::now() < deadline, "Firehose did not deliver");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}
