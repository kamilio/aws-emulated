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
            .env(
                "AWS_MOCK_DOCKER",
                "/nonexistent/logs-account-subscriptions-docker",
            )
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
async fn account_wide_delivery_independent_terraform_and_remote_ownership() {
    let root = Directory(std::env::current_dir().unwrap().join(".work").join(format!(
        "as-{}",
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
    call(
        &logs,
        "logs",
        "111111111111",
        "CreateLogGroup",
        json!({"logGroupName":"/cross-account/excluded"}),
    )
    .await;
    call(
        &logs,
        "logs",
        "111111111111",
        "CreateLogStream",
        json!({"logGroupName":"/cross-account/excluded","logStreamName":"app"}),
    )
    .await;
    for version in ["5.100.0", "6.74.0"] {
        eprintln!("Provider {version}: cross-account lifecycle starting");
        let work = root.0.join(format!("tf-{version}"));
        std::fs::create_dir_all(&work).unwrap();
        std::fs::write(
            work.join("main.tf"),
            std::fs::read_to_string("tests/terraform/logs-account-subscriptions/main.tf")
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
                "aws_cloudwatch_log_account_policy.receiver",
                "central:SUBSCRIPTION_FILTER_POLICY",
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
        let current_policy = call(
            &logs,
            "logs",
            "111111111111",
            "DescribeAccountPolicies",
            json!({"policyType":"SUBSCRIPTION_FILTER_POLICY"}),
        )
        .await["accountPolicies"][0]
            .clone();
        call(
            &logs,
            "logs",
            "111111111111",
            "PutAccountPolicy",
            current_policy,
        )
        .await;
        let future = format!("/cross-account/future-{version}");
        call(
            &logs,
            "logs",
            "111111111111",
            "CreateLogGroup",
            json!({"logGroupName":future}),
        )
        .await;
        call(
            &logs,
            "logs",
            "111111111111",
            "CreateLogStream",
            json!({"logGroupName":future,"logStreamName":"app"}),
        )
        .await;
        put(&logs, &future, "INFO new group still remote").await;
        put(&logs, "/cross-account/excluded", "INFO excluded").await;
        let events = records(&kinesis, "cross-account-logs", 4).await;
        assert_eq!(events.len(), 4);
        assert!(events.iter().any(|v| v["logGroup"] == future));
        assert_eq!(
            call(
                &logs,
                "logs",
                "111111111111",
                "DescribeSubscriptionFilters",
                json!({"logGroupName":future})
            )
            .await["subscriptionFilters"],
            json!([])
        );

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
    call(&logs,"logs","111111111111","PutAccountPolicy",json!({"policyName":"central","policyType":"SUBSCRIPTION_FILTER_POLICY","policyDocument":json!({"FilterPattern":"","DestinationArn":destination["arn"]}).to_string()})).await;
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

#[tokio::test]
#[ignore = "Requires standalone Logs/Lambda binaries, AWS CLI, zip and native Python; no Docker"]
async fn account_policy_captures_native_lambda_and_prevents_self_recursion() {
    let root = Directory(std::env::current_dir().unwrap().join(".work").join(format!(
        "al-{}",
        &uuid::Uuid::new_v4().simple().to_string()[..10]
    )));
    std::fs::create_dir_all(&root.0).unwrap();
    let (mut logs_process, logs) = start(&root.0, "logs", &binary("logs")).await;
    let (mut lambda_process, lambda) = start(&root.0, "lambda", &binary("lambda")).await;
    std::fs::write(
        root.0.join("endpoints.json"),
        json!({"services":{"logs":logs,"lambda":lambda}}).to_string(),
    )
    .unwrap();
    let mut sink_arn = String::new();
    for (name, code) in [
        (
            "account-source",
            "def handler(event, context):\n    print('SOURCE ' + event['message'])\n    return {'ok': True}\n",
        ),
        (
            "account-sink",
            "import base64, gzip, json\ndef handler(event, context):\n    payload=json.loads(gzip.decompress(base64.b64decode(event['awslogs']['data'])))\n    print('DELIVERED ' + json.dumps(payload))\n    return {}\n",
        ),
    ] {
        let work = root.0.join(name);
        std::fs::create_dir_all(&work).unwrap();
        std::fs::write(work.join("app.py"), code).unwrap();
        let output = Command::new("zip")
            .current_dir(&work)
            .args(["-q", "code.zip", "app.py"])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let code = STANDARD.encode(std::fs::read(work.join("code.zip")).unwrap());
        let function = aws(
            &lambda,
            "lambda",
            "create-function",
            json!({"FunctionName":name,"Runtime":"python3.12","Handler":"app.handler","Role":"arn:aws:iam::222222222222:role/function","Timeout":5,"MemorySize":128,"Code":{"ZipFile":code},"Publish":true}),
        );
        if name == "account-sink" {
            sink_arn = aws(
                &lambda,
                "lambda",
                "create-alias",
                json!({"FunctionName":name,"Name":"live","FunctionVersion":function["Version"]}),
            )["AliasArn"]
                .as_str()
                .unwrap()
                .into();
        }
    }
    aws(
        &logs,
        "logs",
        "put-account-policy",
        json!({"policyName":"all-functions","policyType":"SUBSCRIPTION_FILTER_POLICY","policyDocument":json!({"DestinationArn":sink_arn,"FilterPattern":""}).to_string()}),
    );
    let mut previous_count = 0;
    for message in ["first", "after restart"] {
        let response=reqwest::Client::new().post(format!("{lambda}/2015-03-31/functions/account-source/invocations"))
            .header("Authorization","AWS4-HMAC-SHA256 Credential=222222222222/20261204/us-east-1/lambda/aws4_request, SignedHeaders=host, Signature=local")
            .json(&json!({"message":message})).send().await.unwrap();
        assert!(response.status().is_success());
        assert!(
            response.headers().get("x-amz-function-error").is_none(),
            "{:?}",
            response.headers()
        );
        let deadline = Instant::now() + Duration::from_secs(30);
        let count = loop {
            let (status, response) = request(
                &logs,
                "logs",
                "222222222222",
                "FilterLogEvents",
                json!({"logGroupName":"/aws/lambda/account-sink","filterPattern":"DELIVERED"}),
            )
            .await;
            if status == 200 {
                let events = response["events"].as_array().unwrap();
                let envelopes: Vec<Value> = events
                    .iter()
                    .filter_map(|v| {
                        v["message"]
                            .as_str()
                            .and_then(|s| s.strip_prefix("DELIVERED "))
                    })
                    .map(|v| serde_json::from_str(v).unwrap())
                    .collect();
                assert!(
                    envelopes
                        .iter()
                        .all(|v| v["logGroup"] == "/aws/lambda/account-source"),
                    "Recursive delivery: {envelopes:?}"
                );
                let delivered = envelopes.iter().any(|v| {
                    v["logEvents"].as_array().unwrap().iter().any(|event| {
                        event["message"]
                            .as_str()
                            .unwrap()
                            .contains(&format!("SOURCE {message}"))
                    })
                });
                let logs_db = rusqlite::Connection::open(root.0.join("logs/state.sqlite")).unwrap();
                let pending: i64 = logs_db
                    .query_row("SELECT count(*) FROM logs_subscription_pending", [], |r| {
                        r.get(0)
                    })
                    .unwrap();
                let lambda_db =
                    rusqlite::Connection::open(root.0.join("lambda/state.sqlite")).unwrap();
                let invocations: i64 = lambda_db
                    .query_row("SELECT count(*) FROM lambda_events", [], |r| r.get(0))
                    .unwrap();
                if delivered && pending == 0 && invocations == 0 && envelopes.len() > previous_count
                {
                    break envelopes.len();
                }
            }
            assert!(
                Instant::now() < deadline,
                "Native function logs were not forwarded"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        tokio::time::sleep(Duration::from_secs(1)).await;
        let after = call(
            &logs,
            "logs",
            "222222222222",
            "FilterLogEvents",
            json!({"logGroupName":"/aws/lambda/account-sink","filterPattern":"DELIVERED"}),
        )
        .await;
        assert_eq!(
            after["events"].as_array().unwrap().len(),
            count,
            "Destination output recursed"
        );
        previous_count = count;
        if message == "first" {
            drop(logs_process);
            drop(lambda_process);
            let (next, address) = start(&root.0, "logs", &binary("logs")).await;
            logs_process = next;
            assert_eq!(address, logs);
            let (next, address) = start(&root.0, "lambda", &binary("lambda")).await;
            lambda_process = next;
            assert_eq!(address, lambda);
        }
    }
    aws(
        &logs,
        "logs",
        "delete-account-policy",
        json!({"policyName":"all-functions","policyType":"SUBSCRIPTION_FILTER_POLICY"}),
    );
}
