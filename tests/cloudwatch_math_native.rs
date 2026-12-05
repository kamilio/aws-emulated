#![cfg(all(feature = "cloudwatch", feature = "discovery"))]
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
async fn start(root: &Path, service: &str) -> (Process, String) {
    let directory = root.join(service);
    std::fs::create_dir_all(&directory).unwrap();
    let output = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(directory.join("server.log"))
        .unwrap();
    let binary = std::env::var(format!("AWS_MOCK_{}_BINARY", service.to_uppercase())).unwrap();
    let mut process = Process(
        Command::new(binary)
            .args(["--bind", "127.0.0.1:0", "--data"])
            .arg(directory.join("state.sqlite"))
            .arg("--endpoint-file")
            .arg(directory.join("endpoint.json"))
            .arg("--service-endpoints")
            .arg(root.join("endpoints.json"))
            .env("DOCKER_HOST", "unix:///nonexistent/docker.sock")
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
                    return (process, doc["services"][service].as_str().unwrap().into());
                }
            }
        }
        assert!(Instant::now() < deadline, "Service startup timed out");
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
        "AWS {operation}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    if output.stdout.is_empty() {
        json!({})
    } else {
        serde_json::from_slice(&output.stdout).unwrap()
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

fn info(endpoint: &str) -> Value {
    aws(
        endpoint,
        "cloudwatch",
        "describe-alarms",
        json!({"AlarmNames":["application-error-rate"]}),
    )["MetricAlarms"][0]
        .clone()
}
async fn state(endpoint: &str, expected: &str) {
    let until = Instant::now() + Duration::from_secs(30);
    loop {
        let alarm = info(endpoint);
        if alarm["StateValue"] == expected {
            return;
        }
        assert!(Instant::now() < until, "{alarm}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}
fn message(endpoint: &str, url: &Value) -> Value {
    let until = Instant::now() + Duration::from_secs(30);
    loop {
        let result = aws(
            endpoint,
            "sqs",
            "receive-message",
            json!({"QueueUrl":url,"WaitTimeSeconds":1,"MaxNumberOfMessages":10}),
        );
        if let Some(items) = result["Messages"].as_array().filter(|a| !a.is_empty()) {
            assert_eq!(items.len(), 1, "{result}");
            let envelope: Value = serde_json::from_str(items[0]["Body"].as_str().unwrap()).unwrap();
            let payload = serde_json::from_str(envelope["Message"].as_str().unwrap()).unwrap();
            aws(
                endpoint,
                "sqs",
                "delete-message",
                json!({"QueueUrl":url,"ReceiptHandle":items[0]["ReceiptHandle"]}),
            );
            return payload;
        }
        assert!(Instant::now() < until, "Alarm notification did not arrive");
    }
}
fn fields(value: &Value, prefix: &str, output: &mut Vec<(String, String)>) {
    match value {
        Value::Object(map) => {
            for (key, value) in map {
                fields(
                    value,
                    &if prefix.is_empty() {
                        key.clone()
                    } else {
                        format!("{prefix}.{key}")
                    },
                    output,
                )
            }
        }
        Value::Array(values) => {
            for (index, value) in values.iter().enumerate() {
                fields(value, &format!("{prefix}.member.{}", index + 1), output)
            }
        }
        Value::String(value) => output.push((prefix.into(), value.clone())),
        value => output.push((prefix.into(), value.to_string())),
    }
}
async fn protocols(endpoint: &str) {
    let metrics = json!([{"Id":"rate","Expression":"100 * errors / requests","ReturnData":true,"Period":300,"Label":"Error <rate> & requests"},
        {"Id":"errors","ReturnData":false,"AccountId":"000000000000","Label":"Errors","MetricStat":{"Metric":{"Namespace":"AWS/ApiGateway","MetricName":"5xx","Dimensions":[{"Name":"ApiName","Value":"api<&>"},{"Name":"Stage","Value":"test"}]},"Period":300,"Stat":"Sum","Unit":"Count"}},
        {"Id":"requests","ReturnData":false,"MetricStat":{"Metric":{"Namespace":"AWS/ApiGateway","MetricName":"Count"},"Period":300,"Stat":"Sum"}}]);
    let config = json!({"AlarmName":"protocol-math","Metrics":metrics,"EvaluationPeriods":2,"Threshold":5,"ComparisonOperator":"GreaterThanThreshold"});
    for query in [false, true] {
        let client = reqwest::Client::new();
        let mut request = client.post(endpoint).header(
            "Authorization",
            "AWS4-HMAC-SHA256 Credential=test/20261205/us-east-1/monitoring/aws4_request",
        );
        if query {
            let mut values = vec![
                ("Action".into(), "PutMetricAlarm".into()),
                ("Version".into(), "2010-08-01".into()),
            ];
            fields(&config, "", &mut values);
            request = request.form(&values);
        } else {
            request = request
                .header(
                    "X-Amz-Target",
                    "GraniteServiceVersion20100801.PutMetricAlarm",
                )
                .json(&config);
        }
        let response = request.send().await.unwrap();
        let status = response.status();
        let body = response.text().await.unwrap();
        assert!(status.is_success(), "{body}");
        let alarm = aws(
            endpoint,
            "cloudwatch",
            "describe-alarms",
            json!({"AlarmNames":["protocol-math"]}),
        )["MetricAlarms"][0]
            .clone();
        assert_eq!(alarm["Metrics"], metrics);
        for key in [
            "Period",
            "MetricName",
            "Namespace",
            "Statistic",
            "Unit",
            "Dimensions",
        ] {
            assert!(alarm.get(key).is_none(), "{key}");
        }
        let response = client
            .post(endpoint)
            .header(
                "Authorization",
                "AWS4-HMAC-SHA256 Credential=test/20261205/us-east-1/monitoring/aws4_request",
            )
            .form(&[
                ("Action", "DescribeAlarms"),
                ("Version", "2010-08-01"),
                ("AlarmNames.member.1", "protocol-math"),
            ])
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        let xml = roxmltree::Document::parse(&response).unwrap();
        assert_eq!(
            xml.descendants()
                .find(|n| n.has_tag_name("Metrics"))
                .unwrap()
                .children()
                .filter(|n| n.has_tag_name("member"))
                .count(),
            3
        );
        assert!(
            xml.descendants()
                .any(|n| n.has_tag_name("Label") && n.text() == Some("Error <rate> & requests"))
        );
    }
    aws(
        endpoint,
        "cloudwatch",
        "delete-alarms",
        json!({"AlarmNames":["protocol-math"]}),
    );
}
async fn lifecycle(version: &str) {
    let root = Directory(
        std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("mm-{}", uuid::Uuid::new_v4().simple())),
    );
    std::fs::create_dir_all(root.0.join("s")).unwrap();
    let (mut cw, endpoint) = start(&root.0, "cloudwatch").await;
    let (mut sns, sns_endpoint) = start(&root.0, "sns").await;
    let (mut sqs, sqs_endpoint) = start(&root.0, "sqs").await;
    let endpoints = json!({"cloudwatch":endpoint,"sns":sns_endpoint,"sqs":sqs_endpoint});
    std::fs::write(
        root.0.join("endpoints.json"),
        json!({"services":endpoints}).to_string(),
    )
    .unwrap();
    protocols(&endpoint).await;
    let work = root.0.join("tf");
    std::fs::create_dir_all(&work).unwrap();
    std::fs::write(
        work.join("main.tf"),
        std::fs::read_to_string("tests/terraform/cloudwatch-math/main.tf")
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
        format!("-var=endpoint={endpoint}"),
        format!("-var=service_endpoints={endpoints}"),
    ];
    terraform(&work, &["init", "-lockfile=readonly"], &[]);
    terraform(&work, &["apply", "-auto-approve"], &vars);
    terraform(&work, &["plan", "-detailed-exitcode"], &vars);
    let output: Value = serde_json::from_str(&terraform(&work, &["output", "-json"], &[])).unwrap();
    let queue = &output["queue_url"]["value"];
    let saved = info(&endpoint)["Metrics"].clone();
    sns.0.kill().unwrap();
    sns.0.wait().unwrap();
    let at = chrono::Utc::now().timestamp() / 60 * 60 - 60;
    let stamp = chrono::DateTime::from_timestamp(at + 1, 0)
        .unwrap()
        .to_rfc3339();
    aws(
        &endpoint,
        "cloudwatch",
        "put-metric-data",
        json!({"Namespace":"TerraformMath","MetricData":[{"MetricName":"Errors","Value":20,"Timestamp":stamp,"Unit":"Count"},{"MetricName":"Requests","Value":100,"Timestamp":stamp,"Unit":"Count"}]}),
    );
    state(&endpoint, "ALARM").await;
    cw.0.kill().unwrap();
    cw.0.wait().unwrap();
    let (next, address) = start(&root.0, "cloudwatch").await;
    assert_eq!(address, endpoint);
    cw = next;
    assert_eq!(info(&endpoint)["Metrics"], saved);
    let (next, address) = start(&root.0, "sns").await;
    assert_eq!(address, sns_endpoint);
    sns = next;
    let first = message(&sqs_endpoint, queue);
    assert_eq!(first["NewStateValue"], "ALARM");
    assert_eq!(first["Trigger"]["Metrics"], saved);
    assert!(first["Trigger"].get("MetricName").is_none());
    assert!(first["Trigger"].get("Dimensions").is_none());
    terraform(
        &work,
        &["state", "rm", "aws_cloudwatch_metric_alarm.requests"],
        &[],
    );
    terraform(
        &work,
        &[
            "import",
            "aws_cloudwatch_metric_alarm.requests",
            "application-error-rate",
        ],
        &vars,
    );
    terraform(&work, &["plan", "-detailed-exitcode"], &vars);
    vars.extend([
        "-var=threshold=20".into(),
        "-var=environment=updated".into(),
        "-var=expression=IF(requests > 0, 50 * errors / requests, 0)".into(),
    ]);
    terraform(&work, &["apply", "-auto-approve"], &vars);
    state(&endpoint, "OK").await;
    let second = message(&sqs_endpoint, queue);
    assert_eq!(second["NewStateValue"], "OK");
    assert_eq!(second["Trigger"]["Metrics"], info(&endpoint)["Metrics"]);
    let result = aws(
        &endpoint,
        "cloudwatch",
        "get-metric-data",
        json!({"StartTime":chrono::DateTime::from_timestamp(at,0).unwrap().to_rfc3339(),"EndTime":chrono::DateTime::from_timestamp(at+60,0).unwrap().to_rfc3339(),"MetricDataQueries":info(&endpoint)["Metrics"]}),
    );
    assert_eq!(result["MetricDataResults"][0]["Values"], json!([10.]));
    let arn = &output["alarm_arn"]["value"];
    aws(
        &endpoint,
        "cloudwatch",
        "tag-resource",
        json!({"ResourceARN":arn,"Tags":[{"Key":"Environment","Value":"drift"}]}),
    );
    terraform(&work, &["apply", "-auto-approve"], &vars);
    for process in [&mut cw, &mut sns, &mut sqs] {
        process.0.kill().unwrap();
        process.0.wait().unwrap();
    }
    let (next, address) = start(&root.0, "sqs").await;
    assert_eq!(address, sqs_endpoint);
    sqs = next;
    let (next, address) = start(&root.0, "sns").await;
    assert_eq!(address, sns_endpoint);
    sns = next;
    let (next, address) = start(&root.0, "cloudwatch").await;
    assert_eq!(address, endpoint);
    cw = next;
    terraform(&work, &["plan", "-detailed-exitcode"], &vars);
    let empty = aws(
        &sqs_endpoint,
        "sqs",
        "receive-message",
        json!({"QueueUrl":queue,"WaitTimeSeconds":1}),
    );
    assert!(
        empty["Messages"].as_array().is_none_or(|v| v.is_empty()),
        "{empty}"
    );
    terraform(&work, &["destroy", "-auto-approve"], &vars);
    assert_eq!(
        aws(&endpoint, "cloudwatch", "describe-alarms", json!({}))["MetricAlarms"],
        json!([])
    );
    drop((cw, sns, sqs));
}
#[tokio::test]
#[ignore = "Requires independent CloudWatch/SNS/SQS binaries, AWS CLI and Terraform"]
async fn metric_math_terraform_aws_5() {
    lifecycle("5.100.0").await;
}
#[tokio::test]
#[ignore = "Requires independent CloudWatch/SNS/SQS binaries, AWS CLI and Terraform"]
async fn metric_math_terraform_aws_6() {
    lifecycle("6.74.0").await;
}
