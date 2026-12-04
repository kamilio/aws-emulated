#![cfg(all(feature = "logs", feature = "discovery"))]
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
            .env("AWS_MOCK_DOCKER", "/nonexistent/logs-group-class-docker")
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
async fn request(
    endpoint: &str,
    service: &str,
    action: &str,
    input: Value,
    key: &str,
) -> (u16, Value) {
    let target = if service == "logs" {
        "Logs_20140328"
    } else {
        "AmazonIdentityManagementService"
    };
    let response=reqwest::Client::new().post(endpoint).header("Content-Type","application/x-amz-json-1.1")
        .header("X-Amz-Target",format!("{target}.{action}"))
        .header("Authorization",format!("AWS4-HMAC-SHA256 Credential={key}/20261204/us-east-1/{service}/aws4_request, SignedHeaders=host, Signature=local"))
        .json(&input).send().await.unwrap();
    let status = response.status().as_u16();
    let body = response.text().await.unwrap();
    (
        status,
        serde_json::from_str(&body).unwrap_or_else(|_| panic!("{body}")),
    )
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

#[tokio::test]
#[ignore = "Requires standalone Logs/IAM/STS binaries, AWS CLI and Terraform; no Docker"]
async fn classes_and_empty_policy_with_independent_iam_and_terraform() {
    let root = Directory(std::env::current_dir().unwrap().join(".work").join(format!(
        "lc-{}",
        &uuid::Uuid::new_v4().simple().to_string()[..10]
    )));
    std::fs::create_dir_all(root.0.join("s")).unwrap();
    let (mut logs_process, endpoint) = start(&root.0, "logs").await;
    let (iam_process, iam) = start(&root.0, "iam").await;
    let (_sts_process, sts) = start(&root.0, "sts").await;
    std::fs::write(
        root.0.join("endpoints.json"),
        json!({"services":{"logs":endpoint,"iam":iam,"sts":sts}}).to_string(),
    )
    .unwrap();
    let group_arn = "arn:aws:logs:us-east-1:000000000000:log-group:missing:*";
    assert_eq!(
        aws(
            &endpoint,
            "logs",
            "get-data-protection-policy",
            json!({"logGroupIdentifier":group_arn})
        ),
        json!({"logGroupIdentifier":"missing"})
    );
    aws(&iam, "iam", "create-user", json!({"UserName":"reader"}));
    let key = aws(
        &iam,
        "iam",
        "create-access-key",
        json!({"UserName":"reader"}),
    )["AccessKey"]["AccessKeyId"]
        .as_str()
        .unwrap()
        .to_owned();
    let input = json!({"logGroupName":" ","logGroupIdentifier":group_arn});
    assert_eq!(
        request(
            &endpoint,
            "logs",
            "GetDataProtectionPolicy",
            input.clone(),
            &key
        )
        .await
        .1["__type"],
        "AccessDeniedException"
    );
    aws(
        &iam,
        "iam",
        "put-user-policy",
        json!({"UserName":"reader","PolicyName":"access","PolicyDocument":json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"logs:GetDataProtectionPolicy","Resource":group_arn}]}).to_string()}),
    );
    assert_eq!(
        request(
            &endpoint,
            "logs",
            "GetDataProtectionPolicy",
            input.clone(),
            &key
        )
        .await,
        (200, json!({"logGroupIdentifier":"missing"}))
    );
    assert_eq!(
        request(
            &endpoint,
            "logs",
            "GetDataProtectionPolicy",
            json!({"logGroupIdentifier":"another"}),
            &key
        )
        .await
        .1["__type"],
        "AccessDeniedException"
    );
    drop(iam_process);
    assert_ne!(
        request(
            &endpoint,
            "logs",
            "GetDataProtectionPolicy",
            input.clone(),
            &key
        )
        .await
        .0,
        200
    );
    let (_iam_process, restarted) = start(&root.0, "iam").await;
    assert_eq!(restarted, iam);
    assert_eq!(
        request(
            &endpoint,
            "logs",
            "GetDataProtectionPolicy",
            input.clone(),
            &key
        )
        .await
        .0,
        200
    );
    aws(
        &iam,
        "iam",
        "delete-user-policy",
        json!({"UserName":"reader","PolicyName":"access"}),
    );
    assert_eq!(
        request(&endpoint, "logs", "GetDataProtectionPolicy", input, &key)
            .await
            .1["__type"],
        "AccessDeniedException"
    );
    for version in ["5.100.0", "6.74.0"] {
        eprintln!("Terraform AWS {version}: log-group classes");
        let work = root.0.join(version);
        std::fs::create_dir_all(&work).unwrap();
        std::fs::write(
            work.join("main.tf"),
            std::fs::read_to_string("tests/terraform/logs-classes/main.tf")
                .unwrap()
                .replace("= 6.74.0", &format!("= {version}")),
        )
        .unwrap();
        std::fs::copy(
            format!("tests/terraform/provider-compatibility/{version}.lock.hcl"),
            work.join(".terraform.lock.hcl"),
        )
        .unwrap();
        let mut variables = vec![
            format!("-var=logs_endpoint={endpoint}"),
            format!("-var=sts_endpoint={sts}"),
        ];
        terraform(&work, &["init", "-lockfile=readonly"], &variables);
        terraform(&work, &["apply", "-auto-approve"], &variables);
        for name in ["standard", "infrequent", "delivery"] {
            let group = format!("/classes/{name}");
            aws(
                &endpoint,
                "logs",
                "put-log-events",
                json!({"logGroupName":group,"logStreamName":"output","logEvents":[{"timestamp":chrono::Utc::now().timestamp_millis(),"message":"durable Terraform output"}]}),
            );
            let resource = format!("aws_cloudwatch_log_group.group[\"{name}\"]");
            terraform(&work, &["state", "rm", &resource], &variables);
            terraform(&work, &["import", &resource, &group], &variables);
            assert_eq!(
                aws(
                    &endpoint,
                    "logs",
                    "get-data-protection-policy",
                    json!({"logGroupIdentifier":group})
                ),
                json!({"logGroupIdentifier":group})
            );
        }
        assert!(
            terraform(&work, &["plan", "-detailed-exitcode"], &variables).contains("No changes")
        );
        variables.push("-var=updated=true".into());
        terraform(&work, &["apply", "-auto-approve"], &variables);
        drop(logs_process);
        let (process, restarted) = start(&root.0, "logs").await;
        logs_process = process;
        assert_eq!(restarted, endpoint);
        for (name, class) in [
            ("standard", "STANDARD"),
            ("infrequent", "INFREQUENT_ACCESS"),
            ("delivery", "DELIVERY"),
        ] {
            let group = format!("/classes/{name}");
            let groups = aws(
                &endpoint,
                "logs",
                "describe-log-groups",
                json!({"logGroupNamePrefix":group,"logGroupClass":class}),
            );
            assert_eq!(groups["logGroups"][0]["logGroupClass"], class);
            // Provider 6.74 suppresses DELIVERY retention changes and never sends
            // PutRetentionPolicy for that class; 5.100 still sends the request.
            let retention = if version == "6.74.0" && class == "DELIVERY" {
                Value::Null
            } else {
                json!(14)
            };
            assert_eq!(
                groups["logGroups"][0]["retentionInDays"], retention,
                "{version}: {group}"
            );
            assert_eq!(
                aws(
                    &endpoint,
                    "logs",
                    "list-tags-log-group",
                    json!({"logGroupName":group})
                )["tags"]["Environment"],
                "updated"
            );
            assert_eq!(
                aws(
                    &endpoint,
                    "logs",
                    "get-log-events",
                    json!({"logGroupName":group,"logStreamName":"output"})
                )["events"][0]["message"],
                "durable Terraform output"
            );
        }
        assert!(
            terraform(&work, &["plan", "-detailed-exitcode"], &variables).contains("No changes")
        );
        variables.push("-var=replace_class=true".into());
        assert!(terraform(&work, &["plan"], &variables).contains("must be replaced"));
        terraform(&work, &["apply", "-auto-approve"], &variables);
        assert_eq!(
            aws(
                &endpoint,
                "logs",
                "describe-log-groups",
                json!({"logGroupNamePrefix":"/classes/standard"})
            )["logGroups"][0]["logGroupClass"],
            "DELIVERY"
        );
        assert_eq!(
            aws(
                &endpoint,
                "logs",
                "get-log-events",
                json!({"logGroupName":"/classes/standard","logStreamName":"output"})
            )["events"],
            json!([])
        );
        assert!(
            terraform(&work, &["plan", "-detailed-exitcode"], &variables).contains("No changes")
        );
        terraform(&work, &["destroy", "-auto-approve"], &variables);
        assert_eq!(
            aws(
                &endpoint,
                "logs",
                "describe-log-groups",
                json!({"logGroupNamePrefix":"/classes/"})
            )["logGroups"],
            json!([])
        );
    }
}
