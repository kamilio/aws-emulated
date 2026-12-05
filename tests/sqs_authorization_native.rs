#![cfg(all(feature = "sqs", feature = "discovery"))]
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
    start_with(
        root,
        service,
        &format!("AWS_MOCK_{}_BINARY", service.to_uppercase()),
    )
    .await
}
async fn start_with(root: &Path, service: &str, variable: &str) -> (Process, String) {
    let directory = root.join(service);
    std::fs::create_dir_all(&directory).unwrap();
    let output = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(directory.join("server.log"))
        .unwrap();
    let binary = std::env::var(variable).unwrap();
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
fn outputs(work: &Path) -> Value {
    let output = Command::new(std::env::current_dir().unwrap().join(".tools/terraform"))
        .current_dir(work)
        .args(["output", "-json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let doc: Value = serde_json::from_slice(&output.stdout).unwrap();
    doc.as_object()
        .unwrap()
        .iter()
        .map(|(k, v)| (k.clone(), v["value"].clone()))
        .collect()
}

fn call(
    endpoint: &str,
    service: &str,
    operation: &str,
    input: Value,
    credentials: &Value,
) -> Result<Value, String> {
    let mut command = Command::new("aws");
    command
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
        .env(
            "AWS_ACCESS_KEY_ID",
            credentials["AccessKeyId"].as_str().unwrap_or("test"),
        )
        .env(
            "AWS_SECRET_ACCESS_KEY",
            credentials["SecretAccessKey"].as_str().unwrap_or("test"),
        )
        .env_remove("AWS_SESSION_TOKEN")
        .env("AWS_DEFAULT_REGION", "us-east-1")
        .env("AWS_PAGER", "")
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .env("AWS_MAX_ATTEMPTS", "1");
    if let Some(token) = credentials["SessionToken"].as_str() {
        command.env("AWS_SESSION_TOKEN", token);
    }
    let output = command.output().unwrap();
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr).into_owned());
    }
    Ok(if output.stdout.is_empty() {
        json!({})
    } else {
        serde_json::from_slice(&output.stdout).unwrap()
    })
}
fn denied(result: Result<Value, String>) {
    let error = result.unwrap_err();
    assert!(error.contains("AccessDenied"), "{error}");
}
fn send(endpoint: &str, queue: &Value, credentials: &Value) -> Result<Value, String> {
    call(
        endpoint,
        "sqs",
        "send-message",
        json!({"QueueUrl":queue,"MessageBody":"authorized payload"}),
        credentials,
    )
}
fn drain(endpoint: &str, queue: &Value, credentials: &Value, count: usize) {
    let response = call(
        endpoint,
        "sqs",
        "receive-message",
        json!({"QueueUrl":queue,"MaxNumberOfMessages":10}),
        credentials,
    )
    .unwrap();
    assert_eq!(
        response["Messages"].as_array().map_or(0, Vec::len),
        count,
        "{response}"
    );
    for message in response["Messages"].as_array().into_iter().flatten() {
        assert_eq!(message["Body"], "authorized payload");
        call(
            endpoint,
            "sqs",
            "delete-message",
            json!({"QueueUrl":queue,"ReceiptHandle":message["ReceiptHandle"]}),
            credentials,
        )
        .unwrap();
    }
}
async fn lifecycle(provider: &str) {
    let root = Directory(
        std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("sa-{}", uuid::Uuid::new_v4())),
    );
    std::fs::create_dir_all(root.0.join("s")).unwrap();
    let (iam, iam_endpoint) = start(&root.0, "iam").await;
    let (sts, sts_endpoint) = start(&root.0, "sts").await;
    let (kms, kms_endpoint) = start(&root.0, "kms").await;
    let (sqs, endpoint) = start(&root.0, "sqs").await;
    let publication = json!({"services":{"sqs":endpoint,"iam":iam_endpoint,"sts":sts_endpoint,"kms":kms_endpoint}});
    std::fs::write(root.0.join("endpoints.json"), publication.to_string()).unwrap();
    let work = root.0.join("terraform");
    std::fs::create_dir_all(&work).unwrap();
    let identity_work = root.0.join("identity");
    std::fs::create_dir_all(&identity_work).unwrap();
    for (directory, fixture) in [
        (&work, "tests/terraform/sqs-authorization/main.tf"),
        (
            &identity_work,
            "tests/terraform/sqs-authorization/identity/main.tf",
        ),
    ] {
        let config = std::fs::read_to_string(fixture)
            .unwrap()
            .replace("6.74.0", provider);
        std::fs::write(directory.join("main.tf"), config).unwrap();
    }
    let mut identity_variables = vec![
        format!("-var=iam_endpoint={iam_endpoint}"),
        format!("-var=sts_endpoint={sts_endpoint}"),
        format!("-var=kms_endpoint={kms_endpoint}"),
    ];
    terraform(&identity_work, &["init"], &identity_variables);
    terraform(
        &identity_work,
        &["apply", "-auto-approve"],
        &identity_variables,
    );
    let ids = outputs(&identity_work);
    std::fs::write(work.join("identity.auto.tfvars.json"),json!({"access_key":ids["access_key"],"secret":ids["secret"],"kms_key_arn":ids["kms_key_arn"]}).to_string()).unwrap();
    let mut variables = vec![
        format!("-var=sqs_endpoint={endpoint}"),
        format!("-var=sts_endpoint={sts_endpoint}"),
    ];
    terraform(&work, &["init"], &variables);
    terraform(&work, &["apply", "-auto-approve"], &variables);
    terraform(&work, &["plan", "-detailed-exitcode"], &variables);
    let workload = outputs(&work);
    let queue = &workload["queue_url"];
    let credentials = json!({"AccessKeyId":ids["access_key"],"SecretAccessKey":ids["secret"]});
    send(&endpoint, queue, &credentials).unwrap();
    call(
        &endpoint,
        "sqs",
        "send-message-batch",
        json!({"QueueUrl":queue,"Entries":[{"Id":"one","MessageBody":"authorized payload"}]}),
        &credentials,
    )
    .unwrap();
    drain(&endpoint, queue, &credentials, 2);
    denied(call(
        &endpoint,
        "sqs",
        "list-queues",
        json!({}),
        &credentials,
    ));
    let other = call(
        &endpoint,
        "sqs",
        "create-queue",
        json!({"QueueName":"other"}),
        &Value::Null,
    )
    .unwrap()["QueueUrl"]
        .clone();
    denied(send(&endpoint, &other, &credentials));
    // Resource selection must use the queue reached by the URL in either wire protocol.
    for query in [false, true] {
        let client = reqwest::Client::new();
        let mut request = client.post(&endpoint).header(
            "Authorization",
            format!(
                "AWS4-HMAC-SHA256 Credential={}/20261205/us-east-1/sqs/aws4_request",
                ids["access_key"].as_str().unwrap()
            ),
        );
        if query {
            request = request.form(&[
                ("Action", "SendMessage"),
                ("Version", "2012-11-05"),
                ("QueueUrl", other.as_str().unwrap()),
                ("MessageBody", "denied"),
            ]);
        } else {
            request = request
                .header("X-Amz-Target", "AmazonSQS.SendMessage")
                .json(&json!({"QueueUrl":other,"MessageBody":"denied"}));
        }
        let response = request.send().await.unwrap();
        assert_eq!(response.status(), 403);
        assert!(response.text().await.unwrap().contains("AccessDenied"));
    }
    for (team, source, allowed) in [
        ("development", "local-worker", true),
        ("other", "local-worker", false),
        ("development", "wrong", false),
    ] {
        let session=call(&sts_endpoint,"sts","assume-role",json!({"RoleArn":ids["role"],"RoleSessionName":"sender","SourceIdentity":source,"Tags":[{"Key":"Team","Value":team}]}),&Value::Null).unwrap();
        let result = send(&endpoint, queue, &session["Credentials"]);
        if allowed {
            result.unwrap();
            drain(&endpoint, queue, &credentials, 1)
        } else {
            denied(result)
        }
    }
    variables.push("-var=environment=updated".into());
    identity_variables.push("-var=allow_send=false".into());
    terraform(
        &identity_work,
        &["apply", "-auto-approve"],
        &identity_variables,
    );
    terraform(&work, &["apply", "-auto-approve"], &variables);
    denied(send(&endpoint, queue, &credentials));
    denied(call(
        &endpoint,
        "sqs",
        "send-message-batch",
        json!({"QueueUrl":queue,"Entries":[{"Id":"one","MessageBody":"denied"}]}),
        &credentials,
    ));
    assert_eq!(
        call(
            &endpoint,
            "sqs",
            "list-queue-tags",
            json!({"QueueUrl":queue}),
            &credentials
        )
        .unwrap()["Tags"]["Environment"],
        "updated"
    );
    identity_variables.pop();
    terraform(
        &identity_work,
        &["apply", "-auto-approve"],
        &identity_variables,
    );
    send(&endpoint, queue, &credentials).unwrap();
    drain(&endpoint, queue, &credentials, 1);
    // A queue import through the issued-user provider preserves encryption and tags.
    terraform(&work, &["state", "rm", "aws_sqs_queue.jobs"], &[]);
    terraform(
        &work,
        &[
            "import",
            "aws_sqs_queue.jobs",
            "https://sqs.us-east-1.amazonaws.com/000000000000/authorized-jobs",
        ],
        &variables,
    );
    terraform(&work, &["plan", "-detailed-exitcode"], &variables);
    call(
        &endpoint,
        "sqs",
        "tag-queue",
        json!({"QueueUrl":queue,"Tags":{"Environment":"drift"}}),
        &credentials,
    )
    .unwrap();
    terraform(&work, &["apply", "-auto-approve"], &variables);
    assert_eq!(
        call(
            &endpoint,
            "sqs",
            "list-queue-tags",
            json!({"QueueUrl":queue}),
            &credentials
        )
        .unwrap()["Tags"]["Environment"],
        "updated"
    );
    // A policy owner outage fails closed, including after adding an empty local IAM module.
    drop(iam);
    assert!(send(&endpoint, queue, &credentials).is_err());
    drop(sqs);
    let (sqs, restarted) = start_with(&root.0, "sqs", "AWS_MOCK_SQS_FULL_BINARY").await;
    assert_eq!(restarted, endpoint);
    assert!(send(&endpoint, queue, &credentials).is_err());
    let (iam, restarted) = start(&root.0, "iam").await;
    assert_eq!(restarted, iam_endpoint);
    send(&endpoint, queue, &credentials).unwrap();
    drain(&endpoint, queue, &credentials, 1);
    drop(sqs);
    let (sqs, restarted) = start(&root.0, "sqs").await;
    assert_eq!(restarted, endpoint);
    // Removal of IAM discovery cannot fall back to a stale grant.
    let mut missing = publication.clone();
    missing["services"].as_object_mut().unwrap().remove("iam");
    std::fs::write(root.0.join("endpoints.json"), missing.to_string()).unwrap();
    assert!(send(&endpoint, queue, &credentials).is_err());
    std::fs::write(root.0.join("endpoints.json"), publication.to_string()).unwrap();
    send(&endpoint, queue, &credentials).unwrap();
    drop(sqs);
    drop(sts);
    drop(kms);
    drop(iam);
    let (_iam, restarted) = start(&root.0, "iam").await;
    assert_eq!(restarted, iam_endpoint);
    let (_sts, restarted) = start(&root.0, "sts").await;
    assert_eq!(restarted, sts_endpoint);
    let (_kms, restarted) = start(&root.0, "kms").await;
    assert_eq!(restarted, kms_endpoint);
    let (_sqs, restarted) = start(&root.0, "sqs").await;
    assert_eq!(restarted, endpoint);
    drain(&endpoint, queue, &credentials, 1);
    terraform(&work, &["plan", "-detailed-exitcode"], &variables);
    terraform(
        &identity_work,
        &["plan", "-detailed-exitcode"],
        &identity_variables,
    );
    terraform(&work, &["destroy", "-auto-approve"], &variables);
    terraform(
        &identity_work,
        &["destroy", "-auto-approve"],
        &identity_variables,
    );
    call(
        &endpoint,
        "sqs",
        "delete-queue",
        json!({"QueueUrl":other}),
        &Value::Null,
    )
    .unwrap();
    assert!(
        call(&endpoint, "sqs", "list-queues", json!({}), &Value::Null).unwrap()["QueueUrls"]
            .as_array()
            .is_none_or(Vec::is_empty)
    );
}
#[tokio::test]
#[ignore = "Requires standalone SQS/IAM/STS/KMS binaries, AWS CLI and Terraform"]
async fn terraform_authorized_independent_queues_v6() {
    lifecycle("6.74.0").await
}
#[tokio::test]
#[ignore = "Requires standalone SQS/IAM/STS/KMS binaries, AWS CLI and Terraform"]
async fn terraform_authorized_independent_queues_v5() {
    lifecycle("5.100.0").await
}

#[tokio::test]
#[ignore = "Requires standalone IAM and a combined SQS/STS binary, plus AWS CLI"]
async fn locally_issued_sessions_keep_independent_iam_permissions() {
    let root = Directory(
        std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("sa-{}", uuid::Uuid::new_v4())),
    );
    std::fs::create_dir_all(&root.0).unwrap();
    let (iam, iam_endpoint) = start(&root.0, "iam").await;
    let (_sqs, endpoint) = start_with(&root.0, "sqs", "AWS_MOCK_SQS_STS_BINARY").await;
    let publication = json!({"services":{"iam":iam_endpoint,"sqs":endpoint,"sts":endpoint}});
    std::fs::write(root.0.join("endpoints.json"), publication.to_string()).unwrap();
    let queue = call(
        &endpoint,
        "sqs",
        "create-queue",
        json!({"QueueName":"mixed"}),
        &Value::Null,
    )
    .unwrap()["QueueUrl"]
        .clone();
    let policy = json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"sqs:SendMessage","Resource":"arn:aws:sqs:us-east-1:000000000000:mixed"}]});
    let role=call(&iam_endpoint,"iam","create-role",json!({"RoleName":"mixed-role","AssumeRolePolicyDocument":json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::000000000000:root"},"Action":"sts:AssumeRole"}]}).to_string()}),&Value::Null).unwrap()["Role"].clone();
    call(
        &iam_endpoint,
        "iam",
        "put-role-policy",
        json!({"RoleName":"mixed-role","PolicyName":"queue","PolicyDocument":policy.to_string()}),
        &Value::Null,
    )
    .unwrap();
    call(
        &iam_endpoint,
        "iam",
        "create-user",
        json!({"UserName":"mixed-user"}),
        &Value::Null,
    )
    .unwrap();
    let key = call(
        &iam_endpoint,
        "iam",
        "create-access-key",
        json!({"UserName":"mixed-user"}),
        &Value::Null,
    )
    .unwrap()["AccessKey"]
        .clone();
    call(
        &iam_endpoint,
        "iam",
        "put-user-policy",
        json!({"UserName":"mixed-user","PolicyName":"queue","PolicyDocument":policy.to_string()}),
        &Value::Null,
    )
    .unwrap();
    let role_session = call(
        &endpoint,
        "sts",
        "assume-role",
        json!({"RoleArn":role["Arn"],"RoleSessionName":"local"}),
        &Value::Null,
    )
    .unwrap()["Credentials"]
        .clone();
    let user_session =
        call(&endpoint, "sts", "get-session-token", json!({}), &key).unwrap()["Credentials"]
            .clone();
    let federated_session = call(
        &endpoint,
        "sts",
        "get-federation-token",
        json!({"Name":"local"}),
        &key,
    )
    .unwrap()["Credentials"]
        .clone();
    for credential in [&role_session, &user_session, &federated_session] {
        send(&endpoint, &queue, credential).unwrap();
    }
    drain(&endpoint, &queue, &Value::Null, 3);
    for (kind, name) in [("role", "mixed-role"), ("user", "mixed-user")] {
        call(&iam_endpoint,"iam",&format!("delete-{kind}-policy"),json!({format!("{}Name",if kind=="role"{"Role"}else{"User"}):name,"PolicyName":"queue"}),&Value::Null).unwrap();
    }
    for credential in [&role_session, &user_session, &federated_session] {
        denied(send(&endpoint, &queue, credential));
    }
    call(
        &iam_endpoint,
        "iam",
        "put-role-policy",
        json!({"RoleName":"mixed-role","PolicyName":"queue","PolicyDocument":policy.to_string()}),
        &Value::Null,
    )
    .unwrap();
    send(&endpoint, &queue, &role_session).unwrap();
    drain(&endpoint, &queue, &Value::Null, 1);
    drop(iam);
    denied(send(&endpoint, &queue, &role_session));
    let (_iam, restarted) = start(&root.0, "iam").await;
    assert_eq!(restarted, iam_endpoint);
    send(&endpoint, &queue, &role_session).unwrap();
    drain(&endpoint, &queue, &Value::Null, 1);
}
