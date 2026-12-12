#![cfg(all(feature = "scheduler", feature = "discovery"))]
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
async fn roles(root: &Path) -> Process {
    let (process, endpoints) =
        start(root, "roles", &std::env::var("AWS_MOCK_BINARY").unwrap()).await;
    aws(
        endpoints["iam"].as_str().unwrap(),
        "iam",
        "create-role",
        json!({
            "RoleName":"scheduler", "AssumeRolePolicyDocument":json!({"Version":"2012-10-17", "Statement":[{
                "Effect":"Allow", "Action":"sts:AssumeRole", "Principal":{"Service":"scheduler.amazonaws.com"}
            }]}).to_string()
        }),
    );
    aws(
        endpoints["iam"].as_str().unwrap(),
        "iam",
        "put-role-policy",
        json!({
            "RoleName":"scheduler", "PolicyName":"targets", "PolicyDocument":json!({"Version":"2012-10-17", "Statement":[{
                "Effect":"Allow", "Action":["sqs:SendMessage","sns:Publish","lambda:InvokeFunction","kinesis:PutRecord","events:PutEvents","states:StartExecution","kms:GenerateDataKey","kms:Decrypt"], "Resource":"*"
            }]}).to_string()
        }),
    );
    process
}
fn role_endpoints(root: &Path, mut endpoints: Value) -> Value {
    let roles: Value =
        serde_json::from_slice(&std::fs::read(root.join("roles/endpoint.json")).unwrap()).unwrap();
    for service in ["iam", "sts"] {
        endpoints[service] = roles["services"][service].clone();
    }
    endpoints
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
fn schedule(name: &str, target: &str, kind: &str) -> Value {
    json!({"Name":name,"ScheduleExpression":"rate(1 hour)","FlexibleTimeWindow":{"Mode":"OFF"},
        "Target":{"Arn":target,"RoleArn":"arn:aws:iam::000000000000:role/scheduler", "Input":json!({"kind":kind,"schedule":"<aws.scheduler.schedule-arn>","execution":"<aws.scheduler.execution-id>","attempt":"<aws.scheduler.attempt-number>"}).to_string()}})
}
fn count(root: &Path, name: &str, table: &str) -> i64 {
    db(root, name)
        .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
        .unwrap()
}
#[tokio::test]
#[ignore = "Requires Scheduler/SQS without KMS, standalone KMS and AWS CLI"]
async fn scheduled_local_queue_uses_independent_kms() {
    let source = std::env::var("AWS_MOCK_SCHEDULER_SQS_BINARY").unwrap();
    let kms = std::env::var("AWS_MOCK_KMS_BINARY").unwrap();
    let root = Directory(
        std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("scheduler-kms-{}", uuid::Uuid::new_v4())),
    );
    std::fs::create_dir_all(&root.0).unwrap();
    let _roles = roles(&root.0).await;
    let (_key, keys) = start(&root.0, "kms", &kms).await;
    let ke = keys["kms"].as_str().unwrap();
    let key = aws(ke, "kms", "create-key", json!({}))["KeyMetadata"]["Arn"]
        .as_str()
        .unwrap()
        .to_owned();
    std::fs::write(
        root.0.join("discovery.json"),
        json!({"services":role_endpoints(&root.0,keys.clone())}).to_string(),
    )
    .unwrap();
    let (_process, endpoints) = start(&root.0, "scheduler", &source).await;
    let se = endpoints["scheduler"].as_str().unwrap();
    assert_eq!(endpoints["sqs"], se);
    assert_eq!(endpoints.as_object().unwrap().len(), 2);
    let url=aws(se,"sqs","create-queue",json!({"QueueName":"scheduled.fifo","Attributes":{"KmsMasterKeyId":key,"FifoQueue":"true","ContentBasedDeduplication":"true"}}))["QueueUrl"].as_str().unwrap().to_owned();
    let arn = aws(
        se,
        "sqs",
        "get-queue-attributes",
        json!({"QueueUrl":url,"AttributeNames":["QueueArn"]}),
    )["Attributes"]["QueueArn"]
        .as_str()
        .unwrap()
        .to_owned();
    let mut config = schedule("encrypted", &arn, "independent key");
    config["Target"]["SqsParameters"] = json!({"MessageGroupId":"scheduled"});
    aws(se, "scheduler", "create-schedule", config);
    wait(||count(&root.0,"scheduler","messages")==1 || db(&root.0,"scheduler").query_row("SELECT EXISTS(SELECT 1 FROM scheduler_deliveries WHERE last_error IS NOT NULL)",[],|r|r.get::<_,bool>(0)).unwrap()).await;
    let errors: Vec<String> = db(&root.0, "scheduler")
        .prepare("SELECT last_error FROM scheduler_deliveries WHERE last_error IS NOT NULL")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(count(&root.0, "scheduler", "messages"), 1, "{errors:?}");
    assert_eq!(count(&root.0, "scheduler", "scheduler_deliveries"), 0);
    let message = aws(
        se,
        "sqs",
        "receive-message",
        json!({"QueueUrl":url,"WaitTimeSeconds":1}),
    );
    let body: Value =
        serde_json::from_str(message["Messages"][0]["Body"].as_str().unwrap()).unwrap();
    assert_eq!(body["kind"], "independent key");
    assert_eq!(body["attempt"], "1");
    assert_eq!(body["execution"].as_str().unwrap().len(), 16);
    assert!(
        !db(&root.0, "scheduler")
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='kms_keys')",
                [],
                |r| r.get::<_, bool>(0)
            )
            .unwrap()
    );
}

fn discover(root: &Path, endpoints: Value) {
    std::fs::write(
        root.join("discovery.new"),
        json!({"services":role_endpoints(root,endpoints)}).to_string(),
    )
    .unwrap();
    std::fs::rename(root.join("discovery.new"), root.join("discovery.json")).unwrap();
}
fn queue(endpoint: &str, name: &str, key: Option<&str>) -> (String, String) {
    let mut input = json!({"QueueName":name});
    if let Some(key) = key {
        input["Attributes"] = json!({"KmsMasterKeyId":key});
    }
    let url = aws(endpoint, "sqs", "create-queue", input)["QueueUrl"]
        .as_str()
        .unwrap()
        .to_owned();
    let arn = aws(
        endpoint,
        "sqs",
        "get-queue-attributes",
        json!({"QueueUrl":url,"AttributeNames":["QueueArn"]}),
    )["Attributes"]["QueueArn"]
        .as_str()
        .unwrap()
        .to_owned();
    (url, arn)
}
fn receive(endpoint: &str, url: &str) -> Value {
    let response = aws(
        endpoint,
        "sqs",
        "receive-message",
        json!({"QueueUrl":url,"WaitTimeSeconds":5,"MaxNumberOfMessages":10,"MessageAttributeNames":["All"]}),
    );
    let messages = response["Messages"].as_array().unwrap();
    assert_eq!(messages.len(), 1, "{response}");
    let message = messages[0].clone();
    aws(
        endpoint,
        "sqs",
        "delete-message",
        json!({"QueueUrl":url,"ReceiptHandle":message["ReceiptHandle"]}),
    );
    message
}
#[tokio::test]
#[ignore = "Requires Scheduler/SQS, Scheduler-only, SQS, KMS, a build adding KMS and AWS CLI"]
async fn retained_owners_and_terminal_requests_survive_restarts_and_module_changes() {
    let source = std::env::var("AWS_MOCK_SCHEDULER_SQS_BINARY").unwrap();
    let only = std::env::var("AWS_MOCK_SCHEDULER_BINARY").unwrap();
    let full = std::env::var("AWS_MOCK_SCHEDULER_KMS_BINARY").unwrap();
    let kms = std::env::var("AWS_MOCK_KMS_BINARY").unwrap();
    let sqs = std::env::var("AWS_MOCK_SQS_BINARY").unwrap();
    let root = Directory(
        std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("scheduler-kms-native-{}", uuid::Uuid::new_v4())),
    );
    std::fs::create_dir_all(&root.0).unwrap();
    let _roles = roles(&root.0).await;
    let (key_process, keys) = start(&root.0, "kms", &kms).await;
    let ke = keys["kms"].as_str().unwrap();
    discover(&root.0, keys.clone());
    let key = aws(ke, "kms", "create-key", json!({}))["KeyMetadata"]["Arn"]
        .as_str()
        .unwrap()
        .to_owned();
    let (process, endpoints) = start(&root.0, "scheduler", &source).await;
    let se = endpoints["scheduler"].as_str().unwrap();
    let (url, arn) = queue(se, "owned", Some(&key));
    let (dead_url, dead) = queue(se, "dead", Some(&key));
    discover(&root.0, json!({}));
    aws(
        se,
        "scheduler",
        "create-schedule",
        schedule("retained", &arn, "retained owner"),
    );
    wait(||db(&root.0,"scheduler").query_row("SELECT EXISTS(SELECT 1 FROM scheduler_deliveries WHERE last_error LIKE '%ServiceDisabled%')",[],|r|r.get::<_,bool>(0)).unwrap()).await;
    assert_eq!(count(&root.0, "scheduler", "messages"), 0);
    drop(process);
    drop(key_process);
    let (_key_process, current_keys) = start(&root.0, "kms", &kms).await;
    assert_eq!(current_keys, keys);
    let (_remote, remote) = start(&root.0, "remote", &sqs).await;
    let re = remote["sqs"].as_str().unwrap();
    queue(re, "owned", None);
    queue(re, "dead", None);
    discover(&root.0, json!({"kms":ke,"sqs":re}));
    let (omitted, current) = start(&root.0, "scheduler", &only).await;
    assert_eq!(current["scheduler"], se);
    wait(||db(&root.0,"scheduler").query_row("SELECT EXISTS(SELECT 1 FROM scheduler_deliveries WHERE last_error LIKE '%target service is not enabled%')",[],|r|r.get::<_,bool>(0)).unwrap()).await;
    assert_eq!(count(&root.0, "remote", "messages"), 0);
    assert_eq!(count(&root.0, "scheduler", "scheduler_deliveries"), 1);
    drop(omitted);
    let (process, current) = start(&root.0, "scheduler", &full).await;
    assert_eq!(current["scheduler"], se);
    let body: Value = serde_json::from_str(receive(se, &url)["Body"].as_str().unwrap()).unwrap();
    assert_eq!(body["kind"], "retained owner");
    assert_eq!(body["attempt"], "1");
    assert_eq!(count(&root.0, "scheduler", "kms_keys"), 0);

    db(&root.0,"scheduler").execute_batch("CREATE TRIGGER fail_ack BEFORE DELETE ON scheduler_deliveries BEGIN SELECT RAISE(FAIL,'encrypted scheduler checkpoint failed'); END;").unwrap();
    aws(
        se,
        "scheduler",
        "create-schedule",
        schedule("checkpoint", &arn, "atomic recovery"),
    );
    wait(|| {
        std::fs::read_to_string(root.0.join("scheduler/server.log"))
            .unwrap()
            .contains("encrypted scheduler checkpoint failed")
    })
    .await;
    assert_eq!(count(&root.0, "scheduler", "messages"), 0);
    assert_eq!(count(&root.0, "scheduler", "scheduler_deliveries"), 1);
    drop(process);
    db(&root.0, "scheduler")
        .execute_batch("DROP TRIGGER fail_ack; UPDATE scheduler_deliveries SET available=0")
        .unwrap();
    let (process, current) = start(&root.0, "scheduler", &source).await;
    assert_eq!(current, endpoints);
    let body: Value = serde_json::from_str(receive(se, &url)["Body"].as_str().unwrap()).unwrap();
    assert_eq!(body["kind"], "atomic recovery");
    assert_eq!(count(&root.0, "scheduler", "scheduler_deliveries"), 0);

    aws(ke, "kms", "disable-key", json!({"KeyId":key}));
    let mut config = schedule(
        "terminal",
        "arn:aws:sqs:us-east-1:000000000000:missing",
        "terminal original",
    );
    config["Target"]["DeadLetterConfig"] = json!({"Arn":dead});
    config["Target"]["RetryPolicy"] =
        json!({"MaximumRetryAttempts":0,"MaximumEventAgeInSeconds":60});
    aws(se, "scheduler", "create-schedule", config.clone());
    wait(||db(&root.0,"scheduler").query_row("SELECT EXISTS(SELECT 1 FROM scheduler_deliveries WHERE terminal IS NOT NULL AND last_error LIKE '%KmsDisabled%')",[],|r|r.get::<_,bool>(0)).unwrap()).await;
    let terminal: String = db(&root.0, "scheduler")
        .query_row("SELECT terminal FROM scheduler_deliveries", [], |r| {
            r.get(0)
        })
        .unwrap();
    let terminal: Value = serde_json::from_str(&terminal).unwrap();
    config["Target"]["Arn"] = json!(arn);
    config["Target"]["Input"] = json!("new schedule configuration");
    config["State"] = json!("DISABLED");
    aws(se, "scheduler", "update-schedule", config);
    drop(process);
    let (omitted, _) = start(&root.0, "scheduler", &only).await;
    aws(ke, "kms", "enable-key", json!({"KeyId":key}));
    wait(||db(&root.0,"scheduler").query_row("SELECT EXISTS(SELECT 1 FROM scheduler_deliveries WHERE last_error LIKE '%dead letters require SQS%')",[],|r|r.get::<_,bool>(0)).unwrap()).await;
    assert_eq!(count(&root.0, "remote", "messages"), 0);
    drop(omitted);
    let (_process, current) = start(&root.0, "scheduler", &source).await;
    assert_eq!(current, endpoints);
    let message = receive(se, &dead_url);
    assert_eq!(
        serde_json::from_str::<Value>(message["Body"].as_str().unwrap()).unwrap(),
        terminal["Request"]
    );
    for (name, value) in terminal["Attributes"].as_object().unwrap() {
        assert_eq!(&message["MessageAttributes"][name]["StringValue"], value);
    }
    assert_eq!(count(&root.0, "scheduler", "scheduler_deliveries"), 0);
    assert_eq!(count(&root.0, "scheduler", "messages"), 0);
    assert_eq!(count(&root.0, "remote", "messages"), 0);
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

async fn terraform_encrypted_lifecycle(version: &str) {
    let source = std::env::var("AWS_MOCK_SCHEDULER_SQS_BINARY").unwrap();
    let kms = std::env::var("AWS_MOCK_KMS_BINARY").unwrap();
    let root = Directory(
        std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("sktf-{}", uuid::Uuid::new_v4())),
    );
    std::fs::create_dir_all(root.0.join("s")).unwrap();
    let _roles = roles(&root.0).await;
    let (key_process, keys) = start(&root.0, "kms", &kms).await;
    let ke = keys["kms"].as_str().unwrap();
    discover(&root.0, keys.clone());
    let (process, found) = start(&root.0, "scheduler", &source).await;
    let se = found["scheduler"].as_str().unwrap();
    let endpoints = role_endpoints(&root.0, json!({"scheduler":se,"sqs":se,"kms":ke}));
    let work = root.0.join("terraform");
    std::fs::create_dir_all(&work).unwrap();
    std::fs::write(
        work.join("main.tf"),
        std::fs::read_to_string("tests/terraform/scheduler/main.tf")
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
        "-var=enabled=true".into(),
    ];
    eprintln!("Terraform AWS {version}: creation and encrypted delivery");
    terraform(&work, &["init", "-lockfile=readonly"], &vars);
    terraform(&work, &["apply", "-auto-approve"], &vars);
    terraform(&work, &["plan", "-detailed-exitcode"], &vars);
    let output: Value =
        serde_json::from_str(&terraform(&work, &["output", "-json"], &vars)).unwrap();
    let url = output["queue"]["value"].as_str().unwrap();
    let dead = output["dead_queue"]["value"].as_str().unwrap();
    let key = output["queue_key_arn"]["value"].as_str().unwrap();
    wait(|| count(&root.0, "scheduler", "messages") == 1).await;
    let (cipher, metadata): (String, String) = db(&root.0, "scheduler")
        .query_row("SELECT body,encryption FROM messages", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .unwrap();
    assert!(!cipher.contains("development"));
    assert_eq!(
        serde_json::from_str::<Value>(&metadata).unwrap()["Remote"],
        true
    );
    let body: Value = serde_json::from_str(receive(se, url)["Body"].as_str().unwrap()).unwrap();
    assert_eq!(
        body,
        json!({"environment":"development","schedule":output["schedule"]["value"],"attempt":"1"})
    );
    eprintln!("Terraform AWS {version}: imports");
    for (address, id) in [
        ("aws_scheduler_schedule_group.jobs", "scheduled-jobs"),
        ("aws_scheduler_schedule.work", "scheduled-jobs/hourly-work"),
        (
            "aws_sqs_queue.work",
            "https://sqs.us-east-1.amazonaws.com/000000000000/scheduled-work",
        ),
        (
            "aws_sqs_queue.dead",
            "https://sqs.us-east-1.amazonaws.com/000000000000/scheduled-dead",
        ),
        ("aws_kms_key.queues[0]", key),
    ] {
        terraform(&work, &["state", "rm", address], &vars);
        terraform(&work, &["import", address, id], &vars);
        terraform(&work, &["plan", "-detailed-exitcode"], &vars);
    }
    eprintln!("Terraform AWS {version}: snapshots through updates and independent restarts");
    discover(&root.0, json!({}));
    // SQS can keep using cached data keys during KMS outages. Restart to test
    // an uncached producer without changing the queue's configured reuse period.
    drop(process);
    let (process, current) = start(&root.0, "scheduler", &source).await;
    assert_eq!(current, found);
    db(&root.0, "scheduler")
        .execute("UPDATE scheduler_schedules SET due=0", [])
        .unwrap();
    wait(||db(&root.0,"scheduler").query_row("SELECT EXISTS(SELECT 1 FROM scheduler_deliveries WHERE last_error LIKE '%ServiceDisabled%')",[],|r|r.get::<_,bool>(0)).unwrap()).await;
    vars.push("-var=environment=staging".into());
    terraform(&work, &["apply", "-auto-approve"], &vars);
    drop(process);
    drop(key_process);
    let (_key_process, current_keys) = start(&root.0, "kms", &kms).await;
    assert_eq!(current_keys, keys);
    let (_process, current) = start(&root.0, "scheduler", &source).await;
    assert_eq!(current, found);
    discover(&root.0, keys.clone());
    let body: Value = serde_json::from_str(receive(se, url)["Body"].as_str().unwrap()).unwrap();
    assert_eq!(body["environment"], "development");
    assert_eq!(body["attempt"], "1");
    db(&root.0, "scheduler")
        .execute("UPDATE scheduler_schedules SET due=0", [])
        .unwrap();
    let body: Value = serde_json::from_str(receive(se, url)["Body"].as_str().unwrap()).unwrap();
    assert_eq!(body["environment"], "staging");
    terraform(&work, &["plan", "-detailed-exitcode"], &vars);
    eprintln!("Terraform AWS {version}: terminal encryption recovery");
    aws(ke, "kms", "disable-key", json!({"KeyId":key}));
    drop(_process);
    let (_process, current) = start(&root.0, "scheduler", &source).await;
    assert_eq!(current, found);
    db(&root.0, "scheduler")
        .execute("UPDATE scheduler_schedules SET due=0", [])
        .unwrap();
    wait(||db(&root.0,"scheduler").query_row("SELECT EXISTS(SELECT 1 FROM scheduler_deliveries WHERE terminal IS NOT NULL AND last_error LIKE '%KmsDisabled%')",[],|r|r.get::<_,bool>(0)).unwrap()).await;
    let terminal: String = db(&root.0, "scheduler")
        .query_row("SELECT terminal FROM scheduler_deliveries", [], |r| {
            r.get(0)
        })
        .unwrap();
    let terminal: Value = serde_json::from_str(&terminal).unwrap();
    assert_eq!(terminal["Attributes"]["RETRY_ATTEMPTS"], "2");
    aws(ke, "kms", "enable-key", json!({"KeyId":key}));
    let message = receive(se, dead);
    assert_eq!(
        serde_json::from_str::<Value>(message["Body"].as_str().unwrap()).unwrap(),
        terminal["Request"]
    );
    for (name, value) in terminal["Attributes"].as_object().unwrap() {
        assert_eq!(&message["MessageAttributes"][name]["StringValue"], value);
    }
    assert_eq!(count(&root.0, "scheduler", "messages"), 0);
    // Terraform repairs real drift in the group before destroying all resources.
    aws(
        se,
        "scheduler",
        "tag-resource",
        json!({"ResourceArn":output["group"]["value"],"Tags":[{"Key":"Environment","Value":"external"}]}),
    );
    terraform(&work, &["apply", "-auto-approve"], &vars);
    terraform(&work, &["plan", "-detailed-exitcode"], &vars);
    eprintln!("Terraform AWS {version}: destruction");
    terraform(&work, &["destroy", "-auto-approve"], &vars);
    assert_eq!(count(&root.0, "scheduler", "queues"), 0);
    assert_eq!(count(&root.0, "scheduler", "scheduler_schedules"), 0);
    assert_eq!(count(&root.0, "scheduler", "scheduler_deliveries"), 0);
    assert_eq!(
        aws(ke, "kms", "describe-key", json!({"KeyId":key}))["KeyMetadata"]["KeyState"],
        "PendingDeletion"
    );
    eprintln!("Terraform AWS {version}: encrypted Scheduler lifecycle passed");
}
#[tokio::test]
#[ignore = "Requires Scheduler/SQS, KMS, AWS CLI and Terraform"]
async fn terraform_encrypted_scheduler_aws_5() {
    terraform_encrypted_lifecycle("5.100.0").await;
}
#[tokio::test]
#[ignore = "Requires Scheduler/SQS, KMS, AWS CLI and Terraform"]
async fn terraform_encrypted_scheduler_aws_6() {
    terraform_encrypted_lifecycle("6.74.0").await;
}
