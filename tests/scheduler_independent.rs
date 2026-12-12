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
#[ignore = "Requires standalone Scheduler/SQS and combined Scheduler/SQS executables and AWS CLI"]
async fn scheduled_fifo_keeps_request_across_discovery_loss_restart_and_ack_failure() {
    let source = std::env::var("AWS_MOCK_SCHEDULER_BINARY").unwrap();
    let queues = std::env::var("AWS_MOCK_SQS_BINARY").unwrap();
    let root = Directory(
        std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("scheduler-sqs-{}", uuid::Uuid::new_v4())),
    );
    std::fs::create_dir_all(&root.0).unwrap();
    let _roles = roles(&root.0).await;
    let (_queue, endpoints) = start(&root.0, "sqs", &queues).await;
    let qe = endpoints["sqs"].as_str().unwrap();
    let url = aws(qe,"sqs","create-queue",json!({"QueueName":"scheduled.fifo","Attributes":{"FifoQueue":"true","ContentBasedDeduplication":"true"}}))["QueueUrl"].as_str().unwrap().to_owned();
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
        json!({"services":role_endpoints(&root.0,json!({}))}).to_string(),
    )
    .unwrap();
    let (process, endpoints) = start(&root.0, "scheduler", &source).await;
    let se = endpoints["scheduler"].as_str().unwrap();
    let mut config = schedule("fifo", &arn, "sqs");
    config["Target"]["SqsParameters"] = json!({"MessageGroupId":"scheduled"});
    aws(se, "scheduler", "create-schedule", config);
    let owner: String = db(&root.0, "scheduler")
        .query_row("SELECT target_source FROM scheduler_schedules", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(
        owner, "sqs",
        "A standalone Scheduler must bind its SQS target through discovery"
    );
    wait(|| count(&root.0, "scheduler", "scheduler_remote_requests") == 1).await;
    let saved: String = db(&root.0, "scheduler")
        .query_row("SELECT request FROM scheduler_remote_requests", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(
        db(&root.0, "scheduler")
            .query_row("SELECT attempts FROM scheduler_deliveries", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
    db(&root.0,"scheduler").execute_batch("CREATE TRIGGER fail_ack BEFORE DELETE ON scheduler_deliveries BEGIN SELECT RAISE(FAIL,'source acknowledgement failed'); END;").unwrap();
    std::fs::write(
        root.0.join("discovery.json"),
        json!({"services":role_endpoints(&root.0,json!({"sqs":qe}))}).to_string(),
    )
    .unwrap();
    wait(|| count(&root.0, "sqs", "messages") == 1).await;
    drop(process);
    let (restarted, current) = start(&root.0, "scheduler", &source).await;
    assert_eq!(current, endpoints);
    tokio::time::sleep(Duration::from_millis(1300)).await;
    assert_eq!(count(&root.0, "sqs", "messages"), 1);
    assert_eq!(
        db(&root.0, "scheduler")
            .query_row("SELECT request FROM scheduler_remote_requests", [], |r| {
                r.get::<_, String>(0)
            })
            .unwrap(),
        saved
    );
    db(&root.0, "scheduler")
        .execute_batch("DROP TRIGGER fail_ack")
        .unwrap();
    wait(|| count(&root.0, "scheduler", "scheduler_deliveries") == 0).await;
    assert_eq!(count(&root.0, "scheduler", "scheduler_remote_requests"), 0);
    let received = aws(
        qe,
        "sqs",
        "receive-message",
        json!({"QueueUrl":url,"WaitTimeSeconds":1}),
    );
    let payload: Value =
        serde_json::from_str(received["Messages"][0]["Body"].as_str().unwrap()).unwrap();
    assert_eq!(payload["kind"], "sqs");
    assert_eq!(payload["attempt"], "1");
    assert_eq!(payload["execution"].as_str().unwrap().len(), 16);
    assert_eq!(
        db(&root.0, "scheduler")
            .query_row(
                "SELECT count(*) FROM sqlite_master WHERE name='queues'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        0
    );
    aws(
        qe,
        "sqs",
        "delete-message",
        json!({"QueueUrl":url,"ReceiptHandle":received["Messages"][0]["ReceiptHandle"]}),
    );
    drop(restarted);
    let full = std::env::var("AWS_MOCK_SCHEDULER_FULL_BINARY").unwrap();
    let (mut running, current) = start(&root.0, "scheduler", &full).await;
    assert_eq!(current["scheduler"], se);
    aws(
        se,
        "sqs",
        "create-queue",
        json!({"QueueName":"scheduled.fifo","Attributes":{"FifoQueue":"true","ContentBasedDeduplication":"true"}}),
    );
    for stage in ["added-modules", "removed-modules"] {
        let mut updated = schedule("fifo", &arn, stage);
        updated["Target"]["SqsParameters"] = json!({"MessageGroupId":"scheduled"});
        updated["State"] = json!("DISABLED");
        aws(se, "scheduler", "update-schedule", updated.clone());
        updated["State"] = json!("ENABLED");
        aws(se, "scheduler", "update-schedule", updated);
        wait(|| count(&root.0, "sqs", "messages") == 1).await;
        assert_eq!(
            count(&root.0, "scheduler", "messages"),
            0,
            "Remote work moved into the added local queue"
        );
        let message = aws(
            qe,
            "sqs",
            "receive-message",
            json!({"QueueUrl":url,"WaitTimeSeconds":1}),
        );
        assert_eq!(
            serde_json::from_str::<Value>(message["Messages"][0]["Body"].as_str().unwrap())
                .unwrap()["kind"],
            stage
        );
        aws(
            qe,
            "sqs",
            "delete-message",
            json!({"QueueUrl":url,"ReceiptHandle":message["Messages"][0]["ReceiptHandle"]}),
        );
        if stage == "added-modules" {
            drop(running);
            let (next, current) = start(&root.0, "scheduler", &source).await;
            assert_eq!(current["scheduler"], se);
            running = next;
        }
    }
}

#[tokio::test]
#[ignore = "Requires independent Scheduler/SQS/SNS/Kinesis/EventBridge/Step Functions/Lambda/Logs executables, AWS CLI, zip and native Python Lambda runtime"]
async fn every_templated_target_delivers_real_data_between_independent_processes() {
    use base64::Engine;
    let root = Directory(
        std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("scheduler-targets-{}", uuid::Uuid::new_v4())),
    );
    std::fs::create_dir_all(&root.0).unwrap();
    let _roles = roles(&root.0).await;
    let mut processes = Vec::new();
    let mut endpoints = serde_json::Map::new();
    for (name, variable) in [
        ("sqs", "SQS"),
        ("sns", "SNS"),
        ("kinesis", "KINESIS"),
        ("events", "EVENTBRIDGE"),
        ("states", "STEPFUNCTIONS"),
        ("lambda", "LAMBDA"),
        ("logs", "LOGS"),
        ("scheduler", "SCHEDULER"),
    ] {
        let binary = std::env::var(format!("AWS_MOCK_{variable}_BINARY")).unwrap();
        let (process, services) = start(&root.0, name, &binary).await;
        processes.push(process);
        endpoints.insert(name.into(), services[name].clone());
    }
    std::fs::write(
        root.0.join("discovery.json"),
        json!({"services":role_endpoints(&root.0,json!(endpoints))}).to_string(),
    )
    .unwrap();
    let endpoint = |name: &str| endpoints[name].as_str().unwrap();
    let url = aws(
        endpoint("sqs"),
        "sqs",
        "create-queue",
        json!({"QueueName":"scheduled-results"}),
    )["QueueUrl"]
        .as_str()
        .unwrap()
        .to_owned();
    let queue = aws(
        endpoint("sqs"),
        "sqs",
        "get-queue-attributes",
        json!({"QueueUrl":url,"AttributeNames":["QueueArn"]}),
    )["Attributes"]["QueueArn"]
        .as_str()
        .unwrap()
        .to_owned();
    let topic = aws(
        endpoint("sns"),
        "sns",
        "create-topic",
        json!({"Name":"scheduled"}),
    )["TopicArn"]
        .as_str()
        .unwrap()
        .to_owned();
    aws(
        endpoint("sns"),
        "sns",
        "subscribe",
        json!({"TopicArn":topic,"Protocol":"sqs","Endpoint":queue,"Attributes":{"RawMessageDelivery":"true"}}),
    );
    aws(
        endpoint("kinesis"),
        "kinesis",
        "create-stream",
        json!({"StreamName":"scheduled","ShardCount":1}),
    );
    let stream = aws(
        endpoint("kinesis"),
        "kinesis",
        "describe-stream",
        json!({"StreamName":"scheduled"}),
    )["StreamDescription"]["StreamARN"]
        .as_str()
        .unwrap()
        .to_owned();
    let bus = aws(
        endpoint("events"),
        "events",
        "create-event-bus",
        json!({"Name":"scheduled"}),
    )["EventBusArn"]
        .as_str()
        .unwrap()
        .to_owned();
    aws(
        endpoint("events"),
        "events",
        "put-rule",
        json!({"Name":"scheduled","EventBusName":bus,"EventPattern":"{\"source\":[\"scheduler.test\"]}"}),
    );
    aws(
        endpoint("events"),
        "events",
        "put-targets",
        json!({"Rule":"scheduled","EventBusName":bus,"Targets":[{"Id":"queue","Arn":queue,"InputPath":"$.detail"}]}),
    );
    let machine = aws(endpoint("states"),"stepfunctions","create-state-machine",json!({"name":"scheduled","roleArn":"arn:aws:iam::000000000000:role/states","definition":"{\"StartAt\":\"Echo\",\"States\":{\"Echo\":{\"Type\":\"Pass\",\"End\":true}}}"}))["stateMachineArn"].as_str().unwrap().to_owned();
    // Application fixture: a real native Lambda forwards its received event using
    // the service endpoint injected by Lambda discovery, without third-party SDKs.
    std::fs::write(root.0.join("app.py"),r#"import json, os, urllib.request

def handler(event, context):
    body = json.dumps({'QueueUrl': os.environ['QUEUE_URL'], 'MessageBody': json.dumps(event)}).encode()
    request = urllib.request.Request(os.environ['AWS_ENDPOINT_URL_SQS'], data=body, headers={'Content-Type': 'application/x-amz-json-1.0', 'X-Amz-Target': 'AmazonSQS.SendMessage'})
    with urllib.request.urlopen(request, timeout=5) as response:
        response.read()
    print('scheduled native invocation', flush=True)
    return event
"#).unwrap();
    assert!(
        Command::new("zip")
            .current_dir(&root.0)
            .args(["-q", "function.zip", "app.py"])
            .status()
            .unwrap()
            .success()
    );
    let code = base64::engine::general_purpose::STANDARD
        .encode(std::fs::read(root.0.join("function.zip")).unwrap());
    aws(
        role_endpoints(&root.0, json!({}))["iam"].as_str().unwrap(),
        "iam",
        "create-role",
        json!({
            "RoleName":"lambda", "AssumeRolePolicyDocument":json!({"Version":"2012-10-17","Statement":[{
                "Effect":"Allow","Action":"sts:AssumeRole","Principal":{"Service":"lambda.amazonaws.com"}
            }]}).to_string()
        }),
    );
    let function = aws(
        endpoint("lambda"),
        "lambda",
        "create-function",
        json!({"FunctionName":"scheduled","Runtime":"python3.12","Handler":"app.handler","Role":"arn:aws:iam::000000000000:role/lambda","Timeout":10,"MemorySize":128,"Environment":{"Variables":{"QUEUE_URL":url}},"Code":{"ZipFile":code},"Publish":true}),
    );
    let alias = aws(
        endpoint("lambda"),
        "lambda",
        "create-alias",
        json!({"FunctionName":function["FunctionName"],"Name":"live","FunctionVersion":function["Version"]}),
    )["AliasArn"]
        .as_str()
        .unwrap()
        .to_owned();
    for (kind, arn) in [
        ("sqs", queue.as_str()),
        ("sns", topic.as_str()),
        ("kinesis", stream.as_str()),
        ("events", bus.as_str()),
        ("states", machine.as_str()),
        ("lambda", alias.as_str()),
    ] {
        let mut config = schedule(kind, arn, kind);
        match kind {
            "kinesis" => {
                config["Target"]["KinesisParameters"] = json!({"PartitionKey":"scheduled"})
            }
            "events" => {
                config["Target"]["EventBridgeParameters"] =
                    json!({"Source":"scheduler.test","DetailType":"scheduled"})
            }
            _ => {}
        }
        aws(
            endpoint("scheduler"),
            "scheduler",
            "create-schedule",
            config,
        );
    }
    wait(|| count(&root.0, "scheduler", "scheduler_deliveries") == 0).await;
    assert_eq!(count(&root.0, "scheduler", "scheduler_remote_requests"), 0);
    wait(|| count(&root.0, "sqs", "messages") == 4).await;
    let delivered = aws(
        endpoint("sqs"),
        "sqs",
        "receive-message",
        json!({"QueueUrl":url,"MaxNumberOfMessages":10,"WaitTimeSeconds":1}),
    );
    let mut kinds = Vec::new();
    for message in delivered["Messages"].as_array().unwrap() {
        let payload: Value = serde_json::from_str(message["Body"].as_str().unwrap()).unwrap();
        kinds.push(payload["kind"].as_str().unwrap().to_owned());
        assert_eq!(payload["attempt"], "1");
        assert_eq!(payload["execution"].as_str().unwrap().len(), 16);
        assert!(
            payload["schedule"]
                .as_str()
                .unwrap()
                .ends_with(payload["kind"].as_str().unwrap())
        );
    }
    kinds.sort();
    assert_eq!(kinds, ["events", "lambda", "sns", "sqs"]);
    let iterator=aws(endpoint("kinesis"),"kinesis","get-shard-iterator",json!({"StreamName":"scheduled","ShardId":"shardId-000000000000","ShardIteratorType":"TRIM_HORIZON"}))["ShardIterator"].as_str().unwrap().to_owned();
    let records = aws(
        endpoint("kinesis"),
        "kinesis",
        "get-records",
        json!({"ShardIterator":iterator}),
    );
    assert_eq!(records["Records"].as_array().unwrap().len(), 1);
    let payload: Value = serde_json::from_slice(
        &base64::engine::general_purpose::STANDARD
            .decode(records["Records"][0]["Data"].as_str().unwrap())
            .unwrap(),
    )
    .unwrap();
    assert_eq!(payload["kind"], "kinesis");
    let executions = aws(
        endpoint("states"),
        "stepfunctions",
        "list-executions",
        json!({"stateMachineArn":machine}),
    );
    assert_eq!(executions["executions"].as_array().unwrap().len(), 1);
    let execution = aws(
        endpoint("states"),
        "stepfunctions",
        "describe-execution",
        json!({"executionArn":executions["executions"][0]["executionArn"]}),
    );
    assert_eq!(execution["status"], "SUCCEEDED");
    assert_eq!(
        serde_json::from_str::<Value>(execution["output"].as_str().unwrap()).unwrap()["kind"],
        "states"
    );
    let captured = aws(
        endpoint("logs"),
        "logs",
        "filter-log-events",
        json!({"logGroupName":"/aws/lambda/scheduled"}),
    );
    assert!(captured["events"].as_array().unwrap().iter().any(|e| {
        e["message"]
            .as_str()
            .unwrap()
            .contains("scheduled native invocation")
    }));
    assert_eq!(db(&root.0,"scheduler").query_row("SELECT count(*) FROM sqlite_master WHERE name IN ('queues','sns_topics','lambda_functions','kinesis_streams','eventbridge_buses','stepfunctions_machines')",[],|r|r.get::<_,i64>(0)).unwrap(),0);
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
#[ignore = "Requires standalone Scheduler/SQS executables, AWS CLI and Terraform"]
async fn terraform_independent_schedules_import_update_restart_and_destroy() {
    let source = std::env::var("AWS_MOCK_SCHEDULER_BINARY").unwrap();
    let destination = std::env::var("AWS_MOCK_SQS_BINARY").unwrap();
    for version in ["5.100.0", "6.74.0"] {
        eprintln!("Terraform AWS {version}: independent Scheduler/SQS");
        let root = Directory(
            std::env::current_dir()
                .unwrap()
                .join(".work")
                .join(format!("scheduler-tf-{}", uuid::Uuid::new_v4())),
        );
        std::fs::create_dir_all(root.0.join("s")).unwrap();
        let _roles = roles(&root.0).await;
        let (mut queue_process, queues) = start(&root.0, "sqs", &destination).await;
        let (mut source_process, scheduler) = start(&root.0, "scheduler", &source).await;
        let qe = queues["sqs"].as_str().unwrap();
        let se = scheduler["scheduler"].as_str().unwrap();
        let endpoints = role_endpoints(&root.0, json!({"sqs":qe,"scheduler":se}));
        std::fs::write(
            root.0.join("discovery.json"),
            json!({"services":endpoints}).to_string(),
        )
        .unwrap();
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
            "-var=environment=one".into(),
            "-var=enabled=false".into(),
        ];
        terraform(&work, &["init", "-lockfile=readonly"], &vars);
        terraform(&work, &["apply", "-auto-approve"], &vars);
        terraform(&work, &["plan", "-detailed-exitcode"], &vars);
        let outputs: Value =
            serde_json::from_str(&terraform(&work, &["output", "-json"], &vars)).unwrap();
        let url = outputs["queue"]["value"].as_str().unwrap();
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
        ] {
            terraform(&work, &["state", "rm", address], &vars);
            terraform(&work, &["import", address, id], &vars);
            terraform(&work, &["plan", "-detailed-exitcode"], &vars);
        }
        let receive = || {
            let received = aws(
                qe,
                "sqs",
                "receive-message",
                json!({"QueueUrl":url,"WaitTimeSeconds":10,"MaxNumberOfMessages":10}),
            );
            assert_eq!(received["Messages"].as_array().unwrap().len(), 1);
            let payload: Value =
                serde_json::from_str(received["Messages"][0]["Body"].as_str().unwrap()).unwrap();
            aws(
                qe,
                "sqs",
                "delete-message",
                json!({"QueueUrl":url,"ReceiptHandle":received["Messages"][0]["ReceiptHandle"]}),
            );
            payload
        };
        vars[3] = "-var=enabled=true".into();
        terraform(&work, &["apply", "-auto-approve"], &vars);
        assert_eq!(
            receive(),
            json!({"environment":"one","schedule":outputs["schedule"]["value"],"attempt":"1"})
        );
        wait(|| count(&root.0, "scheduler", "scheduler_deliveries") == 0).await;
        drop(source_process);
        drop(queue_process);
        let (next, current) = start(&root.0, "sqs", &destination).await;
        queue_process = next;
        assert_eq!(current, queues);
        let (next, current) = start(&root.0, "scheduler", &source).await;
        source_process = next;
        assert_eq!(current, scheduler);
        terraform(&work, &["plan", "-detailed-exitcode"], &vars);
        assert_eq!(count(&root.0, "sqs", "messages"), 0);
        vars[2] = "-var=environment=two".into();
        vars[3] = "-var=enabled=false".into();
        terraform(&work, &["apply", "-auto-approve"], &vars);
        vars[3] = "-var=enabled=true".into();
        terraform(&work, &["apply", "-auto-approve"], &vars);
        assert_eq!(
            receive(),
            json!({"environment":"two","schedule":outputs["schedule"]["value"],"attempt":"1"})
        );
        terraform(&work, &["plan", "-detailed-exitcode"], &vars);
        let owners: (String, String) = db(&root.0, "scheduler")
            .query_row(
                "SELECT target_source,dead_letter_source FROM scheduler_schedules",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(owners, ("sqs".into(), "sqs".into()));
        terraform(&work, &["destroy", "-auto-approve"], &vars);
        assert_eq!(count(&root.0, "scheduler", "scheduler_schedules"), 0);
        assert_eq!(count(&root.0, "scheduler", "scheduler_deliveries"), 0);
        assert_eq!(count(&root.0, "sqs", "queues"), 0);
        drop(source_process);
        drop(queue_process);
        eprintln!("Terraform AWS {version}: passed");
    }
}

#[tokio::test]
#[ignore = "Requires standalone Scheduler/SNS/SQS executables and AWS CLI"]
async fn remote_terminal_snapshot_survives_update_outage_and_restart() {
    let source = std::env::var("AWS_MOCK_SCHEDULER_BINARY").unwrap();
    let topics = std::env::var("AWS_MOCK_SNS_BINARY").unwrap();
    let queues = std::env::var("AWS_MOCK_SQS_BINARY").unwrap();
    let root = Directory(
        std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("scheduler-terminal-{}", uuid::Uuid::new_v4())),
    );
    std::fs::create_dir_all(&root.0).unwrap();
    let _roles = roles(&root.0).await;
    let (_topics, topic_endpoints) = start(&root.0, "sns", &topics).await;
    let (_queues, queue_endpoints) = start(&root.0, "sqs", &queues).await;
    let te = topic_endpoints["sns"].as_str().unwrap();
    let qe = queue_endpoints["sqs"].as_str().unwrap();
    let create_queue = |name| {
        let url = aws(qe, "sqs", "create-queue", json!({"QueueName":name}))["QueueUrl"]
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
        (url, arn)
    };
    let (dead_url, dead_arn) = create_queue("dead");
    let (result_url, result_arn) = create_queue("result");
    let ready = aws(te, "sns", "create-topic", json!({"Name":"ready"}))["TopicArn"]
        .as_str()
        .unwrap()
        .to_owned();
    aws(
        te,
        "sns",
        "subscribe",
        json!({"TopicArn":ready,"Protocol":"sqs","Endpoint":result_arn,"Attributes":{"RawMessageDelivery":"true"}}),
    );
    std::fs::write(
        root.0.join("discovery.json"),
        json!({"services":role_endpoints(&root.0,json!({"sns":te}))}).to_string(),
    )
    .unwrap();
    let (process, endpoints) = start(&root.0, "scheduler", &source).await;
    let se = endpoints["scheduler"].as_str().unwrap();
    let missing = "arn:aws:sns:us-east-1:000000000000:missing";
    let mut config = schedule("terminal", missing, "failed-original");
    config["Target"]["DeadLetterConfig"] = json!({"Arn":dead_arn});
    config["Target"]["RetryPolicy"] =
        json!({"MaximumRetryAttempts":0,"MaximumEventAgeInSeconds":60});
    aws(se, "scheduler", "create-schedule", config.clone());
    wait(|| {
        db(&root.0, "scheduler")
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM scheduler_deliveries WHERE terminal IS NOT NULL)",
                [],
                |r| r.get::<_, bool>(0),
            )
            .unwrap()
    })
    .await;
    let saved: String = db(&root.0, "scheduler")
        .query_row("SELECT request FROM scheduler_remote_requests", [], |r| {
            r.get(0)
        })
        .unwrap();
    let request: Value = serde_json::from_str(&saved).unwrap();
    assert_eq!(request.as_object().unwrap().len(), 2);
    config["Target"]["Arn"] = json!(ready);
    config["Target"]["Input"] = json!("{\"kind\":\"new-occurrence\"}");
    aws(se, "scheduler", "update-schedule", config.clone());
    drop(process);
    let (_restarted, current) = start(&root.0, "scheduler", &source).await;
    assert_eq!(current, endpoints);
    std::fs::write(
        root.0.join("discovery.json"),
        json!({"services":role_endpoints(&root.0,json!({"sns":te,"sqs":qe}))}).to_string(),
    )
    .unwrap();
    wait(|| count(&root.0, "scheduler", "scheduler_deliveries") == 0).await;
    assert_eq!(count(&root.0, "scheduler", "scheduler_remote_requests"), 0);
    let dead = aws(
        qe,
        "sqs",
        "receive-message",
        json!({"QueueUrl":dead_url,"WaitTimeSeconds":5,"MessageAttributeNames":["All"]}),
    );
    assert_eq!(dead["Messages"].as_array().unwrap().len(), 1);
    assert_eq!(
        serde_json::from_str::<Value>(dead["Messages"][0]["Body"].as_str().unwrap()).unwrap(),
        request
    );
    let attributes = &dead["Messages"][0]["MessageAttributes"];
    assert_eq!(attributes["ERROR_CODE"]["StringValue"], "NotFound");
    assert_eq!(attributes["TARGET_ARN"]["StringValue"], missing);
    assert_eq!(attributes["RETRY_ATTEMPTS"]["StringValue"], "0");
    assert_eq!(
        attributes["EXECUTION_ID"]["StringValue"],
        serde_json::from_str::<Value>(request["Message"].as_str().unwrap()).unwrap()["execution"]
    );
    assert!(
        aws(qe, "sqs", "receive-message", json!({"QueueUrl":result_url}))["Messages"]
            .as_array()
            .is_none_or(|m| m.is_empty())
    );
    config["State"] = json!("DISABLED");
    aws(se, "scheduler", "update-schedule", config.clone());
    config["State"] = json!("ENABLED");
    aws(se, "scheduler", "update-schedule", config);
    let result = aws(
        qe,
        "sqs",
        "receive-message",
        json!({"QueueUrl":result_url,"WaitTimeSeconds":5}),
    );
    assert_eq!(
        result["Messages"][0]["Body"],
        "{\"kind\":\"new-occurrence\"}"
    );
}
