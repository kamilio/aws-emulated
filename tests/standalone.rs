#![cfg(all(feature = "cli", unix))]

use serde_json::{Value, json};
use std::{
    fs,
    io::{Read, Write},
    net::TcpStream,
    path::PathBuf,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

struct Process {
    child: Child,
}
impl Process {
    fn stop(&mut self) {
        if self.child.try_wait().unwrap().is_none() {
            Command::new("kill")
                .args(["-TERM", &self.child.id().to_string()])
                .status()
                .unwrap();
            let deadline = Instant::now() + Duration::from_secs(10);
            while self.child.try_wait().unwrap().is_none() {
                assert!(Instant::now() < deadline, "process did not stop");
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    }
}
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
struct Workspace(PathBuf);
impl Workspace {
    fn new() -> Self {
        let path = std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("standalone-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }
    fn server(&self, database: &str) -> Process {
        self.server_at(database, "127.0.0.1:0")
    }
    fn server_at(&self, database: &str, bind: &str) -> Process {
        Process {
            child: Command::new(env!("CARGO_BIN_EXE_aws-mock"))
                .args(["--bind", bind, "--data"])
                .arg(self.0.join(database))
                .arg("--endpoint-file")
                .arg(self.0.join("endpoint.json"))
                .env_remove("AWS_MOCK_ENDPOINT")
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap(),
        }
    }
}
impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn announcement(path: &std::path::Path, process: &mut Process) -> Value {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        assert!(
            process.child.try_wait().unwrap().is_none(),
            "process exited before publishing endpoints"
        );
        if let Ok(bytes) = fs::read(path) {
            let document: Value = serde_json::from_slice(&bytes).unwrap();
            if document["pid"] == json!(process.child.id()) {
                return document;
            }
        }
        assert!(Instant::now() < deadline, "endpoints not published");
        std::thread::sleep(Duration::from_millis(20));
    }
}
fn health(endpoint: &str) -> Value {
    let mut socket = TcpStream::connect(endpoint.strip_prefix("http://").unwrap()).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    socket
        .write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .unwrap();
    let mut response = String::new();
    socket.read_to_string(&mut response).unwrap();
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    serde_json::from_str(response.split_once("\r\n\r\n").unwrap().1).unwrap()
}

#[test]
fn endpoint_publication_has_assigned_ports_exclusive_ownership_and_crash_recovery() {
    let workspace = Workspace::new();
    let path = workspace.0.join("endpoint.json");
    let mut first = workspace.server("first.sqlite");
    let document = announcement(&path, &mut first);
    for endpoint in document["services"].as_object().unwrap().values() {
        let endpoint = endpoint.as_str().unwrap();
        assert!(!endpoint.ends_with(":0"));
        let result = health(endpoint);
        assert_eq!(result["status"], "running");
        assert_eq!(
            result["services"]
                .as_object()
                .unwrap()
                .keys()
                .collect::<Vec<_>>(),
            document["services"]
                .as_object()
                .unwrap()
                .keys()
                .collect::<Vec<_>>()
        );
    }
    let mut duplicate = workspace.server("second.sqlite");
    assert!(!duplicate.child.wait().unwrap().success());
    assert_eq!(
        serde_json::from_slice::<Value>(&fs::read(&path).unwrap()).unwrap(),
        document
    );
    assert!(!workspace.0.join("second.sqlite").exists());
    first.child.kill().unwrap();
    first.child.wait().unwrap();
    assert!(path.exists());
    let mut restarted = workspace.server("first.sqlite");
    let replacement = announcement(&path, &mut restarted);
    assert_ne!(replacement["pid"], document["pid"]);
    assert_eq!(replacement["services"], document["services"]);
    restarted.stop();
    assert!(!path.exists());
    assert!(workspace.0.join("first.sqlite").exists());
}

impl Workspace {
    fn stack(&self, services: &[(&str, &str)]) -> Process {
        self.stack_at(services, "127.0.0.1:0", false)
    }
    fn stack_at(&self, services: &[(&str, &str)], bind: &str, tls: bool) -> Process {
        let mut command = Command::new(env!("CARGO_BIN_EXE_aws-mock"));
        command
            .args(["stack", "--bind", bind])
            .arg("--data-dir")
            .arg(&self.0);
        for (name, binary) in services {
            command.arg("--service").arg(format!("{name}={binary}"));
        }
        if tls { command.arg("--tls"); }
        // The launcher must not inherit a public AWS endpoint into its children.
        command.env("AWS_MOCK_ENDPOINT", "https://s3.amazonaws.com");
        Process {
            child: command
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap(),
        }
    }
}
fn await_exit(process: &mut Process) -> std::process::ExitStatus {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(status) = process.child.try_wait().unwrap() {
            return status;
        }
        assert!(Instant::now() < deadline, "process did not exit");
        std::thread::sleep(Duration::from_millis(20));
    }
}
fn await_child_cleanup(workspace: &Workspace) {
    let deadline = Instant::now() + Duration::from_secs(10);
    for service in ["s3", "sqs"] {
        let path = workspace.0.join(service).join("endpoint.json");
        while path.exists() {
            assert!(
                Instant::now() < deadline,
                "child did not clean up: {service}"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        // Endpoint cleanup alone is insufficient: the process must release its database.
        let store = aws_mock::Store::open(&workspace.0.join(service).join("state.sqlite")).unwrap();
        drop(store);
    }
}
async fn sqs_call(client: &reqwest::Client, endpoint: &str, action: &str, body: Value) -> Value {
    let response = client
        .post(endpoint)
        .header("X-Amz-Target", format!("AmazonSQS.{action}"))
        .header("Content-Type", "application/x-amz-json-1.0")
        .json(&body)
        .send()
        .await
        .unwrap();
    let status = response.status();
    let body = response.text().await.unwrap();
    assert!(status.is_success(), "{status}: {body}");
    serde_json::from_str(&body).unwrap()
}

async fn verify_discovered_notification(endpoints: &Value, prefix: &str) {
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let sqs = endpoints["services"]["sqs"].as_str().unwrap();
    let s3 = endpoints["services"]["s3"].as_str().unwrap();
    let queue = sqs_call(
        &client,
        sqs,
        "GetQueueUrl",
        json!({"QueueName":"standalone-jobs"}),
    )
    .await;
    client
        .put(format!("{s3}/standalone-application/{prefix}/probe"))
        .body("Terraform notification delivery")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let received = sqs_call(
            &client,
            sqs,
            "ReceiveMessage",
            json!({"QueueUrl":queue["QueueUrl"],"WaitTimeSeconds":1,"MaxNumberOfMessages":10}),
        )
        .await;
        let mut found = false;
        if let Some(messages) = received["Messages"].as_array() {
            for message in messages {
                let event: Value = serde_json::from_str(message["Body"].as_str().unwrap()).unwrap();
                found |= event["Records"][0]["s3"]["object"]["key"] == format!("{prefix}%2Fprobe");
                sqs_call(
                    &client,
                    sqs,
                    "DeleteMessage",
                    json!({"QueueUrl":queue["QueueUrl"],"ReceiptHandle":message["ReceiptHandle"]}),
                )
                .await;
            }
        }
        if found {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "Terraform configured notification was not delivered"
        );
    }
}

// Process helpers block their calling thread; keep the HTTP client driver running
// while the servers stop, so it observes closed pooled connections before reuse.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "Run with cli,s3 only and AWS_MOCK_SQS_BINARY pointing to a cli,sqs executable"]
async fn independent_services_persist_data_and_stop_together_on_failure() {
    let workspace = Workspace::new();
    let sqs_binary = std::env::var("AWS_MOCK_SQS_BINARY").unwrap();
    let services = [
        ("s3", env!("CARGO_BIN_EXE_aws-mock")),
        ("sqs", sqs_binary.as_str()),
    ];
    let mut stack = workspace.stack(&services);
    let endpoints = announcement(&workspace.0.join("endpoints.json"), &mut stack);
    let s3 = endpoints["services"]["s3"].as_str().unwrap();
    let sqs = endpoints["services"]["sqs"].as_str().unwrap();
    assert_ne!(s3, sqs);
    assert_eq!(health(s3)["services"], json!({"s3": "running"}));
    assert_eq!(health(sqs)["services"], json!({"sqs": "running"}));
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    client
        .put(format!("{s3}/test-bucket"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    client
        .put(format!("{s3}/test-bucket/hello"))
        .body("persistent object")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let queue = sqs_call(
        &client,
        sqs,
        "CreateQueue",
        json!({"QueueName":"test-queue"}),
    )
    .await;
    assert!(queue["QueueUrl"].as_str().unwrap().starts_with(sqs));
    sqs_call(
        &client,
        sqs,
        "SendMessage",
        json!({"QueueUrl":queue["QueueUrl"],"MessageBody":"persistent message"}),
    )
    .await;
    let mut duplicate = workspace.stack(&services);
    assert!(!await_exit(&mut duplicate).success());
    assert_eq!(health(s3)["status"], "running");
    stack.stop();
    assert!(!workspace.0.join("endpoints.json").exists());
    await_child_cleanup(&workspace);
    let mut stack = workspace.stack(&services);
    let endpoints = announcement(&workspace.0.join("endpoints.json"), &mut stack);
    let s3 = endpoints["services"]["s3"].as_str().unwrap();
    let sqs = endpoints["services"]["sqs"].as_str().unwrap();
    let body = client
        .get(format!("{s3}/test-bucket/hello"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .text()
        .await
        .unwrap();
    assert_eq!(body, "persistent object");
    let queue = sqs_call(
        &client,
        sqs,
        "GetQueueUrl",
        json!({"QueueName":"test-queue"}),
    )
    .await;
    assert!(queue["QueueUrl"].as_str().unwrap().starts_with(sqs));
    let messages = sqs_call(
        &client,
        sqs,
        "ReceiveMessage",
        json!({"QueueUrl":queue["QueueUrl"]}),
    )
    .await;
    assert_eq!(messages["Messages"][0]["Body"], "persistent message");
    // One child's failure must withdraw discovery and stop its sibling.
    let sqs_info: Value =
        serde_json::from_slice(&fs::read(workspace.0.join("sqs/endpoint.json")).unwrap()).unwrap();
    Command::new("kill")
        .args(["-TERM", &sqs_info["pid"].to_string()])
        .status()
        .unwrap();
    assert!(!await_exit(&mut stack).success());
    assert!(!workspace.0.join("endpoints.json").exists());
    await_child_cleanup(&workspace);
    // The launcher must release ownership even after a child fails.
    let mut stack = workspace.stack(&services);
    announcement(&workspace.0.join("endpoints.json"), &mut stack);
    stack.stop();
    await_child_cleanup(&workspace);
}

#[test]
#[ignore = "Run with cli,s3 only and AWS_MOCK_SQS_BINARY pointing to a cli,sqs executable"]
fn launcher_rejects_wrong_binaries_and_cleans_up_after_spawn_failure() {
    let workspace = Workspace::new();
    let binary = env!("CARGO_BIN_EXE_aws-mock");
    let sqs_binary = std::env::var("AWS_MOCK_SQS_BINARY").unwrap();
    // Pointing a service name at the wrong executable cannot publish a ready stack.
    let mut stack = workspace.stack(&[("s3", binary), ("sqs", binary)]);
    assert!(!await_exit(&mut stack).success());
    assert!(!workspace.0.join("endpoints.json").exists());
    await_child_cleanup(&workspace);
    // The first child must be reaped if spawning the next one fails.
    let invalid = workspace.0.join("not-executable");
    fs::write(&invalid, b"not executable").unwrap();
    let mut stack = workspace.stack(&[("s3", binary), ("sqs", invalid.to_str().unwrap())]);
    assert!(!await_exit(&mut stack).success());
    await_child_cleanup(&workspace);
    let mut stack = workspace.stack(&[("s3", binary), ("sqs", sqs_binary.as_str())]);
    announcement(&workspace.0.join("endpoints.json"), &mut stack);
    stack.stop();
    await_child_cleanup(&workspace);
}

#[test]
#[cfg(target_os = "linux")]
#[ignore = "Run with cli,s3 only and AWS_MOCK_SQS_BINARY pointing to a cli,sqs executable"]
fn killing_launcher_stops_its_owned_children() {
    let workspace = Workspace::new();
    let sqs_binary = std::env::var("AWS_MOCK_SQS_BINARY").unwrap();
    let services = [
        ("s3", env!("CARGO_BIN_EXE_aws-mock")),
        ("sqs", sqs_binary.as_str()),
    ];
    let mut stack = workspace.stack(&services);
    announcement(&workspace.0.join("endpoints.json"), &mut stack);
    stack.child.kill().unwrap();
    stack.child.wait().unwrap();
    await_child_cleanup(&workspace);
    // A new launcher replaces the stale aggregate announcement after a hard kill.
    let mut replacement = workspace.stack(&services);
    announcement(&workspace.0.join("endpoints.json"), &mut replacement);
    replacement.stop();
    await_child_cleanup(&workspace);
}

#[test]
#[ignore = "Requires cli,s3, AWS_MOCK_SQS_BINARY and .tools/terraform; downloads AWS providers"]
fn terraform_refresh_import_and_destroy_preserve_stable_discovery() {
    terraform_lifecycle(false);
}
#[test]
#[ignore = "Requires cli,s3, AWS_MOCK_SQS_BINARY and .tools/terraform"]
fn terraform_trusted_https_preserves_independent_discovery_and_fanout() {
    terraform_lifecycle(true);
}
fn terraform_lifecycle(tls: bool) {
    let sqs_binary = std::env::var("AWS_MOCK_SQS_BINARY").unwrap();
    let terraform = std::env::var_os("AWS_MOCK_TERRAFORM_BINARY")
        .map(PathBuf::from)
        .unwrap_or_else(|| std::env::current_dir().unwrap().join(".tools/terraform"));
    let runtime = tokio::runtime::Runtime::new().unwrap();
    for version in ["6.74.0", "5.100.0"] {
        let workspace = Workspace::new();
        let configuration = workspace.0.join("terraform");
        fs::create_dir_all(&configuration).unwrap();
        let source = fs::read_to_string("tests/terraform/standalone/main.tf").unwrap();
        fs::write(
            configuration.join("main.tf"),
            source.replace("= 6.74.0", &format!("= {version}")),
        )
        .unwrap();
        fs::copy(
            format!("tests/terraform/provider-compatibility/{version}.lock.hcl"),
            configuration.join(".terraform.lock.hcl"),
        )
        .unwrap();
        let run = |arguments: &[&str]| {
            eprintln!("Terraform {version}: {}", arguments.join(" "));
            let output = configuration.join("command.log");
            let log = fs::File::create(&output).unwrap();
            let mut command = Command::new(&terraform);
            if tls { command.env("AWS_CA_BUNDLE",configuration.join("ca.pem")); }
            let mut process = Process {
                child: command
                    .args(arguments)
                    .current_dir(&configuration)
                    .env("TMPDIR", &workspace.0)
                    .env("TF_VAR_discovery_file", workspace.0.join(if tls {"provider-endpoints.json"} else {"endpoints.json"}))
                    .env("TF_INPUT", "0")
                    .env("CHECKPOINT_DISABLE", "1")
                    .env("AWS_EC2_METADATA_DISABLED", "true")
                    .stdout(log.try_clone().unwrap())
                    .stderr(log)
                    .spawn()
                    .unwrap(),
            };
            let deadline = Instant::now() + Duration::from_secs(300);
            loop {
                if let Some(status) = process.child.try_wait().unwrap() {
                    let output = fs::read_to_string(output).unwrap();
                    assert!(
                        status.success(),
                        "Terraform {version} {arguments:?}: {output}"
                    );
                    return output;
                }
                assert!(Instant::now() < deadline, "Terraform command timed out");
                std::thread::sleep(Duration::from_millis(50));
            }
        };
        let services = [
            ("s3", env!("CARGO_BIN_EXE_aws-mock")),
            ("sqs", sqs_binary.as_str()),
        ];
        let mut stack = workspace.stack_at(&services, "0.0.0.0:0", tls);
        let original = announcement(&workspace.0.join("endpoints.json"), &mut stack);
        let certificate_bundle = |endpoints:&Value| runtime.block_on(async {
            let mut bundle=String::new();
            for service in ["s3","sqs"] {
                let response=reqwest::get(format!("{}/_aws/ca.pem",endpoints["services"][service].as_str().unwrap())).await.unwrap();
                assert!(response.status().is_success());bundle.push_str(&response.text().await.unwrap());
            }
            bundle
        });
        if tls {
            fs::write(configuration.join("ca.pem"),certificate_bundle(&original)).unwrap();
            let mut external=original.clone();
            for value in external["services"].as_object_mut().unwrap().values_mut() {
                *value=json!(value.as_str().unwrap().replacen("http:","https:",1));
            }
            fs::write(workspace.0.join("provider-endpoints.json"),external.to_string()).unwrap();
        }
        run(&["init", "-no-color", "-lockfile=readonly"]);
        run(&["apply", "-no-color", "-auto-approve"]);
        run(&["plan", "-no-color", "-detailed-exitcode"]);
        runtime.block_on(verify_discovered_notification(&original, "development"));
        fs::write(
            configuration.join("settings.auto.tfvars.json"),
            b"{\"environment\":\"updated\"}",
        )
        .unwrap();
        run(&["apply", "-no-color", "-auto-approve"]);
        stack.stop();
        await_child_cleanup(&workspace);
        let mut stack = workspace.stack_at(&services, "0.0.0.0:0", tls);
        let replacement = announcement(&workspace.0.join("endpoints.json"), &mut stack);
        assert_eq!(original["services"], replacement["services"]);
        if tls { assert_eq!(certificate_bundle(&replacement),fs::read_to_string(configuration.join("ca.pem")).unwrap()); }
        run(&["plan", "-no-color", "-detailed-exitcode"]);
        runtime.block_on(verify_discovered_notification(&replacement, "updated"));
        // The provider parses import IDs before contacting the configured local API.
        let queue_url = "https://sqs.us-east-1.amazonaws.com/000000000000/standalone-jobs";
        run(&["state", "rm", "aws_s3_bucket.app", "aws_sqs_queue.jobs"]);
        run(&[
            "import",
            "-no-color",
            "aws_s3_bucket.app",
            "standalone-application",
        ]);
        run(&["import", "-no-color", "aws_sqs_queue.jobs", queue_url]);
        run(&["state", "rm", "aws_s3_bucket_notification.events"]);
        run(&[
            "import",
            "-no-color",
            "aws_s3_bucket_notification.events",
            "standalone-application",
        ]);
        // force_destroy is provider-local metadata and cannot be read from S3.
        run(&["apply", "-no-color", "-auto-approve"]);
        run(&["plan", "-no-color", "-detailed-exitcode"]);
        run(&["destroy", "-no-color", "-auto-approve"]);
        stack.stop();
        await_child_cleanup(&workspace);
    }
}

#[test]
fn publishing_endpoints_never_overwrites_an_unrelated_file() {
    let workspace = Workspace::new();
    let path = workspace.0.join("endpoint.json");
    fs::write(&path, b"existing application data").unwrap();
    let mut process = workspace.server("state.sqlite");
    assert!(!await_exit(&mut process).success());
    assert_eq!(fs::read(&path).unwrap(), b"existing application data");
    assert!(!workspace.0.join("state.sqlite").exists());
}

#[test]
fn saved_listener_conflicts_preserve_addresses_and_explicit_bind_can_move() {
    let workspace = Workspace::new();
    let endpoint_file = workspace.0.join("endpoint.json");
    let saved_file = workspace.0.join("state.sqlite.listener.json");
    let mut server = workspace.server("state.sqlite");
    let original = announcement(&endpoint_file, &mut server);
    let saved = fs::read(&saved_file).unwrap();
    let address: String = serde_json::from_slice(&saved).unwrap();
    server.stop();
    let occupied = std::net::TcpListener::bind(&address).unwrap();
    let mut conflict = workspace.server("state.sqlite");
    assert!(!await_exit(&mut conflict).success());
    assert!(!endpoint_file.exists());
    assert_eq!(fs::read(&saved_file).unwrap(), saved);
    let candidate = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let requested = candidate.local_addr().unwrap().to_string();
    drop(candidate);
    drop(occupied);
    // An invalid advertised endpoint must not save an unsuccessful address change.
    let status = Command::new(env!("CARGO_BIN_EXE_aws-mock"))
        .args(["--bind", &requested, "--endpoint", "invalid", "--data"])
        .arg(workspace.0.join("state.sqlite"))
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .unwrap();
    assert!(!status.success());
    assert_eq!(fs::read(&saved_file).unwrap(), saved);
    let mut moved = workspace.server_at("state.sqlite", &requested);
    let moved_announcement = announcement(&endpoint_file, &mut moved);
    for endpoint in moved_announcement["services"].as_object().unwrap().values() {
        assert_eq!(endpoint, &json!(format!("http://{requested}")));
    }
    assert_ne!(moved_announcement["services"], original["services"]);
    moved.stop();
    let mut resumed = workspace.server("state.sqlite");
    let restored = announcement(&endpoint_file, &mut resumed);
    assert_eq!(restored["services"], moved_announcement["services"]);
    resumed.stop();
}

#[test]
fn invalid_listener_records_are_preserved() {
    let workspace = Workspace::new();
    let path = workspace.0.join("state.sqlite.listener.json");
    for value in [b"unrelated data".as_slice(), br#""127.0.0.1:0""#.as_slice()] {
        fs::write(&path, value).unwrap();
        let mut server = workspace.server("state.sqlite");
        assert!(!await_exit(&mut server).success());
        assert_eq!(fs::read(&path).unwrap(), value);
        assert!(!workspace.0.join("endpoint.json").exists());
    }
}

#[test]
#[ignore = "Run with cli,s3 only and AWS_MOCK_SQS_BINARY pointing to a cli,sqs executable"]
fn stack_honors_bind_arguments_and_environment_without_assigning_shared_ports() {
    let sqs = std::env::var("AWS_MOCK_SQS_BINARY").unwrap();
    for (arguments, environment, probe_ip) in [
        (vec!["stack"], None, "127.0.0.1"),
        (
            vec!["--bind", "127.0.0.2:4566", "stack"],
            Some("127.0.0.3:0"),
            "127.0.0.2",
        ),
        (vec!["stack", "--bind", "0.0.0.0:0"], None, "127.0.0.2"),
        (vec!["stack"], Some("0.0.0.0:4566"), "127.0.0.2"),
        (vec!["stack", "--bind", "[::1]:0"], None, "::1"),
    ] {
        let workspace = Workspace::new();
        let start = || {
            let mut command = Command::new(env!("CARGO_BIN_EXE_aws-mock"));
            command
                .args(&arguments)
                .arg("--data-dir")
                .arg(&workspace.0)
                .arg("--service")
                .arg(format!("s3={}", env!("CARGO_BIN_EXE_aws-mock")))
                .arg("--service")
                .arg(format!("sqs={sqs}"))
                .env_remove("AWS_MOCK_BIND")
                .env("AWS_MOCK_ENDPOINT", "https://s3.amazonaws.com")
                .stdout(Stdio::null());
            if let Some(bind) = environment {
                command.env("AWS_MOCK_BIND", bind);
            }
            Process {
                child: command.spawn().unwrap(),
            }
        };
        let mut stack = start();
        let first = announcement(&workspace.0.join("endpoints.json"), &mut stack);
        assert_ne!(first["services"]["s3"], first["services"]["sqs"]);
        for (service, endpoint) in first["services"].as_object().unwrap() {
            let mut address: std::net::SocketAddr = endpoint
                .as_str()
                .unwrap()
                .strip_prefix("http://")
                .unwrap()
                .parse()
                .unwrap();
            // Reach a different loopback address when the listener binds all IPv4
            // interfaces. A listener hardcoded to 127.0.0.1 cannot accept this.
            address.set_ip(probe_ip.parse().unwrap());
            assert_eq!(
                health(&format!("http://{address}"))["services"],
                json!({service: "running"})
            );
        }
        stack.stop();
        await_child_cleanup(&workspace);
        let mut restarted = start();
        let second = announcement(&workspace.0.join("endpoints.json"), &mut restarted);
        assert_eq!(second["services"], first["services"]);
        restarted.stop();
        await_child_cleanup(&workspace);
    }
}

#[test]
#[ignore = "Run with cli,s3 only and AWS_MOCK_SQS_BINARY pointing to a cli,sqs executable"]
fn stack_port_conflict_withdraws_discovery_and_recovers_without_readdressing() {
    let workspace = Workspace::new();
    let sqs_binary = std::env::var("AWS_MOCK_SQS_BINARY").unwrap();
    let services = [
        ("s3", env!("CARGO_BIN_EXE_aws-mock")),
        ("sqs", sqs_binary.as_str()),
    ];
    let mut stack = workspace.stack(&services);
    let original = announcement(&workspace.0.join("endpoints.json"), &mut stack);
    stack.stop();
    await_child_cleanup(&workspace);
    let occupied = std::net::TcpListener::bind(
        original["services"]["sqs"]
            .as_str()
            .unwrap()
            .strip_prefix("http://")
            .unwrap(),
    )
    .unwrap();
    let mut failed = workspace.stack(&services);
    assert!(!await_exit(&mut failed).success());
    assert!(!workspace.0.join("endpoints.json").exists());
    await_child_cleanup(&workspace);
    drop(occupied);
    // Expanding an existing loopback stack preserves its published URLs and ports.
    let mut restored = workspace.stack_at(&services, "0.0.0.0:0", false);
    let current = announcement(&workspace.0.join("endpoints.json"), &mut restored);
    assert_eq!(current["services"], original["services"]);
    for endpoint in current["services"].as_object().unwrap().values() {
        let mut address: std::net::SocketAddr = endpoint
            .as_str()
            .unwrap()
            .strip_prefix("http://")
            .unwrap()
            .parse()
            .unwrap();
        address.set_ip("127.0.0.2".parse().unwrap());
        assert_eq!(health(&format!("http://{address}"))["status"], "running");
    }
    restored.stop();
    await_child_cleanup(&workspace);
}

#[test]
#[cfg(not(any(feature = "lambda", feature = "ecs", feature = "eks")))]
fn in_memory_database_can_publish_an_automatic_listener() {
    let workspace = Workspace::new();
    let mut server = Process {
        child: Command::new(env!("CARGO_BIN_EXE_aws-mock"))
            .current_dir(&workspace.0)
            .args([
                "--bind",
                "127.0.0.1:0",
                "--data",
                ":memory:",
                "--endpoint-file",
                "endpoint.json",
            ])
            .env_remove("AWS_MOCK_ENDPOINT")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    };
    let document = announcement(&workspace.0.join("endpoint.json"), &mut server);
    let endpoint = document["services"]
        .as_object()
        .unwrap()
        .values()
        .next()
        .unwrap()
        .as_str()
        .unwrap();
    assert_eq!(health(endpoint)["status"], "running");
    assert!(!workspace.0.join(":memory:").exists());
    server.stop();
}

#[cfg(all(feature = "s3", feature = "apigateway"))]
#[tokio::test]
async fn gateway_management_and_s3_objects_share_overlapping_paths() {
    let workspace = Workspace::new();
    let mut server = workspace.server("routing.sqlite");
    let endpoints = announcement(&workspace.0.join("endpoint.json"), &mut server);
    let endpoint = endpoints["services"]["s3"].as_str().unwrap();
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let s3_auth = "AWS4-HMAC-SHA256 Credential=test/20261205/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=test";
    let gateway_auth = "AWS4-HMAC-SHA256 Credential=test/20261205/us-east-1/apigateway/aws4_request, SignedHeaders=host, Signature=test";
    let api: Value = client
        .post(format!("{endpoint}/restapis"))
        .header("authorization", gateway_auth)
        .json(&json!({"name":"routing", "tags":{"owner":"gateway"}}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let arn = format!(
        "arn:aws:apigateway:us-east-1::/restapis/{}",
        api["id"].as_str().unwrap()
    );
    for (bucket, key) in [
        ("tags", arn.as_str()),
        (
            "tags",
            "arn:aws:scheduler:us-east-1:000000000000:schedule-group/group",
        ),
        ("restapis", "object"),
        ("apikeys", "object"),
        ("usageplans", "object"),
    ] {
        client
            .put(format!("{endpoint}/{bucket}"))
            .header("authorization", s3_auth)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        let url = format!("{endpoint}/{bucket}/{key}");
        client
            .put(&url)
            .body("S3 object")
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        for request in [
            client.get(&url),
            client.get(&url).header("authorization", s3_auth),
            client
                .get(&url)
                .header("authorization", "AWS test:signature"),
            client.get(&url).query(&[
                (
                    "X-Amz-Credential",
                    "test/20261205/us-east-1/s3/aws4_request",
                ),
                ("X-Amz-Signature", "test"),
            ]),
            client.get(&url).query(&[
                ("AWSAccessKeyId", "test"),
                ("Signature", "test"),
                ("Expires", "4102444800"),
            ]),
        ] {
            assert_eq!(
                request
                    .send()
                    .await
                    .unwrap()
                    .error_for_status()
                    .unwrap()
                    .text()
                    .await
                    .unwrap(),
                "S3 object"
            );
        }
        client
            .delete(&url)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        assert_eq!(client.get(&url).send().await.unwrap().status(), 404);
    }
    // The same tag path still resolves to management for signed API Gateway calls.
    let url = format!("{endpoint}/tags/{arn}");
    for request in [
        client.get(&url).header("authorization", gateway_auth),
        client.get(&url).query(&[
            (
                "X-Amz-Credential",
                "test/20261205/us-east-1/apigateway/aws4_request",
            ),
            ("X-Amz-Signature", "test"),
        ]),
    ] {
        let tags: Value = request
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(tags["tags"], json!({"owner":"gateway"}));
    }
}

#[cfg(feature = "s3")]
#[tokio::test]
async fn s3_validates_bucket_names_for_reads_writes_and_internal_looking_paths() {
    let workspace = Workspace::new();
    let mut process = workspace.server("s3-names.sqlite");
    let publication = announcement(&workspace.0.join("endpoint.json"), &mut process);
    let endpoint = publication["services"]["s3"].as_str().unwrap();
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    for path in [
        "/_rg/groups",
        "/invalid_bucket/key",
        "/ab/key",
        "/127.0.0.1/key",
        "/bad..name/key",
    ] {
        for method in [
            reqwest::Method::GET,
            reqwest::Method::PUT,
            reqwest::Method::POST,
            reqwest::Method::DELETE,
        ] {
            let response = client
                .request(method.clone(), format!("{endpoint}{path}"))
                .body("{}")
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), 400, "{method} {path}");
            assert!(
                response
                    .text()
                    .await
                    .unwrap()
                    .contains("<Code>InvalidBucketName</Code>")
            );
        }
    }
    assert_eq!(
        client
            .get(format!("{endpoint}/valid-but-missing/key"))
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    assert_eq!(client.get(endpoint).send().await.unwrap().status(), 200);
}
