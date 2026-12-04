#![cfg(all(feature = "elasticache", feature = "discovery"))]
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    process::{Child, Command},
    time::{Duration, Instant},
};
struct Process(Child);
impl Drop for Process {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = Command::new("kill")
                .args(["-TERM", &self.0.id().to_string()])
                .status();
            let deadline = Instant::now() + Duration::from_secs(10);
            while self.0.try_wait().ok().flatten().is_none() && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(20));
            }
            let _ = self.0.kill();
        }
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
            .env("AWS_MOCK_DOCKER", "/nonexistent/cache-serverless-docker")
            .env(
                "AWS_MOCK_REDIS_SERVER",
                std::env::current_dir()
                    .unwrap()
                    .join(".tools/redis/bin/redis-server"),
            )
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

fn redis(endpoint: &Value, ca: &Path, args: &[&str]) -> String {
    let output = Command::new(
        std::env::current_dir()
            .unwrap()
            .join(".tools/redis/bin/redis-cli"),
    )
    .args(["--tls", "--cacert"])
    .arg(ca)
    .arg("--raw")
    .args([
        "-h",
        endpoint["Address"].as_str().unwrap(),
        "-p",
        &endpoint["Port"].to_string(),
    ])
    .args(args)
    .output()
    .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout)
        .unwrap()
        .trim_end()
        .to_owned()
}
async fn ready(endpoint: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let doc = aws(
            endpoint,
            "elasticache",
            "describe-serverless-caches",
            json!({"ServerlessCacheName":"terraform-serverless"}),
        )["ServerlessCaches"][0]
            .clone();
        if doc["Status"] == "available" {
            return doc;
        }
        assert!(Instant::now() < deadline, "{doc}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}
#[tokio::test]
#[ignore = "Requires standalone ElastiCache/EC2/STS, native Redis, gocryptfs/FUSE, AWS CLI and Terraform; no Docker"]
async fn terraform_serverless_tls_traffic_import_updates_and_independent_restart() {
    for version in ["5.100.0", "6.74.0"] {
        eprintln!("Terraform AWS {version}: independent serverless Redis");
        let root = Directory(std::env::current_dir().unwrap().join(".work").join(format!(
            "cs-{}",
            &uuid::Uuid::new_v4().simple().to_string()[..10]
        )));
        std::fs::create_dir_all(root.0.join("s")).unwrap();
        let (mut cache_process, endpoint) = start(&root.0, "elasticache").await;
        let (mut ec2_process, ec2) = start(&root.0, "ec2").await;
        let (_sts_process, sts) = start(&root.0, "sts").await;
        std::fs::write(
            root.0.join("endpoints.json"),
            json!({"services":{"elasticache":endpoint,"ec2":ec2,"sts":sts}}).to_string(),
        )
        .unwrap();
        let work = root.0.join("terraform");
        std::fs::create_dir_all(&work).unwrap();
        std::fs::write(
            work.join("main.tf"),
            std::fs::read_to_string("tests/terraform/elasticache-serverless/main.tf")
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
                root.0.join("endpoints.json").display()
            ),
            "-var=updated=false".into(),
        ];
        terraform(&work, &["init", "-lockfile=readonly"], &vars);
        terraform(&work, &["apply", "-auto-approve"], &vars);
        terraform(&work, &["plan", "-detailed-exitcode"], &vars);
        let first = ready(&endpoint).await;
        let writer = &first["Endpoint"];
        let ca = root.0.join("elasticache/state.elasticache/tls/ca.crt");
        assert_eq!(
            redis(writer, &ca, &["SET", "durable", "terraform-serverless"]),
            "OK"
        );
        assert_eq!(
            redis(writer, &ca, &["GET", "durable"]),
            "terraform-serverless"
        );
        assert!(redis(writer, &ca, &["INFO", "memory"]).contains("maxmemory:1073741824"));
        let resource = "aws_elasticache_serverless_cache.cache";
        terraform(&work, &["state", "rm", resource], &vars);
        terraform(&work, &["import", resource, "terraform-serverless"], &vars);
        terraform(&work, &["plan", "-detailed-exitcode"], &vars);
        vars[1] = "-var=updated=true".into();
        terraform(&work, &["apply", "-auto-approve"], &vars);
        let updated = ready(&endpoint).await;
        assert_eq!(updated["Endpoint"], *writer);
        assert_eq!(updated["Description"], "Updated local cache");
        assert_eq!(
            redis(writer, &ca, &["GET", "durable"]),
            "terraform-serverless"
        );
        assert!(redis(writer, &ca, &["INFO", "memory"]).contains("maxmemory:2147483648"));
        let tags = aws(
            &endpoint,
            "elasticache",
            "list-tags-for-resource",
            json!({"ResourceName":first["ARN"]}),
        );
        assert!(
            tags["TagList"]
                .as_array()
                .unwrap()
                .contains(&json!({"Key":"Environment","Value":"updated"}))
        );
        cache_process.0.kill().unwrap();
        cache_process.0.wait().unwrap();
        drop(cache_process);
        ec2_process.0.kill().unwrap();
        ec2_process.0.wait().unwrap();
        drop(ec2_process);
        let restarted_cache;
        (cache_process, restarted_cache) = start(&root.0, "elasticache").await;
        assert_eq!(restarted_cache, endpoint);
        assert_eq!(ready(&endpoint).await["Endpoint"], *writer);
        assert_eq!(
            redis(writer, &ca, &["GET", "durable"]),
            "terraform-serverless"
        );
        let restarted_ec2;
        (ec2_process, restarted_ec2) = start(&root.0, "ec2").await;
        assert_eq!(restarted_ec2, ec2);
        terraform(&work, &["plan", "-detailed-exitcode"], &vars);
        terraform(&work, &["destroy", "-auto-approve"], &vars);
        assert!(
            aws(
                &endpoint,
                "elasticache",
                "describe-serverless-caches",
                json!({})
            )["ServerlessCaches"]
                .as_array()
                .unwrap()
                .is_empty()
        );
        let db = rusqlite::Connection::open(root.0.join("ec2/state.sqlite")).unwrap();
        let held: i64 = db
            .query_row(
                "SELECT count(*) FROM ec2_cache_networks WHERE released=0",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(held, 0);
        drop(db);
        drop(cache_process);
        drop(ec2_process);
    }
}
