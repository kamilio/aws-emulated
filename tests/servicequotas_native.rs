#![cfg(all(feature = "servicequotas", feature = "discovery"))]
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
async fn start(root: &Path, service: &str, storage: &str) -> (Process, String) {
    let directory = root.join(storage);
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
            .env("AWS_MOCK_DOCKER", "/nonexistent/servicequotas-docker")
            .env("AWS_MOCK_STANDARD_ON_DEMAND_VCPUS", "7")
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
fn aws(endpoint: &str, operation: &str, input: Value) -> Value {
    let output = Command::new("aws")
        .args([
            "service-quotas",
            operation,
            "--cli-input-json",
            &input.to_string(),
            "--output",
            "json",
        ])
        .args(if operation.starts_with("list-") {
            vec!["--page-size", "1"]
        } else {
            vec![]
        })
        .env("AWS_ENDPOINT_URL_SERVICE_QUOTAS", endpoint)
        .env("AWS_ENDPOINT_URL", "http://127.0.0.1:1")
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
#[ignore = "Requires standalone Service Quotas/STS/S3 binaries, AWS CLI and Terraform; no Docker"]
async fn independent_quota_requests_and_terraform_preserve_pending_semantics() {
    for version in ["5.100.0", "6.74.0"] {
        eprintln!("Terraform AWS {version}: Service Quotas");
        let root = Directory(std::env::current_dir().unwrap().join(".work").join(format!(
            "sq-{}",
            &uuid::Uuid::new_v4().simple().to_string()[..10]
        )));
        std::fs::create_dir_all(root.0.join("s")).unwrap();
        let (mut quota_process, endpoint) = start(&root.0, "servicequotas", "servicequotas").await;
        let (sts_process, sts) = start(&root.0, "sts", "sts").await;
        std::fs::write(
            root.0.join("endpoints.json"),
            json!({"services":{"servicequotas":endpoint,"sts":sts}}).to_string(),
        )
        .unwrap();
        assert_eq!(
            aws(&endpoint, "list-services", json!({}))["Services"]
                .as_array()
                .unwrap()
                .len(),
            15
        );
        let quota = json!({"ServiceCode":"ec2","QuotaCode":"L-1216C47A"});
        assert_eq!(
            aws(&endpoint, "get-service-quota", quota.clone())["Quota"]["Value"],
            7.0
        );
        assert_eq!(
            aws(&endpoint, "get-aws-default-service-quota", quota.clone())["Quota"]["Value"],
            5.0
        );
        assert_eq!(
            aws(
                &endpoint,
                "list-service-quotas",
                json!({"ServiceCode":"vpc"})
            )["Quotas"]
                .as_array()
                .unwrap()
                .len(),
            5
        );
        assert!(
            aws(
                &endpoint,
                "list-requested-service-quota-change-history-by-quota",
                quota.clone()
            )["RequestedQuotas"]
                .as_array()
                .unwrap()
                .is_empty()
        );
        let db = rusqlite::Connection::open(root.0.join("servicequotas/state.sqlite")).unwrap();
        let other_tables: i64 = db
            .query_row(
                "SELECT count(*) FROM sqlite_master WHERE name LIKE 'sts_%' OR name LIKE 's3_%'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            other_tables, 0,
            "Standalone quotas must not create other service catalogs"
        );
        drop(db);
        let work = root.0.join("terraform");
        std::fs::create_dir_all(&work).unwrap();
        std::fs::write(
            work.join("main.tf"),
            std::fs::read_to_string("tests/terraform/servicequotas/main.tf")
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
            format!(
                "-var=discovery_file={}",
                root.0.join("endpoints.json").display()
            ),
            "-var=desired_value=7".into(),
        ];
        terraform(&work, &["init", "-lockfile=readonly"], &variables);
        terraform(&work, &["apply", "-auto-approve"], &variables);
        let resource = "aws_servicequotas_service_quota.standard";
        terraform(&work, &["state", "rm", resource], &variables);
        terraform(&work, &["import", resource, "ec2/L-1216C47A"], &variables);
        terraform(&work, &["plan", "-detailed-exitcode"], &variables);
        variables[1] = "-var=desired_value=20".into();
        terraform(&work, &["apply", "-auto-approve"], &variables);
        let state: Value =
            serde_json::from_str(&terraform(&work, &["show", "-json"], &variables)).unwrap();
        let saved = state["values"]["root_module"]["resources"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["address"] == resource)
            .unwrap();
        assert_eq!(saved["values"]["request_status"], "PENDING", "{saved}");
        assert!(
            saved["values"]["request_id"]
                .as_str()
                .is_some_and(|id| !id.is_empty())
        );
        // SDK computed request fields can leave root outputs stale until refreshed.
        terraform(
            &work,
            &["apply", "-refresh-only", "-auto-approve"],
            &variables,
        );
        let output: Value =
            serde_json::from_str(&terraform(&work, &["output", "-json", "quota"], &variables))
                .unwrap();
        assert_eq!(output["applied_value"], 7.0);
        assert_eq!(output["default_value"], 5.0);
        assert_eq!(output["managed_value"], 20.0);
        assert_eq!(output["status"], "PENDING", "output: {output}");
        let id = output["request_id"].as_str().unwrap();
        let request = aws(
            &endpoint,
            "get-requested-service-quota-change",
            json!({"RequestId":id}),
        );
        assert_eq!(request["RequestedQuota"]["Status"], "PENDING");
        terraform(&work, &["plan", "-detailed-exitcode"], &variables);
        drop(quota_process);
        drop(sts_process);
        (quota_process, _) = start(&root.0, "servicequotas", "servicequotas").await;
        let (_sts_process, restarted_sts) = start(&root.0, "sts", "sts").await;
        assert_eq!(restarted_sts, sts);
        // Reuse the original endpoint and provider discovery after both services restart.
        assert_eq!(
            aws(
                &endpoint,
                "get-requested-service-quota-change",
                json!({"RequestId":id})
            ),
            request
        );
        terraform(&work, &["plan", "-detailed-exitcode"], &variables);
        variables[1] = "-var=desired_value=25".into();
        let update = Command::new(std::env::current_dir().unwrap().join(".tools/terraform"))
            .current_dir(&work)
            .args(["apply", "-input=false", "-no-color", "-auto-approve"])
            .args(&variables)
            .env("TMPDIR", root.0.join("s"))
            .output()
            .unwrap();
        let updated = format!(
            "{}{}",
            String::from_utf8_lossy(&update.stdout),
            String::from_utf8_lossy(&update.stderr)
        );
        if version == "5.100.0" {
            assert!(!update.status.success(), "{updated}");
            assert!(
                updated.contains("ResourceAlreadyExistsException"),
                "{updated}"
            );
        } else {
            assert!(update.status.success(), "{updated}");
            assert!(updated.contains("already exists"), "{updated}");
        }
        assert_eq!(
            aws(
                &endpoint,
                "get-requested-service-quota-change",
                json!({"RequestId":id})
            ),
            request
        );
        terraform(&work, &["plan", "-out=duplicate.plan"], &variables);
        let plan: Value = serde_json::from_str(&terraform(
            &work,
            &["show", "-json", "duplicate.plan"],
            &variables,
        ))
        .unwrap();
        let change = plan["resource_changes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["address"] == resource)
            .unwrap();
        assert_eq!(change["change"]["actions"], json!(["update"]));
        assert_eq!(change["change"]["before"]["value"], 20.0);
        assert_eq!(change["change"]["after"]["value"], 25.0);
        variables[1] = "-var=desired_value=20".into();
        // The failed/warned update can save the proposed value in provider state.
        // Refresh must recover the original request and its unchanged desired value.
        terraform(
            &work,
            &["apply", "-refresh-only", "-auto-approve"],
            &variables,
        );
        terraform(&work, &["plan", "-detailed-exitcode"], &variables);
        // Import cannot reconstruct the pending request ID from the quota ID.
        terraform(&work, &["state", "rm", resource], &variables);
        terraform(&work, &["import", resource, "ec2/L-1216C47A"], &variables);
        terraform(&work, &["plan", "-out=import.plan"], &variables);
        let plan: Value = serde_json::from_str(&terraform(
            &work,
            &["show", "-json", "import.plan"],
            &variables,
        ))
        .unwrap();
        let change = plan["resource_changes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["address"] == resource)
            .unwrap();
        assert_eq!(change["change"]["actions"], json!(["update"]));
        assert_eq!(change["change"]["before"]["value"], 7.0);
        assert_eq!(change["change"]["after"]["value"], 20.0);
        terraform(&work, &["destroy", "-auto-approve"], &variables);
        assert_eq!(
            aws(
                &endpoint,
                "get-requested-service-quota-change",
                json!({"RequestId":id})
            ),
            request
        );
        drop(quota_process);
        let (s3_process, s3) = start(&root.0, "s3", "servicequotas").await;
        assert_eq!(s3, endpoint);
        drop(s3_process);
        let (_restored_process, restored) = start(&root.0, "servicequotas", "servicequotas").await;
        assert_eq!(restored, endpoint);
        assert_eq!(
            aws(
                &endpoint,
                "get-requested-service-quota-change",
                json!({"RequestId":id})
            ),
            request
        );
        let history = aws(
            &endpoint,
            "list-requested-service-quota-change-history-by-quota",
            quota,
        );
        assert_eq!(
            history["RequestedQuotas"],
            json!([request["RequestedQuota"]])
        );
    }
}
