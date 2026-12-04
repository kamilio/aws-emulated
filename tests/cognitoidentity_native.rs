#![cfg(all(feature = "cognitoidentity", feature = "discovery"))]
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
    let binary = std::env::var(format!(
        "AWS_MOCK_{}_BINARY",
        service.to_uppercase().replace('-', "_")
    ))
    .unwrap();
    let mut process = Process(
        Command::new(binary)
            .args(["--bind", "127.0.0.1:0", "--data"])
            .arg(directory.join("state.sqlite"))
            .arg("--endpoint-file")
            .arg(directory.join("endpoint.json"))
            .arg("--service-endpoints")
            .arg(root.join("endpoints.json"))
            .env("AWS_MOCK_DOCKER", "/nonexistent/cognitoidentity-docker")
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
            "cognito-identity",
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
        .env("AWS_ENDPOINT_URL_COGNITO_IDENTITY", endpoint)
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
#[ignore = "Requires standalone Cognito Identity/STS/S3 binaries, AWS CLI and Terraform; no Docker"]
async fn independent_identity_pools_terraform_import_update_detach_restart_and_destroy() {
    for version in ["5.100.0", "6.74.0"] {
        eprintln!("Terraform AWS {version}: Cognito Identity");
        let root = Directory(
            std::env::current_dir()
                .unwrap()
                .join(".work")
                .join(format!("identity-tf-{}", uuid::Uuid::new_v4())),
        );
        std::fs::create_dir_all(root.0.join("s")).unwrap();
        let (mut owner, endpoint) = start(&root.0, "cognito-identity", "identity").await;
        let (sts_owner, sts) = start(&root.0, "sts", "sts").await;
        std::fs::write(
            root.0.join("endpoints.json"),
            json!({"services":{"cognito-identity":endpoint,"sts":sts}}).to_string(),
        )
        .unwrap();
        let extra = aws(
            &endpoint,
            "create-identity-pool",
            json!({"IdentityPoolName":"CLI pagination","AllowUnauthenticatedIdentities":false}),
        );
        let work = root.0.join("terraform");
        std::fs::create_dir_all(&work).unwrap();
        std::fs::write(
            work.join("main.tf"),
            std::fs::read_to_string("tests/terraform/cognito-identity/main.tf")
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
            "-var=revision=one".into(),
            "-var=attachments=true".into(),
        ];
        terraform(&work, &["init", "-lockfile=readonly"], &vars);
        terraform(&work, &["apply", "-auto-approve"], &vars);
        terraform(&work, &["plan", "-detailed-exitcode"], &vars);
        let output: Value =
            serde_json::from_str(&terraform(&work, &["output", "-json", "pool"], &vars)).unwrap();
        let id = output["id"].as_str().unwrap();
        let provider = output["provider"].as_str().unwrap();
        assert_eq!(
            output["arn"],
            format!("arn:aws:cognito-identity:us-east-1:000000000000:identitypool/{id}")
        );
        assert_eq!(
            aws(&endpoint, "list-identity-pools", json!({}))["IdentityPools"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        aws(
            &endpoint,
            "delete-identity-pool",
            json!({"IdentityPoolId":extra["IdentityPoolId"]}),
        );
        for (address, import_id) in [
            ("aws_cognito_identity_pool.app", id.to_string()),
            (
                "aws_cognito_identity_pool_roles_attachment.app[0]",
                id.to_string(),
            ),
            (
                "aws_cognito_identity_pool_provider_principal_tag.app[0]",
                format!("{id}:{provider}"),
            ),
        ] {
            terraform(&work, &["state", "rm", address], &vars);
            terraform(&work, &["import", address, &import_id], &vars);
            terraform(&work, &["plan", "-detailed-exitcode"], &vars);
        }
        vars[1] = "-var=revision=two".into();
        terraform(&work, &["apply", "-auto-approve"], &vars);
        terraform(&work, &["plan", "-detailed-exitcode"], &vars);
        let pool = aws(
            &endpoint,
            "describe-identity-pool",
            json!({"IdentityPoolId":id}),
        );
        let roles = aws(
            &endpoint,
            "get-identity-pool-roles",
            json!({"IdentityPoolId":id}),
        );
        let principal = aws(
            &endpoint,
            "get-principal-tag-attribute-map",
            json!({"IdentityPoolId":id,"IdentityProviderName":provider}),
        );
        assert_eq!(pool["IdentityPoolName"], "local identity");
        assert_eq!(pool["AllowUnauthenticatedIdentities"], true);
        assert_eq!(
            pool["IdentityPoolTags"],
            json!({"Environment":"two","Project":"local-identity"})
        );
        assert_eq!(
            roles["Roles"]["authenticated"],
            "arn:aws:iam::000000000000:role/authenticated-two"
        );
        assert_eq!(roles["RoleMappings"].as_object().unwrap().len(), 1);
        assert_eq!(principal["PrincipalTags"]["team"], "custom:two");
        drop(owner);
        drop(sts_owner);
        let (restarted, restarted_endpoint) = start(&root.0, "cognito-identity", "identity").await;
        owner = restarted;
        let (_sts_owner, restarted_sts) = start(&root.0, "sts", "sts").await;
        assert_eq!(restarted_endpoint, endpoint);
        assert_eq!(restarted_sts, sts);
        assert_eq!(
            aws(
                &endpoint,
                "describe-identity-pool",
                json!({"IdentityPoolId":id})
            ),
            pool
        );
        assert_eq!(
            aws(
                &endpoint,
                "get-identity-pool-roles",
                json!({"IdentityPoolId":id})
            ),
            roles
        );
        assert_eq!(
            aws(
                &endpoint,
                "get-principal-tag-attribute-map",
                json!({"IdentityPoolId":id,"IdentityProviderName":provider})
            ),
            principal
        );
        terraform(&work, &["plan", "-detailed-exitcode"], &vars);
        let db = rusqlite::Connection::open(root.0.join("identity/state.sqlite")).unwrap();
        let unrelated:i64=db.query_row("SELECT count(*) FROM sqlite_master WHERE name LIKE 'cognito_pools' OR name LIKE 'iam_roles' OR name LIKE 'sts_%' OR name LIKE 's3_%'",[],|r|r.get(0)).unwrap();
        assert_eq!(unrelated, 0);
        drop(db);
        drop(owner);
        let (omitted, other_endpoint) = start(&root.0, "s3", "identity").await;
        assert_eq!(other_endpoint, endpoint);
        drop(omitted);
        let (_restored, restored) = start(&root.0, "cognito-identity", "identity").await;
        assert_eq!(restored, endpoint);
        assert_eq!(
            aws(
                &endpoint,
                "describe-identity-pool",
                json!({"IdentityPoolId":id})
            ),
            pool
        );
        terraform(&work, &["plan", "-detailed-exitcode"], &vars);
        vars[2] = "-var=attachments=false".into();
        terraform(&work, &["apply", "-auto-approve"], &vars);
        terraform(&work, &["plan", "-detailed-exitcode"], &vars);
        assert_eq!(
            aws(
                &endpoint,
                "get-identity-pool-roles",
                json!({"IdentityPoolId":id})
            ),
            json!({"IdentityPoolId":id,"Roles":{},"RoleMappings":{}})
        );
        assert_eq!(
            aws(
                &endpoint,
                "get-principal-tag-attribute-map",
                json!({"IdentityPoolId":id,"IdentityProviderName":provider})
            ),
            json!({"IdentityPoolId":id,"IdentityProviderName":provider,"UseDefaults":true,"PrincipalTags":{}})
        );
        vars[2] = "-var=attachments=true".into();
        terraform(&work, &["apply", "-auto-approve"], &vars);
        terraform(&work, &["plan", "-detailed-exitcode"], &vars);
        terraform(&work, &["destroy", "-auto-approve"], &vars);
        assert_eq!(
            aws(&endpoint, "list-identity-pools", json!({}))["IdentityPools"],
            json!([])
        );
        eprintln!("Terraform AWS {version}: lifecycle passed");
    }
}
