#![cfg(feature = "appconfig")]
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
const VALIDATOR: &str = r#"exports.handler = async function(event) {
  const value = JSON.parse(Buffer.from(event.content, 'base64').toString('utf8'));
  if (!event.applicationId || !event.configurationProfileId || !event.configurationVersion || event.uri !== 'hosted') throw new Error('Invalid validation event');
  console.log('VALIDATING ' + event.configurationVersion + ' ' + JSON.stringify(value));
  if (value.slow) await new Promise(resolve => setTimeout(resolve, 16000));
  if (value.port === 666 || value.port < Number(process.env.MINIMUM_PORT)) throw new Error('Rejected port');
  return false;
};
"#;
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
async fn api(
    endpoint: &str,
    method: reqwest::Method,
    path: &str,
    body: Option<Value>,
) -> reqwest::Response {
    let mut request=reqwest::Client::new().request(method,format!("{endpoint}{path}")).header("authorization","AWS4-HMAC-SHA256 Credential=test/19700101/us-east-1/appconfig/aws4_request, SignedHeaders=host, Signature=local");
    if let Some(body) = body {
        request = request.json(&body);
    }
    request.send().await.unwrap()
}
async fn uploaded(endpoint: &str, ids: &Value, body: Value) -> String {
    let response = api(
        endpoint,
        reqwest::Method::POST,
        &format!(
            "/applications/{}/configurationprofiles/{}/hostedconfigurationversions",
            ids["application"].as_str().unwrap(),
            ids["profile"].as_str().unwrap()
        ),
        Some(body),
    )
    .await;
    assert_eq!(response.status(), 201);
    response.headers()["version-number"]
        .to_str()
        .unwrap()
        .to_owned()
}
async fn validate(endpoint: &str, ids: &Value, version: &str, deploy: bool) -> reqwest::Response {
    let app = ids["application"].as_str().unwrap();
    let profile = ids["profile"].as_str().unwrap();
    if deploy {
        api(endpoint,reqwest::Method::POST,&format!("/applications/{app}/environments/{}/deployments",ids["environment"].as_str().unwrap()),Some(json!({"ConfigurationProfileId":profile,"ConfigurationVersion":version,"DeploymentStrategyId":ids["strategy"]}))).await
    } else {
        api(endpoint,reqwest::Method::POST,&format!("/applications/{app}/configurationprofiles/{profile}/validators?configuration_version={version}"),None).await
    }
}
async fn content(endpoint: &str, ids: &Value) -> Value {
    let response = api(
        endpoint,
        reqwest::Method::GET,
        &format!(
            "/applications/{}/environments/{}/configurations/{}?client_id=native",
            ids["application"].as_str().unwrap(),
            ids["environment"].as_str().unwrap(),
            ids["profile"].as_str().unwrap()
        ),
        None,
    )
    .await;
    assert_eq!(response.status(), 200);
    response.json().await.unwrap()
}
async fn lifecycle(provider: &str) {
    let root = Directory(
        std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("av-{}", uuid::Uuid::new_v4())),
    );
    std::fs::create_dir_all(root.0.join("s")).unwrap();
    let (_sts, sts_endpoint) = start(&root.0, "sts").await;
    let (logs, logs_endpoint) = start(&root.0, "logs").await;
    let (lambda, lambda_endpoint) = start(&root.0, "lambda").await;
    let (appconfig, endpoint) = start(&root.0, "appconfig").await;
    std::fs::write(
        root.0.join("endpoints.json"),
        json!({"services":{"appconfig":endpoint,"lambda":lambda_endpoint,"logs":logs_endpoint}})
            .to_string(),
    )
    .unwrap();
    let work = root.0.join("terraform");
    std::fs::create_dir_all(&work).unwrap();
    let config = std::fs::read_to_string("tests/terraform/appconfig-validation/main.tf")
        .unwrap()
        .replace("6.74.0", provider);
    std::fs::write(work.join("main.tf"), config).unwrap();
    std::fs::write(work.join("app.js"), VALIDATOR).unwrap();
    assert!(
        Command::new("zip")
            .current_dir(&work)
            .args(["-q", "function.zip", "app.js"])
            .status()
            .unwrap()
            .success()
    );
    let mut variables = vec![
        format!("-var=endpoint={endpoint}"),
        format!("-var=sts_endpoint={sts_endpoint}"),
        format!("-var=lambda_endpoint={lambda_endpoint}"),
        format!("-var=logs_endpoint={logs_endpoint}"),
    ];
    terraform(&work, &["init"], &variables);
    terraform(&work, &["apply", "-auto-approve"], &variables);
    assert!(terraform(&work, &["plan", "-detailed-exitcode"], &variables).contains("No changes"));
    let ids = outputs(&work);
    assert_eq!(content(&endpoint, &ids).await, json!({"port":8080}));
    aws(
        &endpoint,
        "appconfig",
        "validate-configuration",
        json!({"ApplicationId":ids["application"],"ConfigurationProfileId":ids["profile"],"ConfigurationVersion":ids["version"].to_string()}),
    );
    for port in [666, 70000] {
        let version = uploaded(&endpoint, &ids, json!({"port":port})).await;
        for deploy in [false, true] {
            let response = validate(&endpoint, &ids, &version, deploy).await;
            assert_eq!(response.status(), 400, "{}", response.text().await.unwrap());
        }
        assert_eq!(content(&endpoint, &ids).await, json!({"port":8080}));
    }
    let slow = uploaded(&endpoint, &ids, json!({"port":8080,"slow":true})).await;
    let before = Instant::now();
    let response = validate(&endpoint, &ids, &slow, true).await;
    assert_eq!(response.status(), 400, "{}", response.text().await.unwrap());
    assert!(
        before.elapsed() >= Duration::from_secs(14) && before.elapsed() < Duration::from_secs(19)
    );
    assert_eq!(content(&endpoint, &ids).await, json!({"port":8080}));
    let args = json!({"ApplicationId":ids["application"],"ConfigurationProfileId":ids["profile"],"ConfigurationVersion":ids["version"].to_string()});
    drop(lambda);
    assert_eq!(
        validate(&endpoint, &ids, &ids["version"].to_string(), true)
            .await
            .status(),
        400
    );
    drop(appconfig);
    let (appconfig, restarted) = start(&root.0, "appconfig").await;
    assert_eq!(restarted, endpoint);
    assert_eq!(content(&endpoint, &ids).await, json!({"port":8080}));
    let (lambda, restarted) = start(&root.0, "lambda").await;
    assert_eq!(restarted, lambda_endpoint);
    aws(
        &endpoint,
        "appconfig",
        "validate-configuration",
        args.clone(),
    );
    // Adding a Lambda module cannot steal an existing independent validator binding.
    drop(appconfig);
    let (appconfig, restarted) =
        start_with(&root.0, "appconfig", "AWS_MOCK_APPCONFIG_FULL_BINARY").await;
    assert_eq!(restarted, endpoint);
    aws(
        &endpoint,
        "appconfig",
        "validate-configuration",
        args.clone(),
    );
    drop(appconfig);
    let (appconfig, restarted) = start(&root.0, "appconfig").await;
    assert_eq!(restarted, endpoint);
    let imports = [
        (
            "aws_appconfig_configuration_profile.settings",
            format!(
                "{}:{}",
                ids["profile"].as_str().unwrap(),
                ids["application"].as_str().unwrap()
            ),
        ),
        (
            "aws_appconfig_deployment.settings",
            format!(
                "{}/{}/{}",
                ids["application"].as_str().unwrap(),
                ids["environment"].as_str().unwrap(),
                ids["deployment"]
            ),
        ),
    ];
    for (resource, id) in imports {
        terraform(&work, &["state", "rm", resource], &[]);
        terraform(&work, &["import", resource, &id], &variables);
    }
    assert!(terraform(&work, &["plan", "-detailed-exitcode"], &variables).contains("No changes"));
    variables.extend([
        "-var=port=8181".into(),
        "-var=minimum_port=100".into(),
        "-var=revision=two".into(),
    ]);
    terraform(&work, &["apply", "-auto-approve"], &variables);
    let updated = outputs(&work);
    assert_eq!(content(&endpoint, &updated).await, json!({"port":8181}));
    let rejected = uploaded(&endpoint, &updated, json!({"port":10})).await;
    assert_eq!(
        validate(&endpoint, &updated, &rejected, false)
            .await
            .status(),
        400
    );
    aws(
        &endpoint,
        "appconfig",
        "update-configuration-profile",
        json!({"ApplicationId":ids["application"],"ConfigurationProfileId":ids["profile"],"Description":"drift"}),
    );
    terraform(&work, &["apply", "-auto-approve"], &variables);
    let until = Instant::now() + Duration::from_secs(20);
    loop {
        let events = aws(
            &logs_endpoint,
            "logs",
            "filter-log-events",
            json!({"logGroupName":"/aws/lambda/appconfig-validator"}),
        );
        if events["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["message"].as_str().unwrap().contains("VALIDATING"))
        {
            break;
        }
        assert!(Instant::now() < until, "Validator output was not captured");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    drop(logs);
    let (_logs, restarted) = start(&root.0, "logs").await;
    assert_eq!(restarted, logs_endpoint);
    assert!(terraform(&work, &["plan", "-detailed-exitcode"], &variables).contains("No changes"));
    terraform(&work, &["destroy", "-auto-approve"], &variables);
    assert_eq!(
        aws(&endpoint, "appconfig", "list-applications", json!({}))["Items"],
        json!([])
    );
    drop(appconfig);
    drop(lambda);
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Requires standalone AppConfig/Lambda/Logs, combined AppConfig/Lambda, Terraform, AWS CLI, Node and zip"]
async fn terraform_appconfig_validation_v5() {
    lifecycle("5.100.0").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Requires standalone AppConfig/Lambda/Logs, combined AppConfig/Lambda, Terraform, AWS CLI, Node and zip"]
async fn terraform_appconfig_validation_v6() {
    lifecycle("6.74.0").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Requires combined AppConfig/Lambda, standalone AppConfig/Lambda/Logs, AWS CLI, Node and zip"]
async fn local_native_validator_survives_module_removal_and_legacy_ownership_upgrade() {
    use base64::Engine;
    let root = Directory(
        std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("av-local-{}", uuid::Uuid::new_v4())),
    );
    std::fs::create_dir_all(&root.0).unwrap();
    let (_logs, logs_endpoint) = start(&root.0, "logs").await;
    let (_remote, remote_endpoint) = start(&root.0, "lambda").await;
    let (appconfig, endpoint) =
        start_with(&root.0, "appconfig", "AWS_MOCK_APPCONFIG_FULL_BINARY").await;
    std::fs::write(
        root.0.join("endpoints.json"),
        json!({"services":{"lambda":remote_endpoint,"logs":logs_endpoint,"appconfig":endpoint}})
            .to_string(),
    )
    .unwrap();
    std::fs::write(root.0.join("app.js"), VALIDATOR).unwrap();
    assert!(
        Command::new("zip")
            .current_dir(&root.0)
            .args(["-q", "code.zip", "app.js"])
            .status()
            .unwrap()
            .success()
    );
    let code = base64::engine::general_purpose::STANDARD
        .encode(std::fs::read(root.0.join("code.zip")).unwrap());
    // Both catalogs have an executable with the same ARN; binding must select the saved owner.
    for target in [&endpoint, &remote_endpoint] {
        aws(
            target,
            "lambda",
            "create-function",
            json!({"FunctionName":"validator","Runtime":"nodejs22.x","Handler":"app.handler","Role":"arn:aws:iam::000000000000:role/validator","Code":{"ZipFile":code},"Publish":true,"Timeout":20,"Environment":{"Variables":{"MINIMUM_PORT":"1"}}}),
        );
        aws(
            target,
            "lambda",
            "create-alias",
            json!({"FunctionName":"validator","Name":"live","FunctionVersion":"1"}),
        );
    }
    let app = aws(
        &endpoint,
        "appconfig",
        "create-application",
        json!({"Name":"app"}),
    )["Id"]
        .clone();
    let env = aws(
        &endpoint,
        "appconfig",
        "create-environment",
        json!({"ApplicationId":app,"Name":"env"}),
    )["Id"]
        .clone();
    let profile=aws(&endpoint,"appconfig","create-configuration-profile",json!({"ApplicationId":app,"Name":"settings","LocationUri":"hosted","Validators":[{"Type":"LAMBDA","Content":"arn:aws:lambda:us-east-1:000000000000:function:validator:live"}]}))["Id"].clone();
    let strategy=aws(&endpoint,"appconfig","create-deployment-strategy",json!({"Name":"instant","DeploymentDurationInMinutes":0,"FinalBakeTimeInMinutes":0,"GrowthFactor":100,"ReplicateTo":"NONE"}))["Id"].clone();
    let ids = json!({"application":app,"environment":env,"profile":profile,"strategy":strategy});
    let version = uploaded(&endpoint, &ids, json!({"port":8080})).await;
    assert_eq!(
        validate(&endpoint, &ids, &version, true).await.status(),
        201
    );
    let rejected = uploaded(&endpoint, &ids, json!({"port":666})).await;
    assert_eq!(
        validate(&endpoint, &ids, &rejected, true).await.status(),
        400
    );
    assert_eq!(content(&endpoint, &ids).await, json!({"port":8080}));
    drop(appconfig);
    // Simulate a database from before validator ownership was persisted.
    {
        let db = rusqlite::Connection::open(root.0.join("appconfig/state.sqlite")).unwrap();
        db.execute_batch("DROP TABLE appconfig_validator_owners")
            .unwrap();
    }
    let (appconfig, restarted) = start(&root.0, "appconfig").await;
    assert_eq!(restarted, endpoint);
    let response = validate(&endpoint, &ids, &version, true).await;
    let status = response.status();
    let error: Value = response.json().await.unwrap();
    assert_eq!(status, 400);
    assert_eq!(error["__type"], "ServiceDisabled");
    assert_eq!(content(&endpoint, &ids).await, json!({"port":8080}));
    drop(appconfig);
    let (_appconfig, restarted) =
        start_with(&root.0, "appconfig", "AWS_MOCK_APPCONFIG_FULL_BINARY").await;
    assert_eq!(restarted, endpoint);
    assert_eq!(
        validate(&endpoint, &ids, &version, false).await.status(),
        204
    );
    assert_eq!(
        validate(&endpoint, &ids, &rejected, false).await.status(),
        400
    );
    // Local validation obeys the same deadline and does not replace the active version.
    let slow = uploaded(&endpoint, &ids, json!({"port":8080,"slow":true})).await;
    let before = Instant::now();
    let response = validate(&endpoint, &ids, &slow, true).await;
    assert_eq!(response.status(), 400);
    assert!(
        before.elapsed() >= Duration::from_secs(14) && before.elapsed() < Duration::from_secs(19)
    );
    assert_eq!(content(&endpoint, &ids).await, json!({"port":8080}));
    assert_eq!(
        validate(&endpoint, &ids, &version, false).await.status(),
        204
    );
    for target in [&endpoint, &remote_endpoint] {
        aws(
            target,
            "lambda",
            "delete-function",
            json!({"FunctionName":"validator"}),
        );
    }
    aws(
        &endpoint,
        "appconfig",
        "delete-application",
        json!({"ApplicationId":app}),
    );
}
