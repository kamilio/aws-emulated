#![cfg(all(
    feature = "cli",
    feature = "lambda",
    feature = "ecr",
    feature = "logs",
    target_os = "linux",
    target_arch = "x86_64"
))]
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
use tokio::process::{Child, Command};

struct Workspace(PathBuf);
impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
struct Server {
    child: Child,
    endpoint: String,
}
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
    }
}
impl Server {
    async fn start(path: &Path, service: Option<&str>, discovery: Option<&Path>) -> Self {
        let repo = Path::new(env!("CARGO_MANIFEST_DIR"));
        fs::create_dir_all(path).unwrap();
        let log = fs::File::create(path.join("server.log")).unwrap();
        let binary = service
            .map(|service| {
                std::env::var_os(format!("AWS_MOCK_{}_BINARY", service.to_uppercase()))
                    .expect("set independent service binary")
            })
            .unwrap_or_else(|| env!("CARGO_BIN_EXE_aws-mock").into());
        let mut command = Command::new(binary);
        command
            .args(["--bind", "127.0.0.1:0", "--data"])
            .arg(path.join("state.sqlite"))
            .arg("--endpoint-file")
            .arg(path.join("endpoint.json"))
            .env(
                "AWS_MOCK_QEMU",
                std::env::var_os("AWS_MOCK_QEMU")
                    .map(PathBuf::from)
                    .unwrap_or_else(|| repo.join(".tools/qemu/run")),
            )
            .env(
                "AWS_MOCK_LAMBDA_VM",
                std::env::var_os("AWS_MOCK_LAMBDA_VM")
                    .map(PathBuf::from)
                    .unwrap_or_else(|| repo.join(".tools/lambda-vm")),
            )
            .env("AWS_MOCK_DOCKER", path.join("docker-must-not-be-used"))
            .env_remove("AWS_MOCK_LAMBDA_DOCKER")
            .env_remove("AWS_MOCK_ENDPOINT")
            .env_remove("AWS_MOCK_SERVICE_ENDPOINTS")
            .env_remove("AWS_MOCK_LAMBDA_RUNTIME_HOST")
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .kill_on_drop(true);
        if let Some(path) = discovery {
            command.env("AWS_MOCK_SERVICE_ENDPOINTS", path);
        }
        let mut child = command.spawn().unwrap();
        let deadline = Instant::now() + Duration::from_secs(15);
        let endpoint = loop {
            assert!(
                child.try_wait().unwrap().is_none(),
                "{}",
                fs::read_to_string(path.join("server.log")).unwrap()
            );
            if let Ok(bytes) = fs::read(path.join("endpoint.json")) {
                if let Ok(value) = serde_json::from_slice::<Value>(&bytes) {
                    if value["pid"].as_u64() == child.id().map(u64::from) {
                        if service.is_some() {
                            assert_eq!(value["services"].as_object().unwrap().len(), 1);
                        }
                        break value["services"][service.unwrap_or("lambda")]
                            .as_str()
                            .unwrap()
                            .to_owned();
                    }
                }
            }
            assert!(Instant::now() < deadline, "server did not publish endpoint");
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        Self { child, endpoint }
    }
    async fn stop(&mut self) {
        self.child.kill().await.unwrap();
        self.child.wait().await.unwrap();
    }
}
fn digest(bytes: &[u8]) -> String {
    format!("sha256:{:x}", Sha256::digest(bytes))
}
async fn rpc(
    client: &reqwest::Client,
    endpoint: &str,
    service: &str,
    action: &str,
    input: Value,
) -> Value {
    let response = client
        .post(endpoint)
        .header("x-amz-target", format!("{service}.{action}"))
        .header("content-type", "application/x-amz-json-1.1")
        .body(input.to_string())
        .send()
        .await
        .unwrap();
    let status = response.status();
    let text = response.text().await.unwrap();
    assert!(status.is_success(), "{action}: {status} {text}");
    serde_json::from_str(&text).unwrap()
}
async fn ecr(client: &reqwest::Client, endpoint: &str, action: &str, input: Value) -> Value {
    rpc(
        client,
        endpoint,
        "AmazonEC2ContainerRegistry_V20150921",
        action,
        input,
    )
    .await
}
async fn blob(client: &reqwest::Client, endpoint: &str, bytes: &[u8]) -> String {
    let upload = ecr(
        client,
        endpoint,
        "InitiateLayerUpload",
        json!({"repositoryName":"native"}),
    )
    .await;
    let id = upload["uploadId"].as_str().unwrap();
    for (n, chunk) in bytes.chunks(1024 * 1024).enumerate() {
        ecr(client,endpoint,"UploadLayerPart",json!({"repositoryName":"native","uploadId":id,"partFirstByte":n*1024*1024,"partLastByte":n*1024*1024+chunk.len()-1,"layerPartBlob":STANDARD.encode(chunk)})).await;
    }
    let hash = digest(bytes);
    ecr(
        client,
        endpoint,
        "CompleteLayerUpload",
        json!({"repositoryName":"native","uploadId":id,"layerDigests":[hash]}),
    )
    .await;
    hash
}
async fn image(client: &reqwest::Client, endpoint: &str, path: &Path, version: &str) {
    let binary = path.join("runtime");
    if !binary.exists() {
        let output = Command::new("rustc")
            .args(["--edition=2024", "--target=x86_64-unknown-linux-musl", "-O"])
            .arg(
                Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("tests/fixtures/lambda-native-image/runtime.rs"),
            )
            .arg("-o")
            .arg(&binary)
            .output()
            .await
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    let mut layer = tar::Builder::new(Vec::new());
    for (name, bytes, mode) in [
        ("runtime", fs::read(binary).unwrap(), 0o755),
        ("app/fixture", b"image".to_vec(), 0o644),
        ("var/task/fixture", b"image".to_vec(), 0o644),
    ] {
        let mut header = tar::Header::new_gnu();
        header.set_mode(mode);
        header.set_uid(0);
        header.set_gid(0);
        header.set_mtime(0);
        header.set_size(bytes.len() as u64);
        header.set_cksum();
        layer.append_data(&mut header, name, &bytes[..]).unwrap();
    }
    let raw = layer.into_inner().unwrap();
    let diff = digest(&raw);
    let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gzip.write_all(&raw).unwrap();
    let bytes = gzip.finish().unwrap();
    let layer = blob(client, endpoint, &bytes).await;
    let config=serde_json::to_vec(&json!({"os":"linux","architecture":"amd64","rootfs":{"type":"layers","diff_ids":[diff]},"config":{"Entrypoint":["/runtime"],"Cmd":["default"],"WorkingDir":"/app","Env":[format!("IMAGE_VERSION={version}"),"GREETING=image-default"]}})).unwrap();
    let config_hash = blob(client, endpoint, &config).await;
    let manifest = json!({"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","config":{"mediaType":"application/vnd.oci.image.config.v1+json","size":config.len(),"digest":config_hash},"layers":[{"mediaType":"application/vnd.oci.image.layer.v1.tar+gzip","digest":layer,"size":bytes.len()}]});
    ecr(
        client,
        endpoint,
        "PutImage",
        json!({"repositoryName":"native","imageTag":"latest","imageManifest":manifest.to_string()}),
    )
    .await;
}
async fn api(
    client: &reqwest::Client,
    endpoint: &str,
    method: reqwest::Method,
    path: &str,
    input: Value,
) -> (reqwest::header::HeaderMap, Value) {
    let response = client
        .request(method, format!("{endpoint}{path}"))
        .header("content-type", "application/json")
        .header("x-amz-log-type", "Tail")
        .body(input.to_string())
        .send()
        .await
        .unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let body = response.text().await.unwrap();
    assert!(status.is_success(), "{path}: {status} {body}");
    (
        headers,
        if body.is_empty() {
            Value::Null
        } else {
            serde_json::from_str(&body).unwrap()
        },
    )
}
async fn invoke(
    client: &reqwest::Client,
    endpoint: &str,
    event: Value,
) -> (reqwest::header::HeaderMap, Value) {
    api(
        client,
        endpoint,
        reqwest::Method::POST,
        "/2015-03-31/functions/native/invocations",
        event,
    )
    .await
}

#[tokio::test]
#[ignore = "requires installed QEMU/native guest runtime, mke2fs and the musl Rust target"]
async fn image_invocation_warm_state_versions_logs_failures_and_restart_without_docker() {
    let workspace = Workspace(
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join(".work")
            .join(format!("lambda-native-image-{}", uuid::Uuid::new_v4())),
    );
    fs::create_dir_all(&workspace.0).unwrap();
    let mut server = Server::start(&workspace.0, None, None).await;
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(90))
        .build()
        .unwrap();
    let repo = ecr(
        &client,
        &server.endpoint,
        "CreateRepository",
        json!({"repositoryName":"native"}),
    )
    .await;
    let uri = format!(
        "{}:latest",
        repo["repository"]["repositoryUri"].as_str().unwrap()
    );
    image(&client, &server.endpoint, &workspace.0, "one").await;
    api(&client,&server.endpoint,reqwest::Method::POST,"/2015-03-31/functions",json!({"FunctionName":"native","PackageType":"Image","Code":{"ImageUri":uri},"Role":"arn:aws:iam::000000000000:role/test","MemorySize":128,"Timeout":2,"Publish":true,"Environment":{"Variables":{"GREETING":"function-override"}}})).await;
    for count in [1, 2] {
        let (headers, value) = invoke(&client, &server.endpoint, json!({"hello":"image"})).await;
        assert!(!headers.contains_key("x-amz-function-error"), "{value}");
        assert_eq!(
            value,
            json!({"count":count,"previous":count-1,"readonly":true,"cwd":"/app","imageVersion":"one","greeting":"function-override","argument":"default","credentials":true,"event":{"hello":"image"}})
        );
        let log = String::from_utf8(
            STANDARD
                .decode(headers["x-amz-log-result"].as_bytes())
                .unwrap(),
        )
        .unwrap();
        assert!(log.contains(&format!("native-image-log-{count}")), "{log}");
        let used: u64 = log
            .split("Max Memory Used: ")
            .nth(1)
            .expect(&log)
            .split_whitespace()
            .next()
            .unwrap()
            .parse()
            .unwrap();
        assert!(
            (1..64).contains(&used),
            "Report must measure the guest workload, not QEMU: {log}"
        );
    }
    let (headers, value) = invoke(&client, &server.endpoint, json!("peak")).await;
    assert!(!headers.contains_key("x-amz-function-error"), "{value}");
    let log = String::from_utf8(
        STANDARD
            .decode(headers["x-amz-log-result"].as_bytes())
            .unwrap(),
    )
    .unwrap();
    let used: u64 = log
        .split("Max Memory Used: ")
        .nth(1)
        .expect(&log)
        .split_whitespace()
        .next()
        .unwrap()
        .parse()
        .unwrap();
    assert!(
        (80..=128).contains(&used),
        "Short-lived allocations must be in the current report: {log}"
    );
    image(&client, &server.endpoint, &workspace.0, "two").await;
    assert_eq!(
        invoke(&client, &server.endpoint, json!(null)).await.1["imageVersion"],
        "one"
    );
    api(
        &client,
        &server.endpoint,
        reqwest::Method::PUT,
        "/2015-03-31/functions/native/code",
        json!({"ImageUri":uri,"Publish":true}),
    )
    .await;
    assert_eq!(
        invoke(&client, &server.endpoint, json!(null)).await.1["imageVersion"],
        "two"
    );
    let (_, old) = api(
        &client,
        &server.endpoint,
        reqwest::Method::POST,
        "/2015-03-31/functions/native/invocations?Qualifier=1",
        json!(null),
    )
    .await;
    assert_eq!(old["imageVersion"], "one");
    api(
        &client,
        &server.endpoint,
        reqwest::Method::PUT,
        "/2015-03-31/functions/native/configuration",
        json!({"ImageConfig":{"Command":["override"],"WorkingDirectory":"/tmp"}}),
    )
    .await;
    let value = invoke(&client, &server.endpoint, json!(null)).await.1;
    assert_eq!(value["argument"], "override");
    assert_eq!(value["cwd"], "/tmp");
    for (event, error) in [
        ("timeout", "Sandbox.Timedout"),
        ("exit", "Runtime.ExitError"),
        ("oom", "Runtime.OutOfMemory"),
    ] {
        let (headers, value) = invoke(&client, &server.endpoint, json!(event)).await;
        assert!(headers.contains_key("x-amz-function-error"), "{value}");
        assert_eq!(value["errorType"], error, "{value}");
        assert_eq!(
            invoke(&client, &server.endpoint, json!(null)).await.1["count"],
            1
        );
    }
    let previous = server.endpoint.clone();
    server.stop().await;
    server = Server::start(&workspace.0, None, None).await;
    assert_eq!(server.endpoint, previous);
    assert_eq!(
        invoke(&client, &server.endpoint, json!(null)).await.1["imageVersion"],
        "two"
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let logs = rpc(
            &client,
            &server.endpoint,
            "Logs_20140328",
            "FilterLogEvents",
            json!({"logGroupName":"/aws/lambda/native"}),
        )
        .await;
        if logs["events"].as_array().unwrap().iter().any(|v| {
            v["message"]
                .as_str()
                .unwrap_or("")
                .contains("native-image-log-2")
        }) {
            break;
        }
        assert!(Instant::now() < deadline, "{logs}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    api(
        &client,
        &server.endpoint,
        reqwest::Method::DELETE,
        "/2015-03-31/functions/native",
        json!({}),
    )
    .await;
    let deadline = Instant::now() + Duration::from_secs(10);
    while fs::read_dir(workspace.0.join("state.lambda"))
        .unwrap()
        .next()
        .is_some()
    {
        assert!(
            Instant::now() < deadline,
            "native runtime files were not cleaned"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    server.stop().await;
}

#[tokio::test]
#[ignore = "requires AWS_MOCK_LAMBDA_BASE_IMAGE containing the official Python 3.11 manifest.json and blobs/sha256 files"]
async fn official_python_image_runs_its_interpreter_and_shared_libraries() {
    let base = PathBuf::from(
        std::env::var_os("AWS_MOCK_LAMBDA_BASE_IMAGE").expect("set AWS_MOCK_LAMBDA_BASE_IMAGE"),
    );
    let workspace = Workspace(
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join(".work")
            .join(format!("lambda-native-python-{}", uuid::Uuid::new_v4())),
    );
    fs::create_dir_all(&workspace.0).unwrap();
    let mut server = Server::start(&workspace.0, None, None).await;
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(180))
        .build()
        .unwrap();
    let repo = ecr(
        &client,
        &server.endpoint,
        "CreateRepository",
        json!({"repositoryName":"native"}),
    )
    .await;
    let uri = format!(
        "{}:latest",
        repo["repository"]["repositoryUri"].as_str().unwrap()
    );
    let mut manifest: Value =
        serde_json::from_slice(&fs::read(base.join("manifest.json")).unwrap()).unwrap();
    for descriptor in manifest["layers"].as_array().unwrap() {
        let hash = descriptor["digest"].as_str().unwrap();
        let data = fs::read(base.join("blobs/sha256").join(&hash[7..])).unwrap();
        assert_eq!(digest(&data), hash);
        assert_eq!(data.len() as u64, descriptor["size"].as_u64().unwrap());
        assert_eq!(blob(&client, &server.endpoint, &data).await, hash);
    }
    let config_digest = manifest["config"]["digest"].as_str().unwrap();
    let config_data = fs::read(base.join("blobs/sha256").join(&config_digest[7..])).unwrap();
    assert_eq!(digest(&config_data), config_digest);
    let mut config: Value = serde_json::from_slice(&config_data).unwrap();
    assert_eq!(config["architecture"], "amd64");
    let mut layer = tar::Builder::new(Vec::new());
    let code = include_bytes!("fixtures/lambda-native-image/app.py");
    let mut header = tar::Header::new_gnu();
    header.set_mode(0o644);
    header.set_uid(0);
    header.set_gid(0);
    header.set_mtime(0);
    header.set_size(code.len() as u64);
    header.set_cksum();
    layer
        .append_data(&mut header, "var/task/app.py", &code[..])
        .unwrap();
    let layer = layer.into_inner().unwrap();
    let layer_hash = blob(&client, &server.endpoint, &layer).await;
    manifest["layers"].as_array_mut().unwrap().push(json!({"mediaType":"application/vnd.oci.image.layer.v1.tar","digest":layer_hash,"size":layer.len()}));
    config["rootfs"]["diff_ids"]
        .as_array_mut()
        .unwrap()
        .push(json!(layer_hash));
    config["config"]["Cmd"] = json!(["app.handler"]);
    let config = serde_json::to_vec(&config).unwrap();
    let hash = blob(&client, &server.endpoint, &config).await;
    manifest["config"]["digest"] = json!(hash);
    manifest["config"]["size"] = json!(config.len());
    ecr(
        &client,
        &server.endpoint,
        "PutImage",
        json!({"repositoryName":"native","imageTag":"latest","imageManifest":manifest.to_string()}),
    )
    .await;
    api(&client,&server.endpoint,reqwest::Method::POST,"/2015-03-31/functions",json!({"FunctionName":"native","PackageType":"Image","Code":{"ImageUri":uri},"Role":"arn:aws:iam::000000000000:role/test","MemorySize":256,"Timeout":10,"Environment":{"Variables":{"GREETING":"official"}}})).await;
    for count in [1, 2] {
        let (headers, value) = invoke(&client, &server.endpoint, json!({"hello":"python"})).await;
        assert!(!headers.contains_key("x-amz-function-error"), "{value}");
        assert_eq!(value["count"], count);
        assert_eq!(value["warm"], "x".repeat(count as usize));
        assert_eq!(value["sql"], 42);
        assert!(value["ssl"].as_str().unwrap().starts_with("OpenSSL"));
        assert!(
            value["python"]
                .as_str()
                .unwrap()
                .starts_with("/var/lang/bin/python")
        );
        assert_eq!(value["greeting"], "official");
        assert_eq!(value["event"], json!({"hello":"python"}));
        let log = String::from_utf8(
            STANDARD
                .decode(headers["x-amz-log-result"].as_bytes())
                .unwrap(),
        )
        .unwrap();
        assert!(
            log.contains(&format!("official-python-image-{count}")),
            "{log}"
        );
    }
    api(
        &client,
        &server.endpoint,
        reqwest::Method::DELETE,
        "/2015-03-31/functions/native",
        json!({}),
    )
    .await;
    server.stop().await;
}

#[tokio::test]
#[ignore = "requires standalone AWS_MOCK_LAMBDA_BINARY, AWS_MOCK_ECR_BINARY, AWS_MOCK_LOGS_BINARY and the native guest runtime"]
async fn independent_image_and_logs_owners_survive_outages_and_restarts() {
    let workspace = Workspace(
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join(".work")
            .join(format!(
                "lambda-native-independent-{}",
                uuid::Uuid::new_v4()
            )),
    );
    fs::create_dir_all(&workspace.0).unwrap();
    let discovery = workspace.0.join("endpoints.json");
    fs::write(&discovery, r#"{"services":{}}"#).unwrap();
    let mut registry = Server::start(&workspace.0.join("ecr"), Some("ecr"), Some(&discovery)).await;
    let mut logs = Server::start(&workspace.0.join("logs"), Some("logs"), Some(&discovery)).await;
    let mut functions = Server::start(
        &workspace.0.join("lambda"),
        Some("lambda"),
        Some(&discovery),
    )
    .await;
    let publication = json!({"services":{"lambda":functions.endpoint,"ecr":registry.endpoint,"logs":logs.endpoint}});
    fs::write(workspace.0.join("endpoints.new"), publication.to_string()).unwrap();
    fs::rename(workspace.0.join("endpoints.new"), &discovery).unwrap();
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(90))
        .build()
        .unwrap();
    let repo = ecr(
        &client,
        &registry.endpoint,
        "CreateRepository",
        json!({"repositoryName":"native"}),
    )
    .await;
    let uri = format!(
        "{}:latest",
        repo["repository"]["repositoryUri"].as_str().unwrap()
    );
    image(&client, &registry.endpoint, &workspace.0, "independent").await;
    api(&client,&functions.endpoint,reqwest::Method::POST,"/2015-03-31/functions",json!({"FunctionName":"native","PackageType":"Image","Code":{"ImageUri":uri},"Role":"arn:aws:iam::000000000000:role/test","MemorySize":128,"Timeout":5})).await;
    let (headers, value) = invoke(&client, &functions.endpoint, json!("discovery")).await;
    assert_eq!(value["count"], 1, "{value}");
    let tail = String::from_utf8(
        STANDARD
            .decode(headers["x-amz-log-result"].as_bytes())
            .unwrap(),
    )
    .unwrap();
    assert!(tail.contains("discovered-ecr-reachable"), "{tail}");
    registry.stop().await;
    assert_eq!(
        invoke(&client, &functions.endpoint, json!(null)).await.1["count"],
        2
    );
    logs.stop().await;
    assert_eq!(
        invoke(&client, &functions.endpoint, json!(null)).await.1["count"],
        3
    );
    functions.stop().await;
    functions = Server::start(
        &workspace.0.join("lambda"),
        Some("lambda"),
        Some(&discovery),
    )
    .await;
    assert_eq!(functions.endpoint, publication["services"]["lambda"]);
    let response = client
        .post(format!(
            "{}/2015-03-31/functions/native/invocations",
            functions.endpoint
        ))
        .body("null")
        .send()
        .await
        .unwrap();
    assert!(
        !response.status().is_success(),
        "cold starts must not bypass a missing ECR owner"
    );
    registry = Server::start(&workspace.0.join("ecr"), Some("ecr"), Some(&discovery)).await;
    assert_eq!(registry.endpoint, publication["services"]["ecr"]);
    assert_eq!(
        invoke(&client, &functions.endpoint, json!("discovery"))
            .await
            .1["count"],
        1
    );
    logs = Server::start(&workspace.0.join("logs"), Some("logs"), Some(&discovery)).await;
    assert_eq!(logs.endpoint, publication["services"]["logs"]);
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let response = client
            .post(&logs.endpoint)
            .header("x-amz-target", "Logs_20140328.FilterLogEvents")
            .body(json!({"logGroupName":"/aws/lambda/native"}).to_string())
            .send()
            .await
            .unwrap();
        let body = response.text().await.unwrap();
        if body.contains("native-image-log-3") {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "outage output was not delivered: {body}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let db = rusqlite::Connection::open(workspace.0.join("lambda/state.sqlite")).unwrap();
    let foreign: i64 = db
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE name IN ('ecr_repositories','logs_groups')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(foreign, 0, "Lambda must not duplicate destination catalogs");
    drop(db);
    api(
        &client,
        &functions.endpoint,
        reqwest::Method::DELETE,
        "/2015-03-31/functions/native",
        json!({}),
    )
    .await;
    let deadline = Instant::now() + Duration::from_secs(10);
    while fs::read_dir(workspace.0.join("lambda/state.lambda"))
        .unwrap()
        .next()
        .is_some()
    {
        assert!(
            Instant::now() < deadline,
            "native files were not cleaned after delivery"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    functions.stop().await;
    registry.stop().await;
    logs.stop().await;
}

async fn terraform(work: &Path, args: &[&str], variables: &[String]) -> String {
    let binary = Path::new(env!("CARGO_MANIFEST_DIR")).join(".tools/terraform");
    let mut command = Command::new(binary);
    command.arg(args[0]);
    if args[0] != "state" {
        command.args(["-input=false", "-no-color"]).args(variables);
    }
    command
        .args(&args[1..])
        .current_dir(work)
        .env("TMPDIR", work.join("t"))
        .kill_on_drop(true);
    let output = tokio::time::timeout(Duration::from_secs(180), command.output())
        .await
        .expect("Terraform timed out")
        .unwrap();
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.status.success(), "terraform {args:?}: {text}");
    text
}
async fn terraform_image_lifecycle(version: &str) {
    let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let workspace = Workspace(
        repo.join(".work")
            .join(format!("tf-{}", uuid::Uuid::new_v4())),
    );
    fs::create_dir_all(&workspace.0).unwrap();
    let discovery = workspace.0.join("endpoints.json");
    fs::write(&discovery, r#"{"services":{}}"#).unwrap();
    let mut registry = Server::start(&workspace.0.join("ecr"), Some("ecr"), Some(&discovery)).await;
    let mut logs = Server::start(&workspace.0.join("logs"), Some("logs"), Some(&discovery)).await;
    let mut functions = Server::start(
        &workspace.0.join("lambda"),
        Some("lambda"),
        Some(&discovery),
    )
    .await;
    let endpoints =
        json!({"lambda":functions.endpoint,"ecr":registry.endpoint,"logs":logs.endpoint});
    fs::write(&discovery, json!({"services":endpoints}).to_string()).unwrap();
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(90))
        .build()
        .unwrap();
    ecr(
        &client,
        &registry.endpoint,
        "CreateRepository",
        json!({"repositoryName":"native"}),
    )
    .await;
    image(&client, &registry.endpoint, &workspace.0, "one").await;
    let details = ecr(
        &client,
        &registry.endpoint,
        "DescribeImages",
        json!({"repositoryName":"native","imageIds":[{"imageTag":"latest"}]}),
    )
    .await;
    let first = details["imageDetails"][0]["imageDigest"].as_str().unwrap();
    let work = workspace.0.join("terraform");
    fs::create_dir_all(work.join("t")).unwrap();
    let main = fs::read_to_string(repo.join("tests/terraform/lambda-image/main.tf"))
        .unwrap()
        .replace("= 6.70.0", &format!("= {version}"));
    fs::write(work.join("main.tf"), main).unwrap();
    fs::copy(
        repo.join(format!(
            "tests/terraform/provider-compatibility/{version}.lock.hcl"
        )),
        work.join(".terraform.lock.hcl"),
    )
    .unwrap();
    let mut variables = vec![
        format!("-var=endpoint={}", functions.endpoint),
        format!("-var=service_endpoints={endpoints}"),
        "-var=repository=native".into(),
        format!("-var=digest={first}"),
    ];
    terraform(&work, &["init", "-lockfile=readonly"], &[]).await;
    terraform(&work, &["apply", "-auto-approve"], &variables).await;
    assert!(
        terraform(&work, &["plan", "-detailed-exitcode"], &variables)
            .await
            .contains("No changes")
    );
    let (_, alias) = api(
        &client,
        &functions.endpoint,
        reqwest::Method::GET,
        "/2015-03-31/functions/terraform-image/aliases/live",
        Value::Null,
    )
    .await;
    let old = alias["FunctionVersion"].as_str().unwrap();
    let path = "/2015-03-31/functions/terraform-image/invocations?Qualifier=live";
    let value = api(
        &client,
        &functions.endpoint,
        reqwest::Method::POST,
        path,
        json!(null),
    )
    .await
    .1;
    assert_eq!(value["imageVersion"], "one", "{value}");
    assert_eq!(value["argument"], "app.handler");
    assert_eq!(value["greeting"], "development");
    for (resource, id) in [
        ("aws_lambda_function.app", "terraform-image"),
        ("aws_lambda_alias.live", "terraform-image/live"),
    ] {
        terraform(&work, &["state", "rm", resource], &[]).await;
        terraform(&work, &["import", resource, id], &variables).await;
    }
    terraform(&work, &["apply", "-auto-approve"], &variables).await;
    assert!(
        terraform(&work, &["plan", "-detailed-exitcode"], &variables)
            .await
            .contains("No changes")
    );
    image(&client, &registry.endpoint, &workspace.0, "two").await;
    let details = ecr(
        &client,
        &registry.endpoint,
        "DescribeImages",
        json!({"repositoryName":"native","imageIds":[{"imageTag":"latest"}]}),
    )
    .await;
    variables[3] = format!(
        "-var=digest={}",
        details["imageDetails"][0]["imageDigest"].as_str().unwrap()
    );
    variables.extend([
        "-var=command=app.alternate".into(),
        "-var=environment=staging".into(),
    ]);
    terraform(&work, &["apply", "-auto-approve"], &variables).await;
    let value = api(
        &client,
        &functions.endpoint,
        reqwest::Method::POST,
        path,
        json!(null),
    )
    .await
    .1;
    assert_eq!(value["imageVersion"], "two");
    assert_eq!(value["argument"], "app.alternate");
    assert_eq!(value["greeting"], "staging");
    let old_path = format!("/2015-03-31/functions/terraform-image/invocations?Qualifier={old}");
    assert_eq!(
        api(
            &client,
            &functions.endpoint,
            reqwest::Method::POST,
            &old_path,
            json!(null)
        )
        .await
        .1["imageVersion"],
        "one"
    );
    functions.stop().await;
    registry.stop().await;
    logs.stop().await;
    registry = Server::start(&workspace.0.join("ecr"), Some("ecr"), Some(&discovery)).await;
    logs = Server::start(&workspace.0.join("logs"), Some("logs"), Some(&discovery)).await;
    functions = Server::start(
        &workspace.0.join("lambda"),
        Some("lambda"),
        Some(&discovery),
    )
    .await;
    assert_eq!(
        api(
            &client,
            &functions.endpoint,
            reqwest::Method::POST,
            path,
            json!(null)
        )
        .await
        .1["imageVersion"],
        "two"
    );
    assert_eq!(
        api(
            &client,
            &functions.endpoint,
            reqwest::Method::POST,
            &old_path,
            json!(null)
        )
        .await
        .1["imageVersion"],
        "one"
    );
    assert!(
        terraform(&work, &["plan", "-detailed-exitcode"], &variables)
            .await
            .contains("No changes")
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let logs = rpc(
            &client,
            &logs.endpoint,
            "Logs_20140328",
            "FilterLogEvents",
            json!({"logGroupName":"/aws/lambda/terraform-image"}),
        )
        .await;
        if logs["events"].as_array().unwrap().iter().any(|v| {
            v["message"]
                .as_str()
                .unwrap_or("")
                .contains("native-image-log-")
        }) {
            break;
        }
        assert!(Instant::now() < deadline, "{logs}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    terraform(&work, &["destroy", "-auto-approve"], &variables).await;
    let (_, remaining) = api(
        &client,
        &functions.endpoint,
        reqwest::Method::GET,
        "/2015-03-31/functions",
        Value::Null,
    )
    .await;
    assert_eq!(remaining["Functions"], json!([]));
    let deadline = Instant::now() + Duration::from_secs(10);
    while fs::read_dir(workspace.0.join("lambda/state.lambda"))
        .unwrap()
        .next()
        .is_some()
    {
        assert!(Instant::now() < deadline, "destroy left native image files");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    functions.stop().await;
    registry.stop().await;
    logs.stop().await;
}
#[tokio::test]
#[ignore = "requires independent Lambda/ECR/Logs binaries, native guest runtime and Terraform"]
async fn terraform_native_image_provider_5() {
    terraform_image_lifecycle("5.100.0").await;
}
#[tokio::test]
#[ignore = "requires independent Lambda/ECR/Logs binaries, native guest runtime and Terraform"]
async fn terraform_native_image_provider_6() {
    terraform_image_lifecycle("6.74.0").await;
}
