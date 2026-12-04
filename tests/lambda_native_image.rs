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
    async fn start(path: &Path) -> Self {
        let repo = Path::new(env!("CARGO_MANIFEST_DIR"));
        let log = fs::File::create(path.join("server.log")).unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_aws-mock"))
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
            .kill_on_drop(true)
            .spawn()
            .unwrap();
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
                        break value["services"]["lambda"].as_str().unwrap().to_owned();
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
    let mut server = Server::start(&workspace.0).await;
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
    server = Server::start(&workspace.0).await;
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
    let mut server = Server::start(&workspace.0).await;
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
