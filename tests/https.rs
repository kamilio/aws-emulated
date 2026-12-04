#![cfg(all(
    feature = "cli",
    feature = "eventbridgev2",
    feature = "secretsmanager",
    feature = "kms",
    feature = "sqs"
))]
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::Duration,
};
use tokio::io::AsyncWriteExt;
struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        let p = std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("https-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&p).unwrap();
        Self(p)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
struct Process {
    child: Child,
    endpoint: String,
}
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
async fn start(dir: &Path, tls: bool) -> Process {
    let output = std::fs::File::create(dir.join("process.log")).unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_aws-mock"));
    command
        .args(["--bind", "127.0.0.1:0", "--data"])
        .arg(dir.join("state.sqlite"))
        .arg("--endpoint-file")
        .arg(dir.join("endpoints.json"))
        .env_remove("AWS_MOCK_TLS")
        .stdout(Stdio::from(output.try_clone().unwrap()))
        .stderr(Stdio::from(output));
    if tls {
        command.arg("--tls");
    }
    let mut child = command.spawn().unwrap();
    for _ in 0..200 {
        assert!(
            child.try_wait().unwrap().is_none(),
            "{}",
            std::fs::read_to_string(dir.join("process.log")).unwrap()
        );
        if let Ok(bytes) = std::fs::read(dir.join("endpoints.json"))
            && let Ok(value) = serde_json::from_slice::<Value>(&bytes)
            && value["pid"] == child.id()
        {
            return Process {
                child,
                endpoint: value["services"]["eventsv2"].as_str().unwrap().to_owned(),
            };
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let _ = child.kill();
    let _ = child.wait();
    panic!("startup timed out");
}
async fn api(client: &reqwest::Client, endpoint: &str, action: &str, input: Value) -> Value {
    // These requests contain strings, maps and arrays only.
    let mut body = Vec::new();
    ciborium::ser::into_writer(&input, &mut body).unwrap();
    let response=client.post(format!("{endpoint}/service/AWSEventsV2/operation/{action}"))
        .header("content-type","application/cbor").header("smithy-protocol","rpc-v2-cbor")
        .header("authorization","AWS4-HMAC-SHA256 Credential=111111111111/20261204/us-east-1/events/aws4_request, SignedHeaders=host, Signature=local")
        .body(body).send().await.unwrap();
    let status = response.status();
    let bytes = response.bytes().await.unwrap();
    fn json_value(value: ciborium::Value) -> Value {
        use ciborium::Value as Cbor;
        match value {
            Cbor::Tag(1, value) => json_value(*value),
            Cbor::Text(value) => json!(value),
            Cbor::Bool(value) => json!(value),
            Cbor::Null => Value::Null,
            Cbor::Float(value) => json!(value),
            Cbor::Integer(value) => json!(i64::try_from(value).unwrap()),
            Cbor::Array(values) => Value::Array(values.into_iter().map(json_value).collect()),
            Cbor::Map(values) => Value::Object(
                values
                    .into_iter()
                    .map(|(key, value)| (key.into_text().unwrap(), json_value(value)))
                    .collect(),
            ),
            _ => panic!("Unexpected CBOR response"),
        }
    }
    let value = json_value(ciborium::de::from_reader(bytes.as_ref()).unwrap());
    assert_eq!(status, 200, "{value}");
    value
}
async fn source(client: &reqwest::Client, endpoint: &str, bus: &Value, name: &str) -> Value {
    api(client,endpoint,"CreateEventSource",json!({"Name":name,"ClientToken":name,"EventBusArn":bus,"Configuration":{"WebhookEventsConfiguration":{
        "RoleArn":"arn:aws:iam::111111111111:role/hooks","AuthConfiguration":{"StaticTokenAuthConfiguration":{"TokenHttpHeader":"X-Token","SecretValue":"test-secret"}}}}})).await
}
async fn ca(endpoint: &str) -> Vec<u8> {
    let response = reqwest::get(format!("{endpoint}/_aws/ca.pem"))
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(response.headers()["content-type"], "application/x-pem-file");
    let bytes = response.bytes().await.unwrap();
    assert!(!String::from_utf8_lossy(&bytes).contains("PRIVATE KEY"));
    bytes.to_vec()
}
fn client(ca: &[u8], host: Option<&str>, address: std::net::SocketAddr) -> reqwest::Client {
    let mut builder = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .tls_built_in_root_certs(false)
        .add_root_certificate(reqwest::Certificate::from_pem(ca).unwrap());
    if let Some(host) = host {
        builder = builder.resolve(host, address);
    }
    builder.build().unwrap()
}
#[tokio::test]
async fn trusted_webhooks_keep_urls_ca_and_http_delivery_across_restart_and_deletion() {
    let dir = Directory::new();
    // A pre-TLS source retains its identity when enabling TLS.
    let old = start(&dir.0, false).await;
    let plain = reqwest::Client::new();
    let bus = api(
        &plain,
        &old.endpoint,
        "CreateEventBus",
        json!({"Name":"https"}),
    )
    .await["EventBusArn"]
        .clone();
    let created = source(&plain, &old.endpoint, &bus, "old-http").await;
    let old_endpoint = old.endpoint.clone();
    drop(old);
    rusqlite::Connection::open(dir.0.join("state.sqlite"))
        .unwrap()
        .execute_batch("DROP TABLE eventbridgev2_webhook_domains")
        .unwrap();
    let mut process = start(&dir.0, true).await;
    assert_eq!(process.endpoint, old_endpoint);
    let certificate = ca(&process.endpoint).await;
    let address = process
        .endpoint
        .trim_start_matches("http://")
        .parse()
        .unwrap();
    let trusted = client(&certificate, None, address);
    let secure_endpoint = process.endpoint.replacen("http:", "https:", 1);
    assert_eq!(
        trusted
            .get(format!("{secure_endpoint}/health"))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    assert!(
        reqwest::Client::new()
            .get(format!("{secure_endpoint}/health"))
            .send()
            .await
            .is_err()
    );
    let tls12 = reqwest::Client::builder()
        .no_proxy()
        .http1_only()
        .tls_built_in_root_certs(false)
        .add_root_certificate(reqwest::Certificate::from_pem(&certificate).unwrap())
        .min_tls_version(reqwest::tls::Version::TLS_1_2)
        .max_tls_version(reqwest::tls::Version::TLS_1_2)
        .build()
        .unwrap();
    let response = tls12
        .get(format!("{secure_endpoint}/health"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(response.version(), reqwest::Version::HTTP_11);
    let secure_source = source(&trusted, &secure_endpoint, &bus, "new-https").await;
    let url = secure_source["EventSourceDetails"]["WebhookDetails"]["WebhookUrl"]
        .as_str()
        .unwrap();
    assert!(url.starts_with("https://"));
    // SQS delivery continues over the internal HTTP address, even for a TLS publisher.
    let queue_response=plain.post(&process.endpoint).header("x-amz-target","AmazonSQS.CreateQueue")
        .header("authorization","AWS4-HMAC-SHA256 Credential=111111111111/20261204/us-east-1/sqs/aws4_request, SignedHeaders=host, Signature=local")
        .json(&json!({"QueueName":"https-events"})).send().await.unwrap();
    assert_eq!(queue_response.status(), 200);
    let queue: Value = queue_response.json().await.unwrap();
    api(&trusted,&secure_endpoint,"CreateSubscriber",json!({"Name":"queue","EventBusArn":bus,"InvokeConfiguration":{
        "RoleArn":"arn:aws:iam::111111111111:role/hooks","TargetArn":"arn:aws:sqs:us-east-1:111111111111:https-events"},"Transformer":{"Type":"RAW"}})).await;
    for source in [&created, &secure_source] {
        let mut url = reqwest::Url::parse(
            source["EventSourceDetails"]["WebhookDetails"]["WebhookUrl"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        url.set_scheme("https").unwrap();
        let webhook = client(&certificate, url.host_str(), address);
        let response = webhook
            .post(url.clone())
            .header("X-Token", "test-secret")
            .body(" {\"n\":1} ")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        let head = webhook.head(url.clone()).send().await.unwrap();
        assert_eq!(head.status(), 400);
        assert_eq!(head.version(), reqwest::Version::HTTP_2);
        assert!(head.bytes().await.unwrap().is_empty());
        let first_endpoint = process.endpoint.clone();
        drop(process);
        process = start(&dir.0, true).await;
        assert_eq!(process.endpoint, first_endpoint);
        assert_eq!(ca(&process.endpoint).await, certificate);
        let response = webhook
            .post(url.clone())
            .header("X-Token", "test-secret")
            .body("true")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        api(
            &trusted,
            &secure_endpoint,
            "DeleteEventSource",
            json!({"EventSourceArn":source["EventSourceArn"]}),
        )
        .await;
        drop(process);
        process = start(&dir.0, true).await;
        let response = webhook
            .post(url)
            .header("X-Token", "test-secret")
            .body("{}")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 403, "deleted URL must retain valid TLS");
    }
    let received:Value=plain.post(&process.endpoint).header("x-amz-target","AmazonSQS.ReceiveMessage")
        .header("authorization","AWS4-HMAC-SHA256 Credential=111111111111/20261204/us-east-1/sqs/aws4_request, SignedHeaders=host, Signature=local")
        .json(&json!({"QueueUrl":queue["QueueUrl"],"MaxNumberOfMessages":10})).send().await.unwrap().json().await.unwrap();
    assert_eq!(received["Messages"].as_array().unwrap().len(), 4);
    assert_eq!(received["Messages"][0]["Body"], " {\"n\":1} ");
    let wrong = client(&certificate, Some("unrelated.localhost"), address);
    assert!(
        wrong
            .get(format!(
                "https://unrelated.localhost:{}/health",
                address.port()
            ))
            .send()
            .await
            .is_err()
    );
}
#[tokio::test]
async fn stalled_handshakes_do_not_block_http_and_shutdown_releases_them() {
    let dir = Directory::new();
    let mut process = start(&dir.0, true).await;
    let address = process.endpoint.trim_start_matches("http://");
    let mut sockets = Vec::new();
    for prefix in [
        vec![],
        vec![22],
        vec![22, 3, 3, 0, 100],
        vec![22, 3, 3, 0, 1, 0],
    ] {
        let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
        socket.write_all(&prefix).await.unwrap();
        sockets.push(socket);
    }
    let response = reqwest::Client::new()
        .get(format!("{}/health", process.endpoint))
        .timeout(Duration::from_secs(2))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    // SIGTERM exercises graceful shutdown while incomplete handshakes remain owned.
    unsafe {
        nix::libc::kill(process.child.id() as i32, nix::libc::SIGTERM);
    }
    for _ in 0..100 {
        if process.child.try_wait().unwrap().is_some() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("stalled TLS handshakes prevented graceful shutdown");
}

#[tokio::test]
async fn invalid_saved_ca_fails_startup_without_replacing_trust() {
    let dir = Directory::new();
    let process = start(&dir.0, true).await;
    let certificate = ca(&process.endpoint).await;
    drop(process);
    let db = rusqlite::Connection::open(dir.0.join("state.sqlite")).unwrap();
    let wrong_key = rcgen::KeyPair::generate().unwrap().serialize_pem();
    db.execute(
        "UPDATE endpoint_tls_authority SET material=json_set(material,'$.PrivateKey',?1)",
        [&wrong_key],
    )
    .unwrap();
    drop(db);
    let output = Command::new(env!("CARGO_BIN_EXE_aws-mock"))
        .args(["--tls", "--bind", "127.0.0.1:0", "--data"])
        .arg(dir.0.join("state.sqlite"))
        .arg("--endpoint-file")
        .arg(dir.0.join("endpoints.json"))
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(!dir.0.join("endpoints.json").exists());
    assert!(!String::from_utf8_lossy(&output.stderr).contains(&wrong_key));
    let db = rusqlite::Connection::open(dir.0.join("state.sqlite")).unwrap();
    let saved: String = db
        .query_row(
            "SELECT json_extract(material,'$.Certificate') FROM endpoint_tls_authority",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(saved.as_bytes(), certificate);
}

#[tokio::test]
#[ignore = "Requires four standalone AWS_MOCK_HTTPS_*_BINARY executables"]
async fn independent_stack_serves_tls_while_discovery_and_delivery_use_http() {
    let names = [
        ("eventsv2", "AWS_MOCK_HTTPS_EVENTSV2_BINARY"),
        ("secretsmanager", "AWS_MOCK_HTTPS_SECRETS_BINARY"),
        ("kms", "AWS_MOCK_HTTPS_KMS_BINARY"),
        ("sqs", "AWS_MOCK_HTTPS_SQS_BINARY"),
    ];
    let binaries: Vec<_> = names
        .iter()
        .map(|(service, var)| (*service, std::env::var(var).expect(var)))
        .collect();
    let dir = Directory::new();
    let output = std::fs::File::create(dir.0.join("stack.log")).unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_aws-mock"));
    command.args(["--tls", "stack", "--data-dir"]).arg(&dir.0);
    for (service, binary) in &binaries {
        command.arg("--service").arg(format!("{service}={binary}"));
    }
    let child = command
        .stdout(Stdio::from(output.try_clone().unwrap()))
        .stderr(Stdio::from(output))
        .spawn()
        .unwrap();
    let mut stack = Process {
        child,
        endpoint: String::new(),
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let endpoints = loop {
        assert!(
            tokio::time::Instant::now() < deadline,
            "TLS stack startup timed out"
        );
        assert!(
            stack.child.try_wait().unwrap().is_none(),
            "{}",
            std::fs::read_to_string(dir.0.join("stack.log")).unwrap()
        );
        if let Ok(bytes) = std::fs::read(dir.0.join("endpoints.json"))
            && let Ok(document) = serde_json::from_slice::<Value>(&bytes)
        {
            break document["services"].clone();
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let mut certificates = Vec::new();
    for (service, _) in &binaries {
        let endpoint = endpoints[*service].as_str().unwrap();
        assert!(endpoint.starts_with("http://"));
        let certificate = ca(endpoint).await;
        let trusted = client(
            &certificate,
            None,
            endpoint.trim_start_matches("http://").parse().unwrap(),
        );
        let health: Value = trusted
            .get(format!(
                "{}/health",
                endpoint.replacen("http:", "https:", 1)
            ))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(health["services"].as_object().unwrap().len(), 1);
        assert_eq!(health["services"][*service], "running");
        certificates.push(certificate);
    }
    assert!(certificates.windows(2).all(|pair| pair[0] != pair[1]));
    let endpoint = endpoints["eventsv2"].as_str().unwrap();
    let address = endpoint.trim_start_matches("http://").parse().unwrap();
    let trusted = client(&certificates[0], None, address);
    let endpoint = endpoint.replacen("http:", "https:", 1);
    let bus = api(
        &trusted,
        &endpoint,
        "CreateEventBus",
        json!({"Name":"stack"}),
    )
    .await["EventBusArn"]
        .clone();
    let created = source(&trusted, &endpoint, &bus, "stack").await;
    assert_eq!(created["State"], "ACTIVE");
    let queue_endpoint = endpoints["sqs"].as_str().unwrap();
    let sqs = client(
        &certificates[3],
        None,
        queue_endpoint
            .trim_start_matches("http://")
            .parse()
            .unwrap(),
    );
    let queue_endpoint = queue_endpoint.replacen("http:", "https:", 1);
    let sqs_call = |action: &str, input: Value| {
        sqs.post(&queue_endpoint).header("x-amz-target",format!("AmazonSQS.{action}"))
        .header("authorization","AWS4-HMAC-SHA256 Credential=111111111111/20261204/us-east-1/sqs/aws4_request, SignedHeaders=host, Signature=local").json(&input).send()
    };
    let queue: Value = sqs_call("CreateQueue", json!({"QueueName":"independent"}))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    api(&trusted,&endpoint,"CreateSubscriber",json!({"Name":"queue","EventBusArn":bus,"InvokeConfiguration":{
        "RoleArn":"arn:aws:iam::111111111111:role/hooks","TargetArn":"arn:aws:sqs:us-east-1:111111111111:independent"},"Transformer":{"Type":"RAW"}})).await;
    let url = reqwest::Url::parse(
        created["EventSourceDetails"]["WebhookDetails"]["WebhookUrl"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    let webhook = client(&certificates[0], url.host_str(), address);
    assert_eq!(
        webhook
            .post(url)
            .header("X-Token", "test-secret")
            .body("{\"from\":\"https\"}")
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    let received: Value = sqs_call("ReceiveMessage", json!({"QueueUrl":queue["QueueUrl"]}))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(received["Messages"][0]["Body"], "{\"from\":\"https\"}");
    unsafe {
        nix::libc::kill(stack.child.id() as i32, nix::libc::SIGTERM);
    }
    for _ in 0..200 {
        if stack.child.try_wait().unwrap().is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(stack.child.try_wait().unwrap().is_some());
    assert!(!dir.0.join("endpoints.json").exists());
    for (service, _) in binaries {
        assert!(!dir.0.join(service).join("endpoint.json").exists());
    }
}
