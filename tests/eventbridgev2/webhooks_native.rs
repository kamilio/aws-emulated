//! Actual separate processes, selected with AWS_MOCK_*_BINARY variables.
use super::*;
use std::process::{Child, Command, Stdio};
struct Process {
    child: Child,
    endpoint: String,
}
impl Process {
    fn stop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
impl Drop for Process {
    fn drop(&mut self) {
        self.stop();
    }
}
async fn launch(directory: &Path, binary: &str, discovery: &Path, service: &str) -> Process {
    std::fs::create_dir_all(directory).unwrap();
    let output = std::fs::File::create(directory.join("process.log")).unwrap();
    let mut child = Command::new(binary)
        .args(["--bind", "127.0.0.1:0", "--data"])
        .arg(directory.join("state.sqlite"))
        .arg("--endpoint-file")
        .arg(directory.join("endpoint.json"))
        .arg("--service-endpoints")
        .arg(discovery)
        .stdout(Stdio::from(output.try_clone().unwrap()))
        .stderr(Stdio::from(output))
        .spawn()
        .unwrap();
    for _ in 0..200 {
        assert!(
            child.try_wait().unwrap().is_none(),
            "{}",
            std::fs::read_to_string(directory.join("process.log")).unwrap()
        );
        if let Ok(bytes) = std::fs::read(directory.join("endpoint.json"))
            && let Ok(value) = serde_json::from_slice::<Value>(&bytes)
            && value["pid"] == child.id()
        {
            return Process {
                child,
                endpoint: value["services"][service].as_str().unwrap().to_owned(),
            };
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let _ = child.kill();
    let _ = child.wait();
    panic!("service did not start");
}
fn publish(path: &Path, services: &Value) {
    let staging = path.with_extension("new");
    std::fs::write(&staging, json!({"services":services}).to_string()).unwrap();
    std::fs::rename(staging, path).unwrap();
}
async fn secret(endpoint: &str, action: &str, input: Value) -> Value {
    let response=reqwest::Client::new().post(endpoint).header("x-amz-target",format!("secretsmanager.{action}"))
        .header("authorization","AWS4-HMAC-SHA256 Credential=111111111111/20261204/us-east-1/secretsmanager/aws4_request, SignedHeaders=host, Signature=local")
        .json(&input).send().await.unwrap();
    let status = response.status();
    let value: Value = response.json().await.unwrap();
    assert!(status.is_success(), "{value}");
    value
}
#[tokio::test]
async fn native_webhook_owners_recover_supplied_credentials_and_survive_module_addition() {
    let names = [
        "AWS_MOCK_EVENTSV2_BINARY",
        "AWS_MOCK_SECRETSMANAGER_BINARY",
        "AWS_MOCK_KMS_BINARY",
        "AWS_MOCK_WEBHOOK_COMBINED_BINARY",
    ];
    let binaries: Option<Vec<_>> = names
        .into_iter()
        .map(|name| std::env::var(name).ok())
        .collect();
    let Some(binaries) = binaries else {
        eprintln!("Set {names:?} to run independent webhook processes");
        return;
    };
    let dir = Directory::new();
    let discovery = dir.0.join("endpoints.json");
    publish(&discovery, &json!({}));
    let kms = launch(&dir.0.join("kms"), &binaries[2], &discovery, "kms").await;
    let mut secrets = launch(
        &dir.0.join("secrets"),
        &binaries[1],
        &discovery,
        "secretsmanager",
    )
    .await;
    let mut v2 = launch(&dir.0.join("events"), &binaries[0], &discovery, "eventsv2").await;
    let owners =
        json!({"kms":kms.endpoint,"secretsmanager":secrets.endpoint,"eventsv2":v2.endpoint});
    publish(&discovery, &owners);
    let bus =
        ok(&v2.endpoint, "CreateEventBus", json!({"Name":"native"})).await["EventBusArn"].clone();
    let source = create(&bus, "native");
    let created = ok(&v2.endpoint, "CreateEventSource", source.clone()).await;
    let arn = &created["EventSourceArn"];
    let secret_arn = &created["EventSourceDetails"]["WebhookDetails"]["SecretArn"];
    assert_eq!(
        secret(
            &secrets.endpoint,
            "GetSecretValue",
            json!({"SecretId":secret_arn})
        )
        .await["SecretString"],
        "supplied-credential"
    );
    let database = dir.0.join("events/state.sqlite");
    {
        let db = rusqlite::Connection::open(&database).unwrap();
        assert_eq!(db.query_row("SELECT count(*) FROM sqlite_master WHERE name IN ('secrets','secret_versions','kms_keys')",[],|r|r.get::<_,i64>(0)).unwrap(),0);
        assert_eq!(
            db.query_row("SELECT owner FROM eventbridgev2_sources", [], |r| r
                .get::<_, String>(0))
                .unwrap(),
            "remote"
        );
    }
    // Source failures cannot strand an already-created owner secret or store credentials.
    let db = rusqlite::Connection::open(&database).unwrap();
    db.execute_batch("CREATE TRIGGER reject_active BEFORE UPDATE ON eventbridgev2_sources WHEN json_extract(NEW.document,'$.State')='ACTIVE' BEGIN SELECT RAISE(ABORT,'lost source commit'); END").unwrap();
    let pending = create(&bus, "pending");
    assert_ne!(
        call(&v2.endpoint, "CreateEventSource", pending.clone())
            .await
            .0,
        200
    );
    let text: String = db
        .query_row(
            "SELECT document FROM eventbridgev2_source_changes",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(!text.contains("supplied-credential"));
    db.execute_batch("DROP TRIGGER reject_active").unwrap();
    let recovered = ok(&v2.endpoint, "CreateEventSource", pending).await;
    assert_eq!(recovered["State"], "ACTIVE");
    // Rotation recovery reads the owner receipt without persisting its supplied password.
    db.execute_batch("CREATE TRIGGER reject_rotation BEFORE UPDATE ON eventbridgev2_rotations BEGIN SELECT RAISE(ABORT,'lost rotation commit'); END").unwrap();
    let rotation = json!({"EventSourceArn":arn,"ClientToken":"rotation","Credential":{"StaticTokenSecretValue":"native-rotated-credential"}});
    assert_ne!(
        call(&v2.endpoint, "RotateWebhookCredentials", rotation.clone())
            .await
            .0,
        200
    );
    let committed = secret(
        &secrets.endpoint,
        "GetSecretValue",
        json!({"SecretId":secret_arn}),
    )
    .await;
    assert_eq!(committed["SecretString"], "native-rotated-credential");
    assert!(
        !db.query_row(
            "SELECT document FROM eventbridgev2_source_changes",
            [],
            |r| r.get::<_, String>(0)
        )
        .unwrap()
        .contains("native-rotated-credential")
    );
    db.execute_batch("DROP TRIGGER reject_rotation").unwrap();
    for _ in 0..100 {
        if db
            .query_row(
                "SELECT count(*) FROM eventbridgev2_source_changes",
                [],
                |r| r.get::<_, i64>(0),
            )
            .unwrap()
            == 0
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM eventbridgev2_source_changes",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        0
    );
    ok(&v2.endpoint, "RotateWebhookCredentials", rotation).await;
    assert_eq!(
        secret(
            &secrets.endpoint,
            "GetSecretValue",
            json!({"SecretId":secret_arn})
        )
        .await["VersionId"],
        committed["VersionId"]
    );
    // Deletion fences an acquisition that is still waiting on its remote owner.
    let entered = std::sync::Arc::new(tokio::sync::Notify::new());
    let release = std::sync::Arc::new(tokio::sync::Notify::new());
    let waiting = entered.clone();
    let proceed = release.clone();
    let upstream = secrets.endpoint.clone();
    let proxy = axum::Router::new().fallback(
        move |headers: axum::http::HeaderMap, body: axum::body::Bytes| {
            let waiting = waiting.clone();
            let proceed = proceed.clone();
            let upstream = upstream.clone();
            async move {
                if headers
                    .get("x-amz-target")
                    .is_some_and(|v| v == "AwsEmulatedSecretsManager.AcquireWebhookSecret")
                {
                    waiting.notify_one();
                    proceed.notified().await;
                }
                let mut headers = headers.clone();
                headers.remove("host");
                headers.remove("content-length");
                let response = reqwest::Client::new()
                    .post(upstream)
                    .headers(headers)
                    .body(body)
                    .send()
                    .await
                    .unwrap();
                let status = response.status();
                let body = response.bytes().await.unwrap();
                (
                    status,
                    [("content-type", "application/x-amz-json-1.1")],
                    body,
                )
            }
        },
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut delayed_owners = owners.clone();
    delayed_owners["secretsmanager"] = json!(format!("http://{}", listener.local_addr().unwrap()));
    let proxy = tokio::spawn(async move { axum::serve(listener, proxy).await.unwrap() });
    publish(&discovery, &delayed_owners);
    let endpoint = v2.endpoint.clone();
    let delayed = create(&bus, "delayed");
    let pending = tokio::spawn(async move { call(&endpoint, "CreateEventSource", delayed).await });
    tokio::time::timeout(std::time::Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    let delayed_arn = ok(
        &v2.endpoint,
        "ListEventSources",
        json!({"NamePrefix":"delayed"}),
    )
    .await["EventSources"][0]["EventSourceArn"]
        .clone();
    ok(
        &v2.endpoint,
        "DeleteEventSource",
        json!({"EventSourceArn":delayed_arn}),
    )
    .await;
    release.notify_one();
    assert_ne!(pending.await.unwrap().0, 200);
    assert_eq!(
        call(
            &v2.endpoint,
            "DescribeEventSource",
            json!({"EventSourceArn":delayed_arn})
        )
        .await
        .0,
        404
    );
    publish(&discovery, &owners);
    proxy.abort();
    let _ = proxy.await;
    // New supplied credentials remain retryable while the owner is unavailable.
    secrets.stop();
    let blocked_rotation = json!({"EventSourceArn":arn,"ClientToken":"blocked-rotation","Credential":{"StaticTokenSecretValue":"intended-new-password"}});
    assert_ne!(
        call(
            &v2.endpoint,
            "RotateWebhookCredentials",
            blocked_rotation.clone()
        )
        .await
        .0,
        200
    );
    let retry = create(&bus, "offline");
    assert_ne!(
        call(&v2.endpoint, "CreateEventSource", retry.clone())
            .await
            .0,
        200
    );
    secrets = launch(
        &dir.0.join("secrets"),
        &binaries[1],
        &discovery,
        "secretsmanager",
    )
    .await;
    assert_eq!(secrets.endpoint, owners["secretsmanager"]);
    // Replaying creation must not supply its old credential to the pending rotation.
    assert_eq!(
        ok(&v2.endpoint, "CreateEventSource", source.clone()).await,
        created
    );
    assert_eq!(
        secret(
            &secrets.endpoint,
            "GetSecretValue",
            json!({"SecretId":secret_arn})
        )
        .await["VersionId"],
        committed["VersionId"]
    );
    ok(&v2.endpoint, "RotateWebhookCredentials", blocked_rotation).await;
    assert_eq!(
        secret(
            &secrets.endpoint,
            "GetSecretValue",
            json!({"SecretId":secret_arn})
        )
        .await["SecretString"],
        "intended-new-password"
    );
    ok(&v2.endpoint, "CreateEventSource", retry).await;
    v2.stop();
    v2 = launch(&dir.0.join("events"), &binaries[3], &discovery, "eventsv2").await;
    assert_eq!(v2.endpoint, owners["eventsv2"]);
    assert_eq!(ok(&v2.endpoint, "CreateEventSource", source).await, created);
    ok(
        &v2.endpoint,
        "RotateWebhookCredentials",
        json!({"EventSourceArn":arn,"ClientToken":"after-upgrade"}),
    )
    .await;
    assert_ne!(
        secret(
            &secrets.endpoint,
            "GetSecretValue",
            json!({"SecretId":secret_arn})
        )
        .await["VersionId"],
        committed["VersionId"]
    );
    assert_eq!(
        db.query_row("SELECT count(*) FROM secrets", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
    // Deletion while the owner is offline retains cleanup; restarting both owners finishes it.
    secrets.stop();
    ok(
        &v2.endpoint,
        "DeleteEventSource",
        json!({"EventSourceArn":arn}),
    )
    .await;
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM eventbridgev2_source_changes",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        1
    );
    v2.stop();
    v2 = launch(&dir.0.join("events"), &binaries[0], &discovery, "eventsv2").await;
    secrets = launch(
        &dir.0.join("secrets"),
        &binaries[1],
        &discovery,
        "secretsmanager",
    )
    .await;
    for _ in 0..100 {
        if db
            .query_row(
                "SELECT count(*) FROM eventbridgev2_source_changes",
                [],
                |r| r.get::<_, i64>(0),
            )
            .unwrap()
            == 0
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM eventbridgev2_source_changes",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        0
    );
    assert!(
        secret(
            &secrets.endpoint,
            "DescribeSecret",
            json!({"SecretId":secret_arn})
        )
        .await["DeletedDate"]
            .as_f64()
            .is_some()
    );
    assert_eq!(
        call(
            &v2.endpoint,
            "DescribeEventSource",
            json!({"EventSourceArn":arn})
        )
        .await
        .0,
        404
    );
}

#[cfg(feature="sqs")]
#[tokio::test]
async fn native_webhook_ingestion_keeps_durable_delivery_and_original_owners() {
    use super::super::subscriber_tests::sqs;
    let names=["AWS_MOCK_EVENTSV2_BINARY","AWS_MOCK_SECRETSMANAGER_BINARY","AWS_MOCK_KMS_BINARY","AWS_MOCK_SQS_BINARY","AWS_MOCK_WEBHOOK_COMBINED_BINARY"];
    let binaries:Option<Vec<_>>=names.into_iter().map(|name|std::env::var(name).ok()).collect();let Some(binaries)=binaries else{eprintln!("Set {names:?} for native webhook ingestion");return;};
    let dir=Directory::new();let discovery=dir.0.join("endpoints.json");publish(&discovery,&json!({}));
    let mut kms=launch(&dir.0.join("kms"),&binaries[2],&discovery,"kms").await;
    let mut secrets=launch(&dir.0.join("secrets"),&binaries[1],&discovery,"secretsmanager").await;
    let mut queue=launch(&dir.0.join("sqs"),&binaries[3],&discovery,"sqs").await;
    let mut v2=launch(&dir.0.join("events"),&binaries[0],&discovery,"eventsv2").await;
    let owners=json!({"kms":kms.endpoint,"secretsmanager":secrets.endpoint,"sqs":queue.endpoint,"eventsv2":v2.endpoint});publish(&discovery,&owners);
    let bus=ok(&v2.endpoint,"CreateEventBus",json!({"Name":"native-http"})).await["EventBusArn"].clone();
    let queue_url=sqs(&queue.endpoint,"CreateQueue",json!({"QueueName":"webhooks"})).await["QueueUrl"].clone();
    let arn=sqs(&queue.endpoint,"GetQueueAttributes",json!({"QueueUrl":queue_url,"AttributeNames":["QueueArn"]})).await["Attributes"]["QueueArn"].clone();
    ok(&v2.endpoint,"CreateSubscriber",json!({"EventBusArn":bus,"Name":"raw","InvokeConfiguration":{"TargetArn":arn,"RoleArn":"arn:aws:iam::111111111111:role/events"}})).await;
    let created=ok(&v2.endpoint,"CreateEventSource",create(&bus,"native-http")).await;
    let url=reqwest::Url::parse(created["EventSourceDetails"]["WebhookDetails"]["WebhookUrl"].as_str().unwrap()).unwrap();
    let post=|endpoint:&str,body:&str|reqwest::Client::new().post(format!("{endpoint}{}",url.path())).header("host",url.host_str().unwrap()).header("X-Token","supplied-credential").body(body.to_owned());
    assert_eq!(post(&v2.endpoint,"\"first\"").send().await.unwrap().status(),200);
    let message=sqs(&queue.endpoint,"ReceiveMessage",json!({"QueueUrl":queue_url})).await;
    assert_eq!(message["Messages"][0]["Body"],"\"first\"");sqs(&queue.endpoint,"DeleteMessage",json!({"QueueUrl":queue_url,"ReceiptHandle":message["Messages"][0]["ReceiptHandle"]})).await;
    let database=rusqlite::Connection::open(dir.0.join("events/state.sqlite")).unwrap();
    queue.stop();let body=" {\"pending\":true} \n";assert_eq!(post(&v2.endpoint,body).send().await.unwrap().status(),200);
    assert_eq!(database.query_row("SELECT count(*) FROM eventbridgev2_deliveries",[],|r|r.get::<_,i64>(0)).unwrap(),1);
    assert!(!database.query_row("SELECT document FROM eventbridgev2_deliveries",[],|r|r.get::<_,String>(0)).unwrap().contains("supplied-credential"));
    v2.stop();v2=launch(&dir.0.join("events"),&binaries[0],&discovery,"eventsv2").await;assert_eq!(v2.endpoint,owners["eventsv2"]);
    assert_eq!(post(&v2.endpoint,body).send().await.unwrap().status(),200);
    assert_eq!(database.query_row("SELECT count(*) FROM eventbridgev2_deliveries",[],|r|r.get::<_,i64>(0)).unwrap(),1);
    secrets.stop();assert_eq!(post(&v2.endpoint,"{}").send().await.unwrap().status(),403);
    secrets=launch(&dir.0.join("secrets"),&binaries[1],&discovery,"secretsmanager").await;
    kms.stop();assert_eq!(post(&v2.endpoint,"{}").send().await.unwrap().status(),403);
    kms=launch(&dir.0.join("kms"),&binaries[2],&discovery,"kms").await;
    v2.stop();v2=launch(&dir.0.join("events"),&binaries[4],&discovery,"eventsv2").await;
    assert_eq!(post(&v2.endpoint,"{}").send().await.unwrap().status(),200);
    assert_eq!(database.query_row("SELECT count(*) FROM secrets",[],|r|r.get::<_,i64>(0)).unwrap(),0);
    assert_eq!(database.query_row("SELECT count(*) FROM eventbridgev2_deliveries",[],|r|r.get::<_,i64>(0)).unwrap(),2);
    queue=launch(&dir.0.join("sqs"),&binaries[3],&discovery,"sqs").await;
    for _ in 0..200 {
        if database.query_row("SELECT count(*) FROM eventbridgev2_deliveries",[],|r|r.get::<_,i64>(0)).unwrap()==0 {break;}
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert_eq!(database.query_row("SELECT count(*) FROM eventbridgev2_deliveries",[],|r|r.get::<_,i64>(0)).unwrap(),0);
    let messages=sqs(&queue.endpoint,"ReceiveMessage",json!({"QueueUrl":queue_url,"MaxNumberOfMessages":10})).await;
    assert_eq!(messages["Messages"].as_array().unwrap().iter().map(|v|v["Body"].as_str().unwrap()).collect::<Vec<_>>(),vec![body,"{}"]);
    ok(&v2.endpoint,"DeleteEventSource",json!({"EventSourceArn":created["EventSourceArn"]})).await;
    assert_eq!(post(&v2.endpoint,"{}").send().await.unwrap().status(),403);
    assert_eq!(database.query_row("SELECT count(*) FROM eventbridgev2_seen_webhooks",[],|r|r.get::<_,i64>(0)).unwrap(),0);
    assert!(secret(&secrets.endpoint,"DescribeSecret",json!({"SecretId":created["EventSourceDetails"]["WebhookDetails"]["SecretArn"]})).await["DeletedDate"].as_f64().is_some());
    assert!(kms.child.try_wait().unwrap().is_none());
}

#[path = "webhook_key_native.rs"]
mod keys;
