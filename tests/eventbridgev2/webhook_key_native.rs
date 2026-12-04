use super::*;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
async fn kms(endpoint: &str, action: &str, input: Value) -> Value {
    let response=reqwest::Client::new().post(endpoint).header("x-amz-target",format!("TrentService.{action}"))
        .header("authorization","AWS4-HMAC-SHA256 Credential=111111111111/20261204/us-east-1/kms/aws4_request, SignedHeaders=host, Signature=local")
        .json(&input).send().await.unwrap();
    let status = response.status();
    let value: Value = response.json().await.unwrap();
    assert!(status.is_success(), "{value}");
    value
}
#[tokio::test]
async fn independent_key_checks_retain_owners_and_recheck_state_after_network_waits() {
    let names = [
        "AWS_MOCK_EVENTSV2_BINARY",
        "AWS_MOCK_SECRETSMANAGER_BINARY",
        "AWS_MOCK_KMS_BINARY",
        "AWS_MOCK_WEBHOOK_COMBINED_BINARY",
    ];
    let Some(binaries) = names
        .iter()
        .map(|name| std::env::var(name).ok())
        .collect::<Option<Vec<_>>>()
    else {
        eprintln!("Set {names:?} for independent key checks");
        return;
    };
    let dir = Directory::new();
    let discovery = dir.0.join("endpoints.json");
    publish(&discovery, &json!({}));
    let mut key_owner = launch(&dir.0.join("kms"), &binaries[2], &discovery, "kms").await;
    let mut secret_owner = launch(
        &dir.0.join("secrets"),
        &binaries[1],
        &discovery,
        "secretsmanager",
    )
    .await;
    let mut events = launch(&dir.0.join("events"), &binaries[0], &discovery, "eventsv2").await;
    let mut owners = json!({"kms":key_owner.endpoint,"secretsmanager":secret_owner.endpoint,"eventsv2":events.endpoint});
    publish(&discovery, &owners);
    let key =
        kms(&key_owner.endpoint, "CreateKey", json!({})).await["KeyMetadata"]["KeyId"].clone();
    kms(
        &key_owner.endpoint,
        "CreateAlias",
        json!({"AliasName":"alias/lookup","TargetKeyId":key}),
    )
    .await;
    let bus = ok(
        &events.endpoint,
        "CreateEventBus",
        json!({"Name":"key-owner"}),
    )
    .await["EventBusArn"]
        .clone();
    let mut input = create(&bus, "native");
    input["Configuration"]["WebhookEventsConfiguration"]["KmsKeyIdentifier"] =
        json!("alias/lookup");
    let source = ok(&events.endpoint, "CreateEventSource", input.clone()).await;
    let arn = &source["EventSourceArn"];
    let before = secret(
        &secret_owner.endpoint,
        "GetSecretValue",
        json!({"SecretId":source["EventSourceDetails"]["WebhookDetails"]["SecretArn"]}),
    )
    .await;
    // Both layers must retain remote ownership after local modules are added.
    events.stop();
    secret_owner.stop();
    events = launch(&dir.0.join("events"), &binaries[3], &discovery, "eventsv2").await;
    secret_owner = launch(
        &dir.0.join("secrets"),
        &binaries[3],
        &discovery,
        "secretsmanager",
    )
    .await;
    owners["eventsv2"] = json!(events.endpoint);
    owners["secretsmanager"] = json!(secret_owner.endpoint);
    publish(&discovery, &owners);
    let shadow =
        kms(&secret_owner.endpoint, "CreateKey", json!({})).await["KeyMetadata"]["KeyId"].clone();
    kms(
        &secret_owner.endpoint,
        "CreateAlias",
        json!({"AliasName":"alias/lookup","TargetKeyId":shadow}),
    )
    .await;
    key_owner.stop();
    let (status, _) = call(&events.endpoint, "CreateEventSource", input.clone()).await;
    assert_ne!(status, 200);
    key_owner = launch(&dir.0.join("kms"), &binaries[2], &discovery, "kms").await;
    owners["kms"] = json!(key_owner.endpoint);
    publish(&discovery, &owners);
    assert_eq!(
        ok(&events.endpoint, "CreateEventSource", input.clone()).await,
        source
    );
    assert_eq!(
        secret(
            &secret_owner.endpoint,
            "GetSecretValue",
            json!({"SecretId":source["EventSourceDetails"]["WebhookDetails"]["SecretArn"]})
        )
        .await["VersionId"],
        before["VersionId"]
    );
    let events_db = rusqlite::Connection::open(dir.0.join("events/state.sqlite")).unwrap();
    assert_eq!(
        events_db
            .query_row("SELECT count(*) FROM secrets", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
    let secret_db = rusqlite::Connection::open(dir.0.join("secrets/state.sqlite")).unwrap();
    assert_eq!(
        secret_db
            .query_row("SELECT remote_kms FROM secret_webhook_owners", [], |r| r
                .get::<_, bool>(
                0
            ))
            .unwrap(),
        true
    );

    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let delay = Arc::new(AtomicBool::new(true));
    let waiting = entered.clone();
    let resume = release.clone();
    let gate = delay.clone();
    let upstream = secret_owner.endpoint.clone();
    let proxy = axum::Router::new().fallback(
        move |mut headers: axum::http::HeaderMap, body: axum::body::Bytes| {
            let waiting = waiting.clone();
            let resume = resume.clone();
            let gate = gate.clone();
            let upstream = upstream.clone();
            async move {
                let key_check = headers
                    .get("x-amz-target")
                    .is_some_and(|v| v == "AwsEmulatedSecretsManager.DescribeWebhookKey");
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
                if key_check && gate.swap(false, Ordering::SeqCst) {
                    waiting.notify_one();
                    resume.notified().await;
                }
                (
                    status,
                    [("content-type", "application/x-amz-json-1.1")],
                    body,
                )
            }
        },
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut delayed = owners.clone();
    delayed["secretsmanager"] = json!(format!("http://{}", listener.local_addr().unwrap()));
    let proxy = tokio::spawn(async move { axum::serve(listener, proxy).await.unwrap() });
    publish(&discovery, &delayed);
    let mut configuration = input["Configuration"].clone();
    configuration["WebhookEventsConfiguration"]["AuthConfiguration"]["StaticTokenAuthConfiguration"].as_object_mut().unwrap().remove("SecretValue");
    let request =
        json!({"EventSourceArn":arn,"Description":"stale update","Configuration":configuration});
    let endpoint = events.endpoint.clone();
    let pending = tokio::spawn(async move { call(&endpoint, "UpdateEventSource", request).await });
    tokio::time::timeout(std::time::Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    // This would time out if either database lock crossed the network call.
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        ok(
            &events.endpoint,
            "UpdateEventSource",
            json!({"EventSourceArn":arn,"Description":"concurrent update"}),
        ),
    )
    .await
    .unwrap();
    release.notify_one();
    let (status, error) = pending.await.unwrap();
    assert_eq!(status, 409, "{error}");
    assert_eq!(error["__type"], "ConcurrentModificationException");
    assert_eq!(
        ok(
            &events.endpoint,
            "DescribeEventSource",
            json!({"EventSourceArn":arn})
        )
        .await["Description"],
        "concurrent update"
    );
    assert_eq!(
        events_db
            .query_row(
                "SELECT count(*) FROM eventbridgev2_source_changes",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        0
    );

    // New sources use discovery when no local Secrets module is selected.
    events.stop();
    events = launch(&dir.0.join("events"), &binaries[0], &discovery, "eventsv2").await;
    owners["eventsv2"] = json!(events.endpoint);
    delayed["eventsv2"] = json!(events.endpoint);
    publish(&discovery, &delayed);

    // A key lookup does not reserve a source or prevent its bus from deletion.
    let other_bus = ok(
        &events.endpoint,
        "CreateEventBus",
        json!({"Name":"deleted-during-check"}),
    )
    .await["EventBusArn"]
        .clone();
    let mut request = create(&other_bus, "pending");
    request["Configuration"]["WebhookEventsConfiguration"]["KmsKeyIdentifier"] =
        json!("alias/lookup");
    delay.store(true, Ordering::SeqCst);
    let endpoint = events.endpoint.clone();
    let pending = tokio::spawn(async move { call(&endpoint, "CreateEventSource", request).await });
    tokio::time::timeout(std::time::Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    ok(
        &events.endpoint,
        "DeleteEventBus",
        json!({"EventBusArn":other_bus}),
    )
    .await;
    release.notify_one();
    let (status, error) = pending.await.unwrap();
    assert_eq!(status, 404, "{error}");
    assert_eq!(error["message"], "Resource does not exist");
    assert_eq!(
        events_db
            .query_row("SELECT count(*) FROM eventbridgev2_sources", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        1
    );
    assert_eq!(
        secret_db
            .query_row("SELECT count(*) FROM secrets", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        1
    );
    publish(&discovery, &owners);
    proxy.abort();
    let _ = proxy.await;
}
