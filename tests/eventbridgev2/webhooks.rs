use super::*;
fn configuration() -> Value {
    json!({"WebhookEventsConfiguration":{"RoleArn":"arn:aws:iam::111111111111:role/webhook","AuthConfiguration":{"StaticTokenAuthConfiguration":{"TokenHttpHeader":"X-Token","SecretValue":"supplied-credential"}},"MetadataHttpHeaders":["X-Request"],"DeduplicationConfiguration":{"DeduplicationType":"CONTENT_BASED"}}})
}
fn create(bus: &Value, name: &str) -> Value {
    json!({"Name":name,"ClientToken":format!("token-{name}"),"EventBusArn":bus,"Configuration":configuration(),"Tags":{"team":"local"}})
}
#[cfg(all(feature = "secretsmanager", feature = "kms"))]
async fn shared(database: &Path, services: Option<Discovery>) -> (String, JoinHandle<()>, std::sync::Arc<aws_mock::Store>) {
    let store = std::sync::Arc::new(aws_mock::Store::open(database).unwrap());
    let target = store.clone();
    let api_services = services.clone();
    let router = axum::Router::new().fallback(
        move |method: axum::http::Method,
              uri: axum::http::Uri,
              headers: axum::http::HeaderMap,
              body: axum::body::Bytes| {
            let target = target.clone();
            let services = api_services.clone();
            async move {
                aws_mock::eventbridgev2::wire::http(
                    &target, "", services.as_ref(), &method, &uri, &headers, &body,
                )
                .await
            }
        },
    );
    let router=router.layer(axum::middleware::from_fn_with_state((store.clone(),services), |axum::extract::State((store,services)):axum::extract::State<(std::sync::Arc<aws_mock::Store>,Option<Discovery>)>,request:axum::extract::Request,next:axum::middleware::Next| async move {
        if aws_mock::eventbridgev2::webhook_host_id(request.uri(),request.headers()).is_some() {aws_mock::eventbridgev2::webhook_http(&store,"",services.as_ref(),request).await} else {next.run(request).await}
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    (
        endpoint,
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() }),
        store,
    )
}
#[tokio::test]
async fn webhook_validation_rejects_credentials_headers_and_auth_changes_before_provisioning() {
    let dir = Directory::new();
    let db = dir.0.join("state.sqlite");
    let (endpoint, server) = start(&db, None).await;
    let bus = ok(&endpoint, "CreateEventBus", json!({"Name":"hooks"})).await["EventBusArn"].clone();
    let bad = [
        json!({"AuthConfiguration":{"StaticTokenAuthConfiguration":{"TokenHttpHeader":"Host"}}}),
        json!({"AuthConfiguration":{"StaticTokenAuthConfiguration":{"TokenHttpHeader":"X-Token","SecretValue":"short"}}}),
        json!({"MetadataHttpHeaders":["X-Token"]}),
        json!({"MetadataHttpHeaders":["Authorization"]}),
        json!({"MetadataHttpHeaders":["X-Request","x-request"]}),
        json!({"AuthConfiguration":{"BasicHttpAuthConfiguration":{"Username":"alice"}}}),
        json!({"AuthConfiguration":{"HmacAuthConfiguration":{"Algorithm":"SHA256","Encoding":"HEX","SignatureHttpHeader":"X-Sig","SignedMessageComposition":"TIMESTAMP_DOT_BODY"}}}),
        json!({"AuthConfiguration":{"HmacAuthConfiguration":{"Algorithm":"SHA256","Encoding":"HEX","SignatureHttpHeader":"X-Sig","SignedMessageComposition":"BODY","SecretValue":"too-short"}}}),
        json!({"AuthConfiguration":{"HmacAuthConfiguration":{"Algorithm":"SHA256","Encoding":"HEX","SignatureHttpHeader":"X-Sig","SignedMessageComposition":"TIMESTAMP_DOT_BODY","TimestampHttpHeader":"X-Sig"}}}),
        json!({"KmsKeyIdentifier":"arn:aws:kms:eu-west-1:111111111111:key/key"}),
    ];
    for change in bad {
        let mut input = create(&bus, "invalid");
        for (field, value) in change.as_object().unwrap() {
            input["Configuration"]["WebhookEventsConfiguration"][field] = value.clone();
        }
        rejected(
            &endpoint,
            "CreateEventSource",
            input,
            400,
            "InvalidInputException",
        )
        .await;
    }
    assert_eq!(
        ok(&endpoint, "ListEventSources", json!({})).await["EventSources"],
        json!([])
    );
    server.abort();
    let _ = server.await;
}
#[cfg(all(feature = "secretsmanager", feature = "kms"))]
#[tokio::test]
async fn webhook_lifecycle_redacts_credentials_replays_and_preserves_identity() {
    let dir = Directory::new();
    let db = dir.0.join("state.sqlite");
    let (endpoint, server, store) = shared(&db,None).await;
    let bus = ok(&endpoint, "CreateEventBus", json!({"Name":"hooks"})).await["EventBusArn"].clone();
    let input = create(&bus, "hook");
    let created = ok(&endpoint, "CreateEventSource", input.clone()).await;
    assert_eq!(created["State"], "ACTIVE");
    let arn = &created["EventSourceArn"];
    let details = &created["EventSourceDetails"]["WebhookDetails"];
    assert!(
        details["WebhookUrl"]
            .as_str()
            .unwrap()
            .contains(".c01.events-webhook.us-east-1.localhost:")
    );
    assert_eq!(
        ok(&endpoint, "CreateEventSource", input.clone()).await,
        created
    );
    let mut changed = input.clone();
    changed["Configuration"]["WebhookEventsConfiguration"]["AuthConfiguration"]["StaticTokenAuthConfiguration"]
        ["SecretValue"] = json!("different-credential");
    rejected(
        &endpoint,
        "CreateEventSource",
        changed,
        409,
        "IdempotentParameterMismatchException",
    )
    .await;
    let described = ok(
        &endpoint,
        "DescribeEventSource",
        json!({"EventSourceArn":arn}),
    )
    .await;
    assert!(described["Configuration"]["WebhookEventsConfiguration"]["AuthConfiguration"]["StaticTokenAuthConfiguration"].get("SecretValue").is_none());
    let listed = ok(&endpoint, "ListEventSources", json!({})).await;
    assert_eq!(listed["EventSources"][0]["Type"], "WEBHOOK_EVENTS");
    assert_eq!(
        ok(&endpoint, "ListTagsForResource", json!({"ResourceArn":arn})).await["Tags"]["team"],
        "local"
    );
    let ctx = aws_mock::Context {
        account: "111111111111".into(),
        region: "us-east-1".into(),
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    assert_eq!(
        aws_mock::secretsmanager::handle(
            &store,
            &ctx,
            "GetSecretValue",
            &json!({"SecretId":details["SecretArn"]})
        )
        .unwrap()["SecretString"],
        "supplied-credential"
    );
    for table in ["eventbridgev2_sources", "eventbridgev2_source_changes"] {
        let db = store.lock().unwrap();
        let mut q = db
            .prepare(&format!("SELECT document FROM {table}"))
            .unwrap();
        for row in q.query_map([], |r| r.get::<_, String>(0)).unwrap() {
            assert!(!row.unwrap().contains("supplied-credential"));
        }
    }
    rejected(
        &endpoint,
        "UpdateEventSource",
        json!({"EventSourceArn":arn,"Configuration":configuration()}),
        400,
        "InvalidInputException",
    )
    .await;
    let mut config = configuration();
    config["WebhookEventsConfiguration"]["AuthConfiguration"]["StaticTokenAuthConfiguration"]
        .as_object_mut()
        .unwrap()
        .remove("SecretValue");
    config["WebhookEventsConfiguration"]["AuthConfiguration"]["StaticTokenAuthConfiguration"]["TokenHttpHeader"] =
        json!("X-New-Token");
    ok(
        &endpoint,
        "UpdateEventSource",
        json!({"EventSourceArn":arn,"Configuration":config,"Description":"changed"}),
    )
    .await;
    let updated = ok(
        &endpoint,
        "DescribeEventSource",
        json!({"EventSourceArn":arn}),
    )
    .await;
    assert_eq!(updated["EventSourceDetails"], created["EventSourceDetails"]);
    assert_eq!(updated["Description"], "changed");
    ok(&endpoint, "RevokeResource", json!({"Arn":arn})).await;
    rejected(
        &endpoint,
        "UpdateEventSource",
        json!({"EventSourceArn":arn,"Description":"refused"}),
        409,
        "InvalidStateException",
    )
    .await;
    server.abort();
    let _ = server.await;
    drop(store);
    let (endpoint, server, store) = shared(&db,None).await;
    assert_eq!(
        ok(
            &endpoint,
            "DescribeEventSource",
            json!({"EventSourceArn":arn})
        )
        .await["Revoked"],
        true
    );
    ok(
        &endpoint,
        "DeleteEventSource",
        json!({"EventSourceArn":arn}),
    )
    .await;
    assert_eq!(
        ok(&endpoint, "ListEventSources", json!({})).await["EventSources"],
        json!([])
    );
    assert!(
        aws_mock::secretsmanager::handle(
            &store,
            &ctx,
            "DescribeSecret",
            &json!({"SecretId":details["SecretArn"]})
        )
        .unwrap()["DeletedDate"]
            .as_f64()
            .is_some()
    );
    server.abort();
    let _ = server.await;
}
#[cfg(all(feature = "secretsmanager", feature = "kms"))]
#[tokio::test]
async fn webhook_key_updates_and_rejected_configurations_preserve_the_secret() {
    let dir = Directory::new();
    let db = dir.0.join("state.sqlite");
    let (endpoint, server, store) = shared(&db,None).await;
    let bus = ok(&endpoint, "CreateEventBus", json!({"Name":"keys"})).await["EventBusArn"].clone();
    let created = ok(&endpoint, "CreateEventSource", create(&bus, "keyed")).await;
    let arn = &created["EventSourceArn"];
    let ctx = aws_mock::Context {
        account: "111111111111".into(),
        region: "us-east-1".into(),
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    let key = aws_mock::kms::handle(&store, &ctx, "CreateKey", &json!({})).unwrap()["KeyMetadata"]
        ["Arn"]
        .clone();
    let mut config = configuration();
    config["WebhookEventsConfiguration"]["AuthConfiguration"]["StaticTokenAuthConfiguration"]
        .as_object_mut()
        .unwrap()
        .remove("SecretValue");
    config["WebhookEventsConfiguration"]["KmsKeyIdentifier"] = key.clone();
    ok(
        &endpoint,
        "UpdateEventSource",
        json!({"EventSourceArn":arn,"Configuration":config}),
    )
    .await;
    let secret = &created["EventSourceDetails"]["WebhookDetails"]["SecretArn"];
    assert_eq!(
        aws_mock::secretsmanager::handle(
            &store,
            &ctx,
            "DescribeSecret",
            &json!({"SecretId":secret})
        )
        .unwrap()["KmsKeyId"],
        key
    );
    let before = ok(
        &endpoint,
        "DescribeEventSource",
        json!({"EventSourceArn":arn}),
    )
    .await;
    config["WebhookEventsConfiguration"]["AuthConfiguration"] =
        json!({"BasicHttpAuthConfiguration":{}});
    rejected(
        &endpoint,
        "UpdateEventSource",
        json!({"EventSourceArn":arn,"Configuration":config}),
        400,
        "InvalidInputException",
    )
    .await;
    assert_eq!(
        ok(
            &endpoint,
            "DescribeEventSource",
            json!({"EventSourceArn":arn})
        )
        .await,
        before
    );
    let mut config = before["Configuration"].clone();
    config["WebhookEventsConfiguration"]["KmsKeyIdentifier"] = json!("");
    ok(
        &endpoint,
        "UpdateEventSource",
        json!({"EventSourceArn":arn,"Configuration":config}),
    )
    .await;
    aws_mock::kms::handle(&store, &ctx, "DisableKey", &json!({"KeyId":key})).unwrap();
    assert_eq!(
        aws_mock::secretsmanager::handle(
            &store,
            &ctx,
            "GetSecretValue",
            &json!({"SecretId":secret})
        )
        .unwrap()["SecretString"],
        "supplied-credential"
    );
    server.abort();
    let _ = server.await;
}

#[cfg(all(feature = "secretsmanager", feature = "kms"))]
#[tokio::test]
async fn webhook_rotation_replays_expires_and_recovers_after_a_lost_source_commit() {
    let dir = Directory::new();
    let db = dir.0.join("state.sqlite");
    let (endpoint, server, store) = shared(&db,None).await;
    let bus =
        ok(&endpoint, "CreateEventBus", json!({"Name":"rotate"})).await["EventBusArn"].clone();
    let mut input = create(&bus, "rotate");
    input["Configuration"]["WebhookEventsConfiguration"]["AuthConfiguration"] =
        json!({"BasicHttpAuthConfiguration":{"Username":"alice","Password":"initial-password"}});
    let created = ok(&endpoint, "CreateEventSource", input).await;
    let arn = &created["EventSourceArn"];
    let secret = &created["EventSourceDetails"]["WebhookDetails"]["SecretArn"];
    let ctx = aws_mock::Context {
        account: "111111111111".into(),
        region: "us-east-1".into(),
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    let read = || {
        aws_mock::secretsmanager::handle(
            &store,
            &ctx,
            "GetSecretValue",
            &json!({"SecretId":secret}),
        )
        .unwrap()
    };
    let before = ok(
        &endpoint,
        "DescribeEventSource",
        json!({"EventSourceArn":arn}),
    )
    .await;
    let request = json!({"EventSourceArn":arn,"ClientToken":"first","Credential":{"BasicHttpPassword":"rotated-password"}});
    let result = ok(&endpoint, "RotateWebhookCredentials", request.clone()).await;
    assert_eq!(result, json!({"SecretArn":secret}));
    let rotated = read();
    assert_eq!(
        serde_json::from_str::<Value>(rotated["SecretString"].as_str().unwrap()).unwrap(),
        json!({"username":"alice","password":"rotated-password"})
    );
    assert_eq!(
        ok(&endpoint, "RotateWebhookCredentials", request.clone()).await,
        result
    );
    assert_eq!(read()["VersionId"], rotated["VersionId"]);
    assert_eq!(
        ok(
            &endpoint,
            "DescribeEventSource",
            json!({"EventSourceArn":arn})
        )
        .await,
        before
    );
    let mut different = request.clone();
    different["Credential"]["BasicHttpPassword"] = json!("different-password");
    rejected(
        &endpoint,
        "RotateWebhookCredentials",
        different.clone(),
        409,
        "IdempotentParameterMismatchException",
    )
    .await;
    store
        .lock()
        .unwrap()
        .execute("UPDATE eventbridgev2_rotations SET expires=1", [])
        .unwrap();
    ok(&endpoint, "RotateWebhookCredentials", different).await;
    assert_ne!(read()["VersionId"], rotated["VersionId"]);
    store.lock().unwrap().execute_batch("CREATE TRIGGER fail_rotation_receipt BEFORE UPDATE ON eventbridgev2_rotations BEGIN SELECT RAISE(ABORT,'lost source commit'); END").unwrap();
    let pending = json!({"EventSourceArn":arn,"ClientToken":"pending","Credential":{"BasicHttpPassword":"durable-password"}});
    assert_ne!(
        call(&endpoint, "RotateWebhookCredentials", pending.clone())
            .await
            .0,
        200
    );
    let committed = read();
    assert_eq!(
        serde_json::from_str::<Value>(committed["SecretString"].as_str().unwrap()).unwrap()["password"],
        "durable-password"
    );
    {
        let db = store.lock().unwrap();
        let saved: String = db
            .query_row(
                "SELECT document FROM eventbridgev2_source_changes",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(!saved.contains("durable-password"));
        db.execute_batch("DROP TRIGGER fail_rotation_receipt")
            .unwrap();
    }
    // Recovery observes the owner's operation receipt without needing the supplied password.
    aws_mock::eventbridgev2::sources::reconcile(&store, arn.as_str().unwrap(), None)
        .await
        .unwrap();
    assert_eq!(read()["VersionId"], committed["VersionId"]);
    ok(&endpoint, "RotateWebhookCredentials", pending.clone()).await;
    ok(&endpoint, "RevokeResource", json!({"Arn":arn})).await;
    ok(&endpoint, "RotateWebhookCredentials", pending).await;
    rejected(
        &endpoint,
        "RotateWebhookCredentials",
        json!({"EventSourceArn":arn,"ClientToken":"revoked"}),
        409,
        "InvalidStateException",
    )
    .await;
    server.abort();
    let _ = server.await;
}

#[path = "webhooks_native.rs"]
mod native;

#[cfg(all(feature="secretsmanager",feature="kms"))]
#[path = "webhook_ingestion.rs"]
mod ingestion;

#[cfg(all(feature="secretsmanager",feature="kms"))]
#[path = "webhook_semantics.rs"]
mod semantics;

#[cfg(all(feature="secretsmanager",feature="kms"))]
#[path = "webhook_keys.rs"]
mod keys;
