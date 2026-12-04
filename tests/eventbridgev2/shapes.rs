use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};

#[tokio::test]
async fn upstream_errors_reach_http_and_rust_callers_without_writing_resources() {
    let dir = Directory::new();
    let database = dir.0.join("state.sqlite");
    let (endpoint, server) = start(&database, None).await;
    let store = aws_mock::Store::open(&dir.0.join("direct.sqlite")).unwrap();
    let ctx = aws_mock::Context::from_request(
        &axum::http::HeaderMap::new(),
        &"/".parse().unwrap(),
        &endpoint,
    );
    let cases: Vec<Value> =
        serde_json::from_str(include_str!("../fixtures/eventbridgev2-shapes.json")).unwrap();
    for case in cases.iter().filter(|case| !case["error"].is_null()) {
        let operation = case["operation"].as_str().unwrap();
        let (status, body) = raw(
            &endpoint,
            operation,
            STANDARD.decode(case["cbor"].as_str().unwrap()).unwrap(),
            "123456789012",
            "us-east-1",
        )
        .await;
        assert_eq!(status, 400, "{}: {body}", case["test"]);
        assert_eq!(body["__type"], case["error"]["code"], "{}", case["test"]);
        if case["error"]["message"].is_null() {
            assert!(body.get("message").is_none(), "{}: {body}", case["test"]);
        } else {
            assert_eq!(
                body["message"], case["error"]["message"],
                "{}",
                case["test"]
            );
        }
        let request: Value = serde_json::from_str(case["request"].as_str().unwrap()).unwrap();
        let error = aws_mock::eventbridgev2::handle(&store, &ctx, operation, &request, None)
            .await
            .unwrap_err();
        assert_eq!(error.code, case["error"]["code"]);
        // Rust's JSON map has sorted keys; HTTP preserves the incoming order.
        // The fixtures without colliding keys have identical error messages.
        if request.get("Tags").is_none() {
            assert_eq!(
                error.message,
                case["error"]["message"].as_str().unwrap_or(""),
                "{}",
                case["test"]
            );
        }
    }
    let http_db = rusqlite::Connection::open(&database).unwrap();
    for table in [
        "eventbridgev2_buses",
        "eventbridgev2_sources",
        "eventbridgev2_source_changes",
        "eventbridgev2_webhooks",
    ] {
        assert_eq!(
            http_db
                .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r
                    .get::<_, i64>(0))
                .unwrap(),
            0
        );
        assert_eq!(
            store
                .lock()
                .unwrap()
                .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r
                    .get::<_, i64>(0))
                .unwrap(),
            0
        );
    }
    assert_eq!(
        call(&endpoint, "ListEventSources", Value::Null).await.0,
        200
    );
    assert!(
        aws_mock::eventbridgev2::handle(&store, &ctx, "ListEventSources", &Value::Null, None)
            .await
            .is_ok()
    );
    assert_eq!(
        aws_mock::eventbridgev2::sources::handle(
            &store,
            &ctx,
            "CreateEventSource",
            &json!({"Name":3}),
            None
        )
        .await
        .unwrap_err()
        .code,
        "SerializationException"
    );
    stop(server).await;
}

#[tokio::test]
async fn modeled_tags_count_unicode_scalars_and_keep_java_ascii_whitespace_rules() {
    let dir = Directory::new();
    let (endpoint, server) = start(&dir.0.join("state.sqlite"), None).await;
    let bus =
        ok(&endpoint, "CreateEventBus", json!({"Name":"unicode"})).await["EventBusArn"].clone();
    let key = "😀".repeat(128);
    let value = "😀".repeat(256);
    let tags = json!({key.clone():value,"\u{00a0}non-ascii-space\u{00a0}":"allowed"});
    ok(
        &endpoint,
        "TagResource",
        json!({"ResourceArn":bus,"Tags":tags}),
    )
    .await;
    assert_eq!(
        ok(&endpoint, "ListTagsForResource", json!({"ResourceArn":bus})).await["Tags"],
        tags
    );
    ok(
        &endpoint,
        "UntagResource",
        json!({"ResourceArn":bus,"TagKeys":[key]}),
    )
    .await;
    rejected(
        &endpoint,
        "TagResource",
        json!({"ResourceArn":bus,"Tags":{" key":"value"}}),
        400,
        "InvalidInputException",
    )
    .await;
    stop(server).await;
}

#[cfg(all(feature = "secretsmanager", feature = "kms"))]
#[tokio::test]
async fn unicode_source_fields_and_prefixed_hmac_secrets_survive_provisioning() {
    let dir = Directory::new();
    let store = aws_mock::Store::open(&dir.0.join("state.sqlite")).unwrap();
    let ctx = aws_mock::Context::from_request(
        &axum::http::HeaderMap::new(),
        &"/".parse().unwrap(),
        "http://127.0.0.1:4566",
    );
    let bus = aws_mock::eventbridgev2::handle(
        &store,
        &ctx,
        "CreateEventBus",
        &json!({"Name":"unicode"}),
        None,
    )
    .await
    .unwrap()["EventBusArn"]
        .clone();
    let password = "😀".repeat(512);
    let hmac = STANDARD.encode(vec![b'x'; 384]);
    for (name, auth, secret) in [
        (
            "basic",
            json!({"BasicHttpAuthConfiguration":{"Username":"😀".repeat(512),"Password":password}}),
            None,
        ),
        (
            "hmac",
            json!({"HmacAuthConfiguration":{"Algorithm":"SHA256","Encoding":"BASE64","SecretEncoding":"BASE64","SignatureHttpHeader":"X-Sig","SignedMessageComposition":"BODY","SecretValue":format!("whsec_{hmac}")}}),
            Some(hmac.as_str()),
        ),
    ] {
        let request = json!({"Name":name,"ClientToken":name,"EventBusArn":bus,"Description":"😀".repeat(512),"Tags":{"😀".repeat(128):"😀".repeat(256)},"Configuration":{"WebhookEventsConfiguration":{"RoleArn":format!("arn:aws:iam::{}:role/webhook",ctx.account),"AuthConfiguration":auth}}});
        let source =
            aws_mock::eventbridgev2::handle(&store, &ctx, "CreateEventSource", &request, None)
                .await
                .unwrap();
        let described = aws_mock::eventbridgev2::handle(
            &store,
            &ctx,
            "DescribeEventSource",
            &json!({"EventSourceArn":source["EventSourceArn"]}),
            None,
        )
        .await
        .unwrap();
        assert_eq!(described["Description"], request["Description"]);
        let saved = aws_mock::secretsmanager::handle(
            &store,
            &ctx,
            "GetSecretValue",
            &json!({"SecretId":source["EventSourceDetails"]["WebhookDetails"]["SecretArn"]}),
        )
        .unwrap()["SecretString"]
            .clone();
        if let Some(secret) = secret {
            assert_eq!(saved, secret);
        } else {
            let saved: Value = serde_json::from_str(saved.as_str().unwrap()).unwrap();
            assert_eq!(saved["password"], password);
            assert_eq!(saved["username"], "😀".repeat(512));
        }
    }
}
