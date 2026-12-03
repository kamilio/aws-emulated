#![cfg(all(
    feature = "firehose",
    feature = "s3",
    feature = "kms",
    feature = "discovery"
))]

use aws_mock::{Context, Store};
use axum::{
    body::Bytes,
    http::{HeaderMap, Method},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

#[tokio::test]
async fn concurrent_local_deliveries_publish_and_acknowledge_once() {
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("firehose-kms-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let calls = Arc::new(AtomicUsize::new(0));
    let router = aws_mock::kms::router(directory.join("kms.sqlite"))
        .unwrap()
        .layer(axum::middleware::from_fn({
            let barrier = barrier.clone();
            let calls = calls.clone();
            move |request: axum::extract::Request, next: axum::middleware::Next| {
                let barrier = barrier.clone();
                let calls = calls.clone();
                async move {
                    let wait = request
                        .headers()
                        .get("x-amz-target")
                        .is_some_and(|value| value == "TrentService.GenerateDataKey")
                        && calls.fetch_add(1, Ordering::SeqCst) < 2;
                    let response = next.run(request).await;
                    if wait {
                        barrier.wait().await;
                    }
                    response
                }
            }
        }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let key: Value = reqwest::Client::new()
        .post(&endpoint)
        .header("x-amz-target", "TrentService.CreateKey")
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let key = key["KeyMetadata"]["Arn"].as_str().unwrap();
    let publication = directory.join("endpoints.json");
    std::fs::write(
        &publication,
        json!({"services":{"kms":endpoint}}).to_string(),
    )
    .unwrap();
    let services = aws_mock::discovery::Discovery::new(publication).unwrap();
    let store = Store::open(&directory.join("source.sqlite")).unwrap();
    let ctx = Context::from_request(
        &HeaderMap::new(),
        &"/".parse().unwrap(),
        "http://127.0.0.1:4566",
    );
    assert!(
        aws_mock::s3::handle(
            &store,
            &ctx,
            &Method::PUT,
            &"/local-events".parse().unwrap(),
            &HeaderMap::new(),
            Bytes::new()
        )
        .status()
        .is_success()
    );
    // Model a standalone bucket reopened after adding KMS to its source executable.
    store
        .lock()
        .unwrap()
        .execute(
            "UPDATE s3_buckets SET configuration=json_set(configuration,'$.kms_source','kms')",
            [],
        )
        .unwrap();
    aws_mock::firehose::handle(&store, &ctx, "CreateDeliveryStream", &json!({"DeliveryStreamName":"events","ExtendedS3DestinationConfiguration":{"BucketARN":"arn:aws:s3:::local-events","RoleARN":"arn:aws:iam::000000000000:role/firehose","BufferingHints":{"SizeInMBs":1,"IntervalInSeconds":0},"EncryptionConfiguration":{"KMSEncryptionConfig":{"AWSKMSKeyARN":key}}}})).unwrap();
    aws_mock::firehose::handle(&store, &ctx, "PutRecord", &json!({"DeliveryStreamName":"events","Record":{"Data":STANDARD.encode(b"one committed object")}})).unwrap();
    let results = tokio::time::timeout(std::time::Duration::from_secs(15), async {
        tokio::join!(
            aws_mock::firehose::tick_discovered(&store, Some(&services)),
            aws_mock::firehose::tick_discovered(&store, Some(&services))
        )
    })
    .await
    .unwrap();
    assert_eq!(results.0.unwrap() + results.1.unwrap(), 1);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let key: String = {
        let db = store.lock().unwrap();
        assert_eq!(
            db.query_row("SELECT count(*) FROM s3_objects", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            1
        );
        assert_eq!(
            db.query_row("SELECT count(*) FROM firehose_records", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            0
        );
        assert_eq!(
            db.query_row("SELECT count(*) FROM kms_keys", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            0
        );
        db.query_row("SELECT key FROM s3_objects", [], |r| r.get(0))
            .unwrap()
    };
    let response = aws_mock::s3::handle_discovered(
        &store,
        &services,
        &ctx,
        &Method::GET,
        &format!("/local-events/{key}").parse().unwrap(),
        &HeaderMap::new(),
        Bytes::new(),
    )
    .await;
    assert!(response.status().is_success());
    assert_eq!(
        axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap(),
        b"one committed object"[..]
    );
    drop(store);
    server.abort();
    let _ = server.await;
    std::fs::remove_dir_all(directory).unwrap();
}
