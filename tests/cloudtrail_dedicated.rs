#![cfg(all(
    feature = "cloudtrail",
    feature = "kinesis",
    feature = "firehose",
    feature = "servicediscovery"
))]
use aws_mock::{Context, Store, cloudtrail};
use axum::{
    body::Bytes,
    extract::State,
    http::{HeaderMap, Method, Uri},
};
use serde_json::json;
use std::sync::Arc;

#[tokio::test]
async fn synchronous_service_embeddings_capture_operations_and_response_ids() {
    let root = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("cloudtrail-http-{}", uuid::Uuid::new_v4()));
    let store = Arc::new(Store::open(&root.join("state.sqlite")).unwrap());
    let router = axum::Router::new()
        .fallback(
            |State(store): State<Arc<Store>>,
             method: Method,
             uri: Uri,
             headers: HeaderMap,
             body: Bytes| async move {
                let ctx = Context::from_request(&headers, &uri, "");
                match headers["x-amz-target"]
                    .to_str()
                    .unwrap()
                    .split('.')
                    .next()
                    .unwrap()
                {
                    "Kinesis_20131202" => {
                        aws_mock::kinesis::http(&store, &ctx, &method, &uri, &headers, body)
                    }
                    "Firehose_20150804" => {
                        aws_mock::firehose::http(&store, &ctx, &method, &uri, &headers, body)
                    }
                    _ => aws_mock::servicediscovery::http(
                        &store, &ctx, &method, &uri, &headers, body,
                    ),
                }
            },
        )
        .layer(axum::middleware::from_fn(
            aws_mock::request_metadata::capture,
        ))
        .with_state(store.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
        )
        .await
        .unwrap();
    });
    let client = reqwest::Client::new();
    let ctx = Context {
        account: "000000000000".into(),
        region: "us-east-1".into(),
        endpoint: endpoint.clone(),
        identity: None,
        access_key: "test".into(),
    };
    for (prefix, action) in [
        ("Kinesis_20131202", "ListStreams"),
        ("Firehose_20150804", "ListDeliveryStreams"),
        ("Route53AutoNaming_v20170314", "ListNamespaces"),
    ] {
        let response = client
            .post(&endpoint)
            .header("x-amz-target", format!("{prefix}.{action}"))
            .header("user-agent", "embedded-service-test")
            .json(&json!({}))
            .send()
            .await
            .unwrap();
        assert!(response.status().is_success());
        let id = response.headers()["x-amzn-requestid"].to_str().unwrap();
        let page = cloudtrail::handle(
            &store,
            &ctx,
            "LookupEvents",
            &json!({"LookupAttributes":[{"AttributeKey":"EventName","AttributeValue":action}]}),
        )
        .unwrap();
        let events = page["Events"].as_array().unwrap();
        assert_eq!(events.len(), 1);
        let event: serde_json::Value =
            serde_json::from_str(events[0]["CloudTrailEvent"].as_str().unwrap()).unwrap();
        assert_eq!(event["requestID"], id);
        assert_eq!(event["sourceIPAddress"], "127.0.0.1");
        assert_eq!(event["userAgent"], "embedded-service-test");
        assert_eq!(event["readOnly"], true);
    }
    server.abort();
    let _ = server.await;
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}
