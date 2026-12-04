#![cfg(all(
    feature = "resourcegroupstaggingapi",
    feature = "sqs",
    feature = "logs",
    feature = "s3"
))]
use aws_mock::{Context, Store};
use axum::http::{HeaderMap, Uri};
use serde_json::{Value, json};

fn directory() -> std::path::PathBuf {
    let path = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("tagging-router-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&path).unwrap();
    path
}
async fn start(router: axum::Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (endpoint, task)
}
async fn call(endpoint: &str, target: &str, input: Value) -> Value {
    let response = reqwest::Client::new()
        .post(endpoint)
        .header("x-amz-target", target)
        .json(&input)
        .send()
        .await
        .unwrap();
    let status = response.status();
    let value: Value = response.json().await.unwrap();
    assert!(status.is_success(), "{value}");
    value
}
#[tokio::test]
async fn embedded_tagging_reads_existing_owner_state_and_survives_restart() {
    let path = directory();
    let database = path.join("state.sqlite");
    let ctx = Context::from_request(
        &HeaderMap::new(),
        &Uri::from_static("/"),
        "http://localhost:4566",
    );
    {
        let store = Store::open(&database).unwrap();
        aws_mock::sqs::handle(
            &store,
            &tokio::sync::Notify::new(),
            &ctx,
            "CreateQueue",
            json!({"QueueName":"embedded","tags":{"Team":"local"}}),
        )
        .await
        .unwrap();
    }
    for _ in 0..2 {
        let (endpoint, server) =
            start(aws_mock::resourcegroupstaggingapi::router(&database, None).unwrap()).await;
        let value = call(
            &endpoint,
            "ResourceGroupsTaggingAPI_20170126.GetResources",
            json!({"ResourceTypeFilters":["sqs:queue"]}),
        )
        .await;
        let arn = value["ResourceTagMappingList"][0]["ResourceARN"]
            .as_str()
            .unwrap();
        assert!(arn.ends_with(":embedded"));
        assert_eq!(
            call(
                &endpoint,
                "ResourceGroupsTaggingAPI_20170126.TagResources",
                json!({"ResourceARNList":[arn],"Tags":{"Owner":"embedding"}})
            )
            .await["FailedResourcesMap"],
            json!({})
        );
        server.abort();
        assert!(server.await.unwrap_err().is_cancelled());
    }
    std::fs::remove_dir_all(path).unwrap();
}
#[tokio::test]
async fn embedded_owner_routers_expose_only_their_own_catalog() {
    let path = directory();
    let routers = [
        (
            "sqs",
            aws_mock::sqs::router(path.join("sqs.sqlite"), "http://localhost:4566").unwrap(),
        ),
        (
            "logs",
            aws_mock::logs::router(path.join("logs.sqlite")).unwrap(),
        ),
        (
            "s3",
            aws_mock::s3::router(path.join("s3.sqlite"), "http://localhost:4566").unwrap(),
        ),
    ];
    for (owner, router) in routers {
        let (endpoint, server) = start(router).await;
        assert_eq!(
            call(
                &endpoint,
                "AwsEmulatedTagging.Catalog",
                json!({"Service":owner})
            )
            .await["Resources"],
            json!([])
        );
        let response = reqwest::Client::new()
            .post(&endpoint)
            .header("x-amz-target", "AwsEmulatedTagging.Catalog")
            .json(&json!({"Service":"lambda"}))
            .send()
            .await
            .unwrap();
        assert!(!response.status().is_success());
        server.abort();
        assert!(server.await.unwrap_err().is_cancelled());
    }
    std::fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn smithy_cbor_handles_errors_and_integer_failure_statuses() {
    let path = directory();
    let (endpoint, server) =
        start(aws_mock::resourcegroupstaggingapi::router(path.join("state.sqlite"), None).unwrap())
            .await;
    let request = json!({"ResourceARNList":["arn:aws:sqs:us-east-1:000000000000:missing"],"Tags":{"Team":"local"}});
    let mut body = Vec::new();
    ciborium::ser::into_writer(&request, &mut body).unwrap();
    let response = reqwest::Client::new()
        .post(format!(
            "{endpoint}/service/ResourceGroupsTaggingAPI_20170126/operation/TagResources"
        ))
        .header("smithy-protocol", "rpc-v2-cbor")
        .header("content-type", "application/cbor")
        .body(body)
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success());
    assert_eq!(response.headers()["content-type"], "application/cbor");
    let body = response.bytes().await.unwrap();
    let value: Value = ciborium::de::from_reader(body.as_ref()).unwrap();
    assert!(
        value["FailedResourcesMap"]["arn:aws:sqs:us-east-1:000000000000:missing"]["StatusCode"]
            .is_u64(),
        "{value}"
    );
    let response = reqwest::Client::new()
        .post(format!(
            "{endpoint}/service/ResourceGroupsTaggingAPI_20170126/operation/GetResources"
        ))
        .body(vec![0xa0, 0xa0])
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 400);
    let body = response.bytes().await.unwrap();
    let value: Value = ciborium::de::from_reader(body.as_ref()).unwrap();
    assert_eq!(value["__type"], "SerializationException");
    server.abort();
    assert!(server.await.unwrap_err().is_cancelled());
    std::fs::remove_dir_all(path).unwrap();
}
