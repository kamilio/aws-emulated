#![cfg(feature = "cloudtrail")]
use aws_mock::{Context, Store, cloudtrail};
use serde_json::json;

#[tokio::test]
async fn embedded_history_selectors_and_pending_delivery_survive_restart() {
    let root = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("cloudtrail-{}", uuid::Uuid::new_v4()));
    let path = root.join("state.sqlite");
    let ctx = Context {
        account: "111122223333".into(),
        region: "us-east-1".into(),
        endpoint: String::new(),
        identity: None,
        access_key: "test".into(),
    };
    let store = Store::open(&path).unwrap();
    let trail = cloudtrail::handle(
        &store,
        &ctx,
        "CreateTrail",
        &json!({"Name":"embedded-trail","S3BucketName":"audit-bucket"}),
    )
    .unwrap();
    cloudtrail::handle(
        &store,
        &ctx,
        "StartLogging",
        &json!({"Name":trail["TrailARN"]}),
    )
    .unwrap();
    let event = json!({"eventID":uuid::Uuid::new_v4().to_string(),"recipientAccountId":ctx.account,"awsRegion":ctx.region,"eventTime":chrono::Utc::now().to_rfc3339(),"eventSource":"iam.amazonaws.com","eventName":"CreateUser","eventCategory":"Management","readOnly":false,"userIdentity":{"accessKeyId":"test","userName":"developer"}});
    for _ in 0..2 {
        cloudtrail::ingest(&store, &ctx, &json!({"Events":[event]})).unwrap();
    }
    assert_eq!(
        cloudtrail::handle(&store, &ctx, "LookupEvents", &json!({})).unwrap()["Events"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        store
            .lock()
            .unwrap()
            .query_row("SELECT count(*) FROM cloudtrail_deliveries", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        1
    );
    drop(store);
    let store = Store::open(&path).unwrap();
    assert_eq!(
        cloudtrail::handle(&store, &ctx, "LookupEvents", &json!({})).unwrap()["Events"][0]["EventName"],
        "CreateUser"
    );
    cloudtrail::deliver(&store, None).await.unwrap();
    assert!(
        cloudtrail::handle(
            &store,
            &ctx,
            "GetTrailStatus",
            &json!({"Name":"embedded-trail"})
        )
        .unwrap()["LatestDeliveryError"]
            .as_str()
            .unwrap()
            .contains("discovery")
    );
    cloudtrail::handle(
        &store,
        &ctx,
        "DeleteTrail",
        &json!({"Name":"embedded-trail"}),
    )
    .unwrap();
    assert_eq!(
        store
            .lock()
            .unwrap()
            .query_row("SELECT count(*) FROM cloudtrail_deliveries", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn embedded_router_accepts_python_and_go_sdk_targets() {
    let root = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("cloudtrail-wire-{}", uuid::Uuid::new_v4()));
    let router = cloudtrail::router(root.join("state.sqlite")).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let client = reqwest::Client::new();
    for prefix in [
        "com.amazonaws.cloudtrail.v20131101.CloudTrail_20131101",
        "CloudTrail_20131101",
    ] {
        let response = client
            .post(&endpoint)
            .header("x-amz-target", format!("{prefix}.DescribeTrails"))
            .json(&json!({}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(
            response.json::<serde_json::Value>().await.unwrap(),
            json!({"trailList":[]})
        );
    }
    server.abort();
    let _ = server.await;
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn history_retention_and_receipts_are_scoped() {
    let root = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("cloudtrail-retention-{}", uuid::Uuid::new_v4()));
    let store = Store::open(&root.join("state.sqlite")).unwrap();
    let ctx = Context {
        account: "111122223333".into(),
        region: "us-east-1".into(),
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    let mut record = json!({"eventID":uuid::Uuid::new_v4().to_string(),"recipientAccountId":ctx.account,"awsRegion":ctx.region,"eventTime":(chrono::Utc::now()-chrono::Duration::days(91)).to_rfc3339(),"eventSource":"iam.amazonaws.com","eventName":"CreateUser","eventCategory":"Management","readOnly":false});
    cloudtrail::ingest(&store, &ctx, &json!({"Events":[record]})).unwrap();
    assert_eq!(
        cloudtrail::handle(&store, &ctx, "LookupEvents", &json!({})).unwrap()["Events"],
        json!([])
    );
    record["eventID"] = json!(uuid::Uuid::new_v4().to_string());
    record["eventTime"] = json!(chrono::Utc::now().to_rfc3339());
    cloudtrail::ingest(&store, &ctx, &json!({"Events":[record]})).unwrap();
    let mut other = ctx.clone();
    other.region = "us-west-2".into();
    assert!(cloudtrail::ingest(&store, &other, &json!({"Events":[record]})).is_err());
    record["awsRegion"] = json!(other.region);
    cloudtrail::ingest(&store, &other, &json!({"Events":[record]})).unwrap();
    assert_eq!(
        cloudtrail::handle(&store, &other, "LookupEvents", &json!({})).unwrap()["Events"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    other.account = "444455556666".into();
    record["recipientAccountId"] = json!(other.account);
    cloudtrail::ingest(&store, &other, &json!({"Events":[record]})).unwrap();
    assert_eq!(
        cloudtrail::handle(&store, &other, "LookupEvents", &json!({})).unwrap()["Events"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        cloudtrail::handle(&store, &ctx, "LookupEvents", &json!({})).unwrap()["Events"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}
