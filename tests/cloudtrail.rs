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
            .contains(if cfg!(feature = "s3") {
                "NoSuchBucket"
            } else {
                "discovery"
            })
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

#[cfg(feature = "s3")]
#[tokio::test]
async fn local_self_capture_failure_rolls_back_object_and_acknowledgement() {
    use axum::{
        body::Bytes,
        http::{HeaderMap, Method},
    };
    let root = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("cloudtrail-self-{}", uuid::Uuid::new_v4()));
    let store = Store::open(&root.join("state.sqlite")).unwrap();
    let ctx = Context {
        account: "000000000000".into(),
        region: "us-east-1".into(),
        endpoint: "http://localhost".into(),
        identity: None,
        access_key: String::new(),
    };
    assert_eq!(
        aws_mock::s3::handle(
            &store,
            &ctx,
            &Method::PUT,
            &"/audit-bucket".parse().unwrap(),
            &HeaderMap::new(),
            Bytes::new()
        )
        .status(),
        200
    );
    cloudtrail::handle(
        &store,
        &ctx,
        "CreateTrail",
        &json!({"Name":"audit-trail","S3BucketName":"audit-bucket"}),
    )
    .unwrap();
    cloudtrail::handle(&store,&ctx,"PutEventSelectors",&json!({"TrailName":"audit-trail","EventSelectors":[{"IncludeManagementEvents":false,"DataResources":[{"Type":"AWS::S3::Object","Values":["arn:aws:s3:::*/*"]}]}]})).unwrap();
    cloudtrail::handle(&store, &ctx, "StartLogging", &json!({"Name":"audit-trail"})).unwrap();
    let record = json!({"eventID":uuid::Uuid::new_v4().to_string(),"recipientAccountId":ctx.account,"awsRegion":ctx.region,"eventTime":chrono::Utc::now().to_rfc3339(),"eventSource":"s3.amazonaws.com","eventName":"PutObject","eventCategory":"Data","readOnly":false,"resources":[{"type":"AWS::S3::Object","ARN":"arn:aws:s3:::source/seed"}]});
    cloudtrail::ingest(&store, &ctx, &json!({"Events":[record]})).unwrap();
    store.lock().unwrap().execute_batch("CREATE TRIGGER fail_self BEFORE INSERT ON cloudtrail_receipts BEGIN SELECT RAISE(ABORT,'self capture failed'); END;").unwrap();
    assert_eq!(cloudtrail::deliver(&store, None).await.unwrap(), 0);
    {
        let db = store.lock().unwrap();
        assert_eq!(
            db.query_row("SELECT count(*) FROM s3_objects", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            0
        );
        assert_eq!(
            db.query_row("SELECT count(*) FROM cloudtrail_deliveries", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            1
        );
        db.execute_batch("DROP TRIGGER fail_self; UPDATE cloudtrail_deliveries SET retry_at=0;")
            .unwrap();
    }
    assert_eq!(cloudtrail::deliver(&store, None).await.unwrap(), 1);
    {
        let db = store.lock().unwrap();
        assert_eq!(
            db.query_row("SELECT count(*) FROM s3_objects", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            1
        );
        assert_eq!(
            db.query_row("SELECT count(*) FROM cloudtrail_deliveries", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            1
        );
    }
    cloudtrail::handle(&store, &ctx, "StopLogging", &json!({"Name":"audit-trail"})).unwrap();
    assert_eq!(cloudtrail::deliver(&store, None).await.unwrap(), 1);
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

#[test]
fn s3_selector_forms_keep_bucket_boundaries_and_literal_key_prefixes() {
    let root = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("cloudtrail-selectors-{}", uuid::Uuid::new_v4()));
    let store = Store::open(&root.join("state.sqlite")).unwrap();
    // These cases follow Floci's CloudTrailSelectorMatchingTest, including its
    // permissive whole-bucket forms and the object-only wildcard.
    for (region, partition) in [
        ("us-east-1", "aws"),
        ("cn-north-1", "aws-cn"),
        ("us-gov-west-1", "aws-us-gov"),
    ] {
        let ctx = Context {
            account: "000000000000".into(),
            region: region.into(),
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        cloudtrail::handle(
            &store,
            &ctx,
            "CreateTrail",
            &json!({"Name":"selector-trail","S3BucketName":"audit-bucket"}),
        )
        .unwrap();
        cloudtrail::handle(
            &store,
            &ctx,
            "StartLogging",
            &json!({"Name":"selector-trail"}),
        )
        .unwrap();
        for (tail, bucket, key, expected) in [
            ("", "source", Some("a"), true),
            ("::: /", "source", Some("a"), false),
            (":::", "source", None, true),
            (":::/", "source", Some("a"), true),
            (":::*", "source", None, true),
            (":::*/*", "source", None, false),
            (":::*/*", "source", Some("a/b"), true),
            (":::source", "source-other", Some("a"), false),
            (":::source", "source", None, true),
            (":::source/", "source", None, true),
            (":::source/", "other", Some("a"), false),
            (":::source/logs", "source", Some("logs-v2/a"), true),
            (":::source/logs/", "source", Some("logs-v2/a"), false),
            (":::source/logs/", "source", None, false),
            (":::source/logs/", "source", Some("logs/a"), true),
            (":::source/log*", "source", Some("logs/a"), false),
        ] {
            let selector = format!("arn:{partition}:s3{tail}");
            cloudtrail::handle(&store,&ctx,"PutEventSelectors",&json!({"TrailName":"selector-trail","EventSelectors":[{"IncludeManagementEvents":false,"DataResources":[{"Type":"AWS::S3::Object","Values":[selector]}]}]})).unwrap();
            let resource = format!(
                "arn:{partition}:s3:::{bucket}{}",
                key.map_or(String::new(), |key| format!("/{key}"))
            );
            let record = json!({"eventID":uuid::Uuid::new_v4().to_string(),"recipientAccountId":ctx.account,"awsRegion":ctx.region,"eventTime":chrono::Utc::now().to_rfc3339(),"eventSource":"s3.amazonaws.com","eventName":"GetObject","eventCategory":"Data","readOnly":true,"resources":[{"type":if key.is_some(){"AWS::S3::Object"}else{"AWS::S3::Bucket"},"ARN":resource}]});
            cloudtrail::ingest(&store, &ctx, &json!({"Events":[record]})).unwrap();
            let db = store.lock().unwrap();
            let count = db
                .query_row("SELECT count(*) FROM cloudtrail_deliveries", [], |r| {
                    r.get::<_, i64>(0)
                })
                .unwrap();
            assert_eq!(count, i64::from(expected), "{selector}, {resource}");
            db.execute("DELETE FROM cloudtrail_deliveries", []).unwrap();
        }
        cloudtrail::handle(
            &store,
            &ctx,
            "DeleteTrail",
            &json!({"Name":"selector-trail"}),
        )
        .unwrap();
    }
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(feature = "s3")]
#[tokio::test]
async fn embedded_s3_correlates_audit_ids_and_uses_only_the_connection_address() {
    for connection_info in [true, false] {
        let root = std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("cloudtrail-peer-{}", uuid::Uuid::new_v4()));
        let path = root.join("state.sqlite");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let router = aws_mock::s3::router(&path, &endpoint).unwrap();
        let server = tokio::spawn(async move {
            if connection_info {
                axum::serve(
                    listener,
                    router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
                )
                .await
                .unwrap();
            } else {
                axum::serve(listener, router).await.unwrap();
            }
        });
        let client = reqwest::Client::new();
        for (bucket, status) in [("embedded-audit-source", 200), ("invalid_bucket", 400)] {
            let response = client
                .put(format!("{endpoint}/{bucket}"))
                .header("user-agent", "embedded-s3-client")
                .header("x-forwarded-for", "203.0.113.7")
                .header("x-real-ip", "192.0.2.1")
                .header("x-amz-request-id", "forged-request-id")
                .send()
                .await
                .unwrap();
            assert_eq!(response.status().as_u16(), status);
            let id = response.headers()["x-amz-request-id"]
                .to_str()
                .unwrap()
                .to_owned();
            assert_ne!(id, "forged-request-id");
            if status == 400 {
                assert!(
                    response
                        .text()
                        .await
                        .unwrap()
                        .contains(&format!("<RequestId>{id}</RequestId>"))
                );
            }
            let db = rusqlite::Connection::open(&path).unwrap();
            let raw: String = db.query_row("SELECT document FROM cloudtrail_events WHERE json_extract(document,'$.requestID')=?1", [&id], |r| r.get(0)).unwrap();
            let event: serde_json::Value = serde_json::from_str(&raw).unwrap();
            assert_eq!(event["userAgent"], "embedded-s3-client");
            if connection_info {
                assert_eq!(event["sourceIPAddress"], "127.0.0.1");
            } else {
                assert!(event.get("sourceIPAddress").is_none());
            }
        }
        server.abort();
        let _ = server.await;
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[test]
fn numeric_service_names_are_audited_but_internal_transport_is_not() {
    let root = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("cloudtrail-services-{}", uuid::Uuid::new_v4()));
    let store = Store::open(&root.join("state.sqlite")).unwrap();
    let ctx = Context {
        account: "111122223333".into(),
        region: "us-east-1".into(),
        endpoint: String::new(),
        identity: None,
        access_key: "test".into(),
    };
    for (service, action) in [
        ("ec2", "DescribeVpcs"),
        ("elbv2", "DescribeLoadBalancers"),
        ("AwsEmulatedEc2", "AcquireMskNetwork"),
        ("cloudtrail", "LookupEvents"),
    ] {
        aws_mock::cloudtrail_capture::management(&store, &ctx, service, action, None).unwrap();
    }
    let history = cloudtrail::handle(&store, &ctx, "LookupEvents", &json!({})).unwrap();
    let events = history["Events"].as_array().unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(
        events[0]["EventSource"],
        "elasticloadbalancing.amazonaws.com"
    );
    assert_eq!(events[1]["EventSource"], "ec2.amazonaws.com");
    for event in events {
        let record: serde_json::Value =
            serde_json::from_str(event["CloudTrailEvent"].as_str().unwrap()).unwrap();
        assert!(record.get("sourceIPAddress").is_none());
        assert!(record.get("userAgent").is_none());
        uuid::Uuid::parse_str(record["requestID"].as_str().unwrap()).unwrap();
    }
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}
