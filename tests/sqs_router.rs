#![cfg(feature = "sqs")]

#[tokio::test]
async fn dropping_all_router_clones_releases_the_database_and_background_worker() {
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("sqs-router-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let database = directory.join("state.sqlite");
    for _ in 0..3 {
        let router = aws_mock::sqs::router(&database, "http://127.0.0.1:4566").unwrap();
        let clone = router.clone();
        drop(router);
        tokio::time::sleep(std::time::Duration::from_millis(110)).await;
        assert!(aws_mock::Store::open(&database).is_err());
        drop(clone);
        let mut released = false;
        for _ in 0..100 {
            if let Ok(store) = aws_mock::Store::open(&database) {
                drop(store);
                released = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(released, "SQS background worker retained the database");
    }
    std::fs::remove_dir_all(directory).unwrap();
}

#[test]
fn invalid_endpoints_and_missing_runtime_do_not_create_state() {
    let database = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("sqs-invalid-{}.sqlite", uuid::Uuid::new_v4()));
    for endpoint in [
        "not a URL",
        "file:///data/sqs",
        "http://user:password@localhost",
        "http://localhost/path",
        "http://localhost?query=1",
        "http://localhost/#fragment",
        "http://127.0.0.1:4566",
    ] {
        assert!(aws_mock::sqs::router(&database, endpoint).is_err());
        assert!(!database.exists());
    }
}

#[cfg(all(feature = "discovery", not(feature = "kms")))]
#[tokio::test]
async fn embedded_sqs_uses_independent_kms_without_a_local_key_catalog() {
    use axum::{extract::Json, http::HeaderMap, routing::post};
    use serde_json::{Value, json};
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("sqs-discovered-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let key = "arn:aws:kms:us-east-1:000000000000:key/embedded";
    let (sender, mut received) = tokio::sync::mpsc::unbounded_channel();
    // This transport peer echoes opaque payloads; the process tests exercise real KMS crypto.
    let peer=axum::Router::new().route("/",post(move |headers:HeaderMap,body:axum::body::Bytes| {
        let sender=sender.clone();async move {
            let input:Value=serde_json::from_slice(&body).unwrap();
            let target=headers["x-amz-target"].to_str().unwrap();
            let decrypt=target=="AwsEmulatedKms.DecryptSqsMessages";
            assert!(decrypt || target=="AwsEmulatedKms.EncryptSqsMessages");
            sender.send(input.clone()).unwrap();
            Json(json!({"Records":input["Records"].as_array().unwrap().iter().map(|record| {
                let mut output=json!({"KeyId":key});
                output[if decrypt {"Plaintext"} else {"CiphertextBlob"}]=record[if decrypt {"CiphertextBlob"} else {"Plaintext"}].clone();output
            }).collect::<Vec<_>>()}))
        }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let kms = listener.local_addr().unwrap();
    let peer = tokio::spawn(async move { axum::serve(listener, peer).await.unwrap() });
    let publication = directory.join("endpoints.json");
    std::fs::write(
        &publication,
        json!({"services":{"kms":format!("http://{kms}")}}).to_string(),
    )
    .unwrap();
    let services = aws_mock::discovery::Discovery::new(publication).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let database = directory.join("state.sqlite");
    let router = aws_mock::sqs::router_discovered(&database, &endpoint, services).unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let http = reqwest::Client::new();
    let call = |action: &str, input: Value| {
        let request = http
            .post(&endpoint)
            .header("x-amz-target", format!("AmazonSQS.{action}"))
            .json(&input);
        async move {
            let response = request.send().await.unwrap();
            let status = response.status();
            let value = response.json::<Value>().await.unwrap();
            assert!(status.is_success(), "{status}: {value}");
            value
        }
    };
    let url = call(
        "CreateQueue",
        json!({"QueueName":"embedded","Attributes":{"KmsMasterKeyId":key}}),
    )
    .await["QueueUrl"]
        .clone();
    let sent = call(
        "SendMessage",
        json!({"QueueUrl":url,"MessageBody":"embedded payload"}),
    )
    .await;
    let result = call("ReceiveMessage", json!({"QueueUrl":url})).await;
    assert_eq!(result["Messages"][0]["Body"], "embedded payload");
    assert_eq!(result["Messages"][0]["MessageId"], sent["MessageId"]);
    let encrypted = received.recv().await.unwrap();
    let decrypted = received.recv().await.unwrap();
    assert_eq!(
        encrypted["Records"][0]["EncryptionContext"],
        decrypted["Records"][0]["EncryptionContext"]
    );
    assert_eq!(
        encrypted["Records"][0]["EncryptionContext"]["MessageId"],
        sent["MessageId"]
    );
    let db = rusqlite::Connection::open(&database).unwrap();
    assert!(
        !db.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='kms_keys')",
            [],
            |r| r.get::<_, bool>(0)
        )
        .unwrap()
    );
    drop(db);
    drop(http);
    server.abort();
    peer.abort();
    let _ = server.await;
    let _ = peer.await;
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            if let Ok(store) = aws_mock::Store::open(&database) {
                drop(store);
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test]
async fn direct_library_requests_advance_local_redrive_without_a_router() {
    use serde_json::{Value, json};
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("sqs-direct-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let store = aws_mock::Store::open(&directory.join("state.sqlite")).unwrap();
    let notify = tokio::sync::Notify::new();
    let ctx = aws_mock::Context::from_request(
        &axum::http::HeaderMap::new(),
        &"/".parse().unwrap(),
        "http://127.0.0.1:4566",
    );
    let call = |action: &'static str, input: Value| {
        let store = &store;
        let notify = &notify;
        let ctx = &ctx;
        async move {
            aws_mock::sqs::handle(store, notify, ctx, action, input)
                .await
                .unwrap()
        }
    };
    let dead = call("CreateQueue", json!({"QueueName":"dead"})).await["QueueUrl"].clone();
    let dead_arn = call(
        "GetQueueAttributes",
        json!({"QueueUrl":dead,"AttributeNames":["QueueArn"]}),
    )
    .await["Attributes"]["QueueArn"]
        .clone();
    let source = call("CreateQueue", json!({"QueueName":"source","Attributes":{
        "VisibilityTimeout":"0", "RedrivePolicy":json!({"deadLetterTargetArn":dead_arn,"maxReceiveCount":1}).to_string()
    }})).await["QueueUrl"].clone();
    call(
        "SendMessage",
        json!({"QueueUrl":source,"MessageBody":"retry locally"}),
    )
    .await;
    assert_eq!(
        call("ReceiveMessage", json!({"QueueUrl":source})).await["Messages"][0]["Body"],
        "retry locally"
    );
    assert!(call("ReceiveMessage", json!({"QueueUrl":source})).await["Messages"].is_null());
    call("StartMessageMoveTask", json!({"SourceArn":dead_arn})).await;
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    assert_eq!(
        call("ListMessageMoveTasks", json!({"SourceArn":dead_arn})).await["Results"][0]["ApproximateNumberOfMessagesMoved"],
        1
    );
    assert_eq!(
        call("ReceiveMessage", json!({"QueueUrl":source})).await["Messages"][0]["Body"],
        "retry locally"
    );
    drop(store);
    std::fs::remove_dir_all(directory).unwrap();
}
