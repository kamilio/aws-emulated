#![cfg(all(feature = "pipes", feature = "sqs"))]
use serde_json::{Value, json};
async fn rpc(client: &reqwest::Client, endpoint: &str, target: &str, input: Value) -> Value {
    client
        .post(endpoint)
        .header("x-amz-target", target)
        .header("content-type", "application/x-amz-json-1.0")
        .json(&input)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap()
}
#[tokio::test]
async fn embedded_pipes_use_independent_queues_and_release_their_store() {
    let root = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("pipes-router-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&root).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sqs = format!("http://{}", listener.local_addr().unwrap());
    let router = aws_mock::sqs::router(root.join("sqs.sqlite"), &sqs).unwrap();
    let source = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let publication = root.join("endpoints.json");
    std::fs::write(&publication, json!({"services":{"sqs":sqs}}).to_string()).unwrap();
    #[cfg(feature = "logs")]
    let (logs, logs_server) = {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let router = aws_mock::logs::router(root.join("logs.sqlite")).unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        std::fs::write(
            &publication,
            json!({"services":{"sqs":sqs,"logs":endpoint}}).to_string(),
        )
        .unwrap();
        (endpoint, server)
    };

    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let from = rpc(
        &client,
        &sqs,
        "AmazonSQS.CreateQueue",
        json!({"QueueName":"source"}),
    )
    .await["QueueUrl"]
        .clone();
    let to = rpc(
        &client,
        &sqs,
        "AmazonSQS.CreateQueue",
        json!({"QueueName":"target"}),
    )
    .await["QueueUrl"]
        .clone();
    let database = root.join("pipes.sqlite");
    for restart in [false, true] {
        let router = aws_mock::pipes::router(
            &database,
            aws_mock::discovery::Discovery::new(&publication).unwrap(),
        )
        .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        if !restart {
            let response=client.post(format!("{endpoint}/v1/pipes/embedded")).header("authorization","AWS4-HMAC-SHA256 Credential=test/20261203/us-east-1/pipes/aws4_request, SignedHeaders=host, Signature=local").json(&json!({"Source":"arn:aws:sqs:us-east-1:000000000000:source","Target":"arn:aws:sqs:us-east-1:000000000000:target","RoleArn":"arn:aws:iam::000000000000:role/pipes","TargetParameters":{"InputTemplate":"<$.body>"}})).send().await.unwrap();
            assert!(
                response.status().is_success(),
                "{}",
                response.text().await.unwrap()
            );
        }
        rpc(
            &client,
            &sqs,
            "AmazonSQS.SendMessage",
            json!({"QueueUrl":from,"MessageBody":format!("restart-{restart}")}),
        )
        .await;
        let mut received = false;
        for _ in 0..100 {
            let result = rpc(
                &client,
                &sqs,
                "AmazonSQS.ReceiveMessage",
                json!({"QueueUrl":to}),
            )
            .await;
            if let Some(message) = result["Messages"].as_array().and_then(|v| v.first()) {
                assert_eq!(message["Body"], format!("restart-{restart}"));
                rpc(
                    &client,
                    &sqs,
                    "AmazonSQS.DeleteMessage",
                    json!({"QueueUrl":to,"ReceiptHandle":message["ReceiptHandle"]}),
                )
                .await;
                received = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        }
        assert!(received, "embedded pipe did not deliver");
        #[cfg(feature = "logs")]
        {
            let mut completed = false;
            for _ in 0..100 {
                let response = client
                    .post(&logs)
                    .header("x-amz-target", "Logs_20140328.FilterLogEvents")
                    .json(&json!({"logGroupName":"/aws/vendedlogs/pipes/embedded"}))
                    .send()
                    .await
                    .unwrap();
                if response.status().is_success() {
                    let document: Value = response.json().await.unwrap();
                    let count = document["events"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .filter(|event| {
                            serde_json::from_str::<Value>(event["message"].as_str().unwrap())
                                .unwrap()["messageType"]
                                == "ExecutionSucceeded"
                        })
                        .count();
                    if count >= if restart { 2 } else { 1 } {
                        completed = true;
                        break;
                    }
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            assert!(completed, "embedded Pipes log worker did not deliver");
        }

        server.abort();
        let _ = server.await;
        let mut released = false;
        for _ in 0..100 {
            if let Ok(store) = aws_mock::Store::open(&database) {
                drop(store);
                released = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(released, "Pipes worker retained the store");
    }
    #[cfg(feature = "logs")]
    {
        logs_server.abort();
        let _ = logs_server.await;
    }
    source.abort();
    let _ = source.await;
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn dropping_router_cancels_a_pending_target_and_releases_state() {
    let root = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("pipes-cancel-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&root).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sqs = format!("http://{}", listener.local_addr().unwrap());
    let router = aws_mock::sqs::router(root.join("sqs.sqlite"), &sqs).unwrap();
    let source = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let (sender, mut called) = tokio::sync::mpsc::unbounded_channel();
    let peer = axum::Router::new().fallback(move || {
        let sender = sender.clone();
        async move {
            sender.send(()).unwrap();
            std::future::pending::<axum::Json<Value>>().await
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let lambda = format!("http://{}", listener.local_addr().unwrap());
    let target = tokio::spawn(async move { axum::serve(listener, peer).await.unwrap() });
    let publication = root.join("endpoints.json");
    std::fs::write(
        &publication,
        json!({"services":{"sqs":sqs,"lambda":lambda}}).to_string(),
    )
    .unwrap();
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let from = rpc(
        &client,
        &sqs,
        "AmazonSQS.CreateQueue",
        json!({"QueueName":"source"}),
    )
    .await["QueueUrl"]
        .clone();
    let database = root.join("pipes.sqlite");
    let router = aws_mock::pipes::router(
        &database,
        aws_mock::discovery::Discovery::new(&publication).unwrap(),
    )
    .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    client.post(format!("{endpoint}/v1/pipes/blocked")).header("authorization", "AWS4-HMAC-SHA256 Credential=test/20261203/us-east-1/pipes/aws4_request, SignedHeaders=host, Signature=local")
        .json(&json!({"Source":"arn:aws:sqs:us-east-1:000000000000:source","Target":"arn:aws:lambda:us-east-1:000000000000:function:blocked","RoleArn":"arn:aws:iam::000000000000:role/pipes"}))
        .send().await.unwrap().error_for_status().unwrap();
    rpc(
        &client,
        &sqs,
        "AmazonSQS.SendMessage",
        json!({"QueueUrl":from,"MessageBody":"kept in source"}),
    )
    .await;
    tokio::time::timeout(std::time::Duration::from_secs(5), called.recv())
        .await
        .unwrap()
        .unwrap();
    server.abort();
    let _ = server.await;
    let mut released = false;
    for _ in 0..100 {
        if let Ok(store) = aws_mock::Store::open(&database) {
            drop(store);
            released = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        released,
        "a pending invocation retained the dropped router's database"
    );
    let attributes = rpc(
        &client,
        &sqs,
        "AmazonSQS.GetQueueAttributes",
        json!({"QueueUrl":from,"AttributeNames":["ApproximateNumberOfMessagesNotVisible"]}),
    )
    .await;
    assert_eq!(
        attributes["Attributes"]["ApproximateNumberOfMessagesNotVisible"],
        "1"
    );
    target.abort();
    let _ = target.await;
    source.abort();
    let _ = source.await;
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    std::fs::remove_dir_all(root).unwrap();
}
