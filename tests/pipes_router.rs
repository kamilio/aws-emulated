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
    source.abort();
    let _ = source.await;
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    std::fs::remove_dir_all(root).unwrap();
}
