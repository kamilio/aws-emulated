#![cfg(feature = "kms")]

use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn request(address: std::net::SocketAddr, action: &str, input: Value) -> Value {
    let body = input.to_string();
    let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
    socket.write_all(format!("POST / HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nX-Amz-Target: TrentService.{action}\r\nContent-Type: application/x-amz-json-1.1\r\nContent-Length: {}\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
    let mut response = String::new();
    socket.read_to_string(&mut response).await.unwrap();
    let (headers, body) = response.split_once("\r\n\r\n").unwrap();
    assert!(headers.starts_with("HTTP/1.1 200"), "{response}");
    serde_json::from_str(body).unwrap()
}

#[tokio::test(flavor = "current_thread")]
async fn rsa_creation_keeps_embedded_requests_responsive_and_commits_complete_keys() {
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("kms-router-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let database = directory.join("state.sqlite");
    let router = aws_mock::kms::router(&database).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let existing = request(address, "CreateKey", json!({})).await["KeyMetadata"]["KeyId"].clone();
    let generation = tokio::spawn(request(
        address,
        "CreateKey",
        json!({"KeySpec":"RSA_4096","KeyUsage":"ENCRYPT_DECRYPT"}),
    ));
    let start = std::time::Instant::now();
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    let during = request(address, "ListKeys", json!({})).await;
    let latency = start.elapsed();
    let completed = generation.await.unwrap();
    let final_keys = request(address, "ListKeys", json!({})).await;
    let public = request(
        address,
        "GetPublicKey",
        json!({"KeyId":completed["KeyMetadata"]["KeyId"]}),
    )
    .await;
    server.abort();
    assert!(server.await.unwrap_err().is_cancelled());
    let store = aws_mock::Store::open(&database).unwrap();
    let ctx = aws_mock::Context::from_request(&Default::default(), &"/".parse().unwrap(), "");
    let restored = aws_mock::kms::handle(
        &store,
        &ctx,
        "DescribeKey",
        &json!({"KeyId":completed["KeyMetadata"]["KeyId"]}),
    )
    .unwrap();
    drop(store);
    std::fs::remove_dir_all(directory).unwrap();
    assert!(
        latency < std::time::Duration::from_secs(2),
        "unrelated request blocked for {latency:?}"
    );
    assert_eq!(
        during["Keys"].as_array().unwrap().len(),
        1,
        "unfinished key appeared in ListKeys"
    );
    assert_eq!(during["Keys"][0]["KeyId"], existing);
    assert_eq!(final_keys["Keys"].as_array().unwrap().len(), 2);
    assert_eq!(restored["KeyMetadata"], completed["KeyMetadata"]);
    assert_eq!(public["KeySpec"], "RSA_4096");
}
