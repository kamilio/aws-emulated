#![cfg(feature = "cognito")]

use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn request(
    address: std::net::SocketAddr,
    action: &str,
    input: Value,
    account: &str,
) -> (u16, Value) {
    let body = input.to_string();
    let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
    socket.write_all(format!("POST / HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nAuthorization: AWS4-HMAC-SHA256 Credential={account}/20261126/us-east-1/cognito-idp/aws4_request, SignedHeaders=host, Signature=local\r\nX-Amz-Target: AWSCognitoIdentityProviderService.{action}\r\nContent-Type: application/x-amz-json-1.1\r\nContent-Length: {}\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
    let mut bytes = Vec::new();
    socket.read_to_end(&mut bytes).await.unwrap();
    let response = String::from_utf8(bytes).unwrap();
    let (headers, body) = response.split_once("\r\n\r\n").unwrap();
    assert!(headers.contains("application/x-amz-json-1.1"));
    (
        headers.split_whitespace().nth(1).unwrap().parse().unwrap(),
        serde_json::from_str(body).unwrap(),
    )
}

#[tokio::test]
async fn embedded_cognito_api_persists_without_other_services() {
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("cognito-router-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let mut pool_id = String::new();
    for restart in [false, true] {
        let router = aws_mock::cognito::router(directory.join("state.sqlite")).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        if !restart {
            let (status, body) = request(
                address,
                "CreateUserPool",
                json!({"PoolName":"embedded"}),
                "123456789012",
            )
            .await;
            assert_eq!(status, 200);
            pool_id = body["UserPool"]["Id"].as_str().unwrap().to_owned();
        }
        let (status, body) = request(
            address,
            "DescribeUserPool",
            json!({"UserPoolId":pool_id}),
            "123456789012",
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(body["UserPool"]["Name"], "embedded");
        let (status, _) = request(
            address,
            "DescribeUserPool",
            json!({"UserPoolId":pool_id}),
            "999999999999",
        )
        .await;
        assert_eq!(status, 400);
        let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
        socket.write_all(format!("GET /_aws/cognito/{pool_id}/.well-known/openid-configuration HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n").as_bytes()).await.unwrap();
        let mut bytes = Vec::new();
        socket.read_to_end(&mut bytes).await.unwrap();
        let response = String::from_utf8(bytes).unwrap();
        let (headers, body) = response.split_once("\r\n\r\n").unwrap();
        assert!(headers.starts_with("HTTP/1.1 200"));
        let metadata: Value = serde_json::from_str(body).unwrap();
        assert_eq!(
            metadata["issuer"],
            format!("https://cognito-idp.us-east-1.amazonaws.com/{pool_id}")
        );
        assert_eq!(
            metadata["authorization_endpoint"],
            format!("http://{address}/_aws/cognito/{pool_id}/oauth2/authorize")
        );
        assert_eq!(
            metadata["token_endpoint"],
            format!("http://{address}/_aws/cognito/{pool_id}/oauth2/token")
        );
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
    }
    std::fs::remove_dir_all(directory).unwrap();
}
