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

#[cfg(feature = "ses")]
#[tokio::test]
async fn embedded_signup_links_and_browser_requests_use_the_local_endpoint() {
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("cognito-link-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let database = directory.join("state.sqlite");
    let router = aws_mock::cognito::router(&database).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let (status, pool) = request(address, "CreateUserPool", json!({"PoolName":"embedded-link","AutoVerifiedAttributes":["email"],"VerificationMessageTemplate":{"DefaultEmailOption":"CONFIRM_WITH_LINK"}}), "123456789012").await;
    assert_eq!(status, 200);
    let (status, client) = request(
        address,
        "CreateUserPoolClient",
        json!({"UserPoolId":pool["UserPool"]["Id"],"ClientName":"browser"}),
        "123456789012",
    )
    .await;
    assert_eq!(status, 200);
    let input = json!({"ClientId":client["UserPoolClient"]["ClientId"],"Username":"developer","Password":"Local-Password-123!","UserAttributes":[{"Name":"email","Value":"developer@example.test"}]}).to_string();
    let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
    socket.write_all(format!("POST / HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nOrigin: http://localhost:3000\r\nX-Amz-Target: AWSCognitoIdentityProviderService.SignUp\r\nContent-Type: application/x-amz-json-1.1\r\nContent-Length: {}\r\n\r\n{input}",input.len()).as_bytes()).await.unwrap();
    let mut response = String::new();
    socket.read_to_string(&mut response).await.unwrap();
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert!(response.contains("access-control-allow-origin: *"));
    let db = rusqlite::Connection::open(&database).unwrap();
    let document: String = db
        .query_row("SELECT document FROM ses_messages", [], |r| r.get(0))
        .unwrap();
    let mail: Value = serde_json::from_str(&document).unwrap();
    let link = mail["Body"]["text_part"]
        .as_str()
        .unwrap()
        .strip_prefix("Confirm your email address: ")
        .unwrap();
    assert!(
        link.starts_with(&format!("http://{address}/_aws/cognito/")),
        "{link}"
    );
    let path = link.strip_prefix(&format!("http://{address}")).unwrap();
    let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
    socket
        .write_all(
            format!("GET {path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await
        .unwrap();
    let mut response = String::new();
    socket.read_to_string(&mut response).await.unwrap();
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    let (status, user) = request(
        address,
        "AdminGetUser",
        json!({"UserPoolId":pool["UserPool"]["Id"],"Username":"developer"}),
        "123456789012",
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(user["UserStatus"], "CONFIRMED");
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    drop(db);
    std::fs::remove_dir_all(directory).unwrap();
}
