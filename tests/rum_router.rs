#![cfg(feature = "rum")]
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn request(
    address: std::net::SocketAddr,
    method: &str,
    path: &str,
    input: Value,
    account: &str,
) -> (u16, Value) {
    let body = input.to_string();
    let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
    socket.write_all(format!("{method} /{path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nAuthorization: AWS4-HMAC-SHA256 Credential={account}/20261204/us-east-1/rum/aws4_request, SignedHeaders=host, Signature=local\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
    let mut response = String::new();
    socket.read_to_string(&mut response).await.unwrap();
    let (headers, body) = response.split_once("\r\n\r\n").unwrap();
    assert!(headers.contains("x-amzn-requestid"));
    (
        headers.split_whitespace().nth(1).unwrap().parse().unwrap(),
        if body.is_empty() {
            Value::Null
        } else {
            serde_json::from_str(body).unwrap()
        },
    )
}

#[tokio::test]
async fn embedded_rum_preserves_configuration_and_account_scope() {
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("rum-router-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let database = directory.join("state.sqlite");
    let mut id = Value::Null;
    for restart in [false, true] {
        let router = aws_mock::rum::router(&database).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        if !restart {
            let (status,created)=request(address,"POST","appmonitor",json!({"Name":"embedded","Domain":"localhost","AppMonitorConfiguration":{"AllowCookies":true,"SessionSampleRate":0.5}}),"111111111111").await;
            assert_eq!(status, 200);
            id = created["Id"].clone();
            let (status, body) = request(
                address,
                "PATCH",
                "appmonitor/embedded",
                json!({"AppMonitorConfiguration":{"EnableXRay":true}}),
                "111111111111",
            )
            .await;
            assert_eq!(status, 200);
            assert!(body.is_null());
        }
        let (status, body) = request(
            address,
            "GET",
            "appmonitor/embedded",
            json!({}),
            "111111111111",
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(body["AppMonitor"]["Id"], id);
        assert_eq!(
            body["AppMonitor"]["AppMonitorConfiguration"],
            json!({"AllowCookies":true,"SessionSampleRate":0.5,"EnableXRay":true})
        );
        let (status, body) = request(
            address,
            "GET",
            "appmonitor/embedded",
            json!({}),
            "222222222222",
        )
        .await;
        assert_eq!(status, 404);
        assert_eq!(body["resourceName"], "embedded");
        assert_eq!(body["resourceType"], "AppMonitor");
        if restart {
            let (status, body) = request(
                address,
                "DELETE",
                "appmonitor/embedded",
                json!({}),
                "111111111111",
            )
            .await;
            assert_eq!(status, 200);
            assert!(body.is_null());
        }
        server.abort();
        assert!(server.await.unwrap_err().is_cancelled());
    }
    std::fs::remove_dir_all(directory).unwrap();
}
