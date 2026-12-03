#![cfg(feature = "appconfig")]
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn request(
    address: std::net::SocketAddr,
    method: &str,
    path: &str,
    body: Value,
) -> (u16, Value) {
    let body = body.to_string();
    let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
    stream.write_all(format!("{method} {path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nAuthorization: AWS4-HMAC-SHA256 Credential=test/20261203/us-east-1/appconfig/aws4_request, SignedHeaders=host, Signature=local\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    let (headers, body) = response.split_once("\r\n\r\n").unwrap();
    assert!(headers.contains("x-amzn-requestid"));
    (
        headers.split_whitespace().nth(1).unwrap().parse().unwrap(),
        serde_json::from_str(body).unwrap(),
    )
}
#[tokio::test]
async fn embedded_appconfig_persists_scoped_resources_without_other_modules() {
    let root = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("appconfig-router-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&root).unwrap();
    let mut application = String::new();
    for restart in [false, true] {
        let router = aws_mock::appconfig::router(root.join("state.sqlite")).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        if !restart {
            let (status, value) =
                request(address, "POST", "/applications", json!({"Name":"embedded"})).await;
            assert_eq!(status, 201);
            application = value["Id"].as_str().unwrap().to_owned();
            let (status, _) = request(
                address,
                "POST",
                &format!("/applications/{application}/environments"),
                json!({"Name":"bad","Monitors":[{"AlarmArn":"alarm","AlarmRoleArn":"wrong"}]}),
            )
            .await;
            assert_eq!(status, 400);
        }
        let (status, value) = request(address, "GET", "/applications", json!({})).await;
        assert_eq!(status, 200);
        assert_eq!(
            value["Items"],
            json!([{"Id":application,"Name":"embedded"}])
        );
        let (_, value) = request(
            address,
            "GET",
            &format!("/applications/{application}/environments"),
            json!({}),
        )
        .await;
        assert_eq!(value["Items"], json!([]));
        server.abort();
        assert!(server.await.unwrap_err().is_cancelled());
    }
    std::fs::remove_dir_all(root).unwrap();
}
