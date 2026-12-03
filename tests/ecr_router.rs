#![cfg(feature = "ecr")]

use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[tokio::test]
async fn embedded_router_serves_api_and_registry() {
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("ecr-router-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let endpoint = format!("http://{address}");
    let router = aws_mock::ecr::router(directory.join("state.sqlite"), &endpoint).unwrap();
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    async fn request(address: std::net::SocketAddr, request: String) -> (u16, serde_json::Value) {
        let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
        socket.write_all(request.as_bytes()).await.unwrap();
        let mut bytes = Vec::new();
        socket.read_to_end(&mut bytes).await.unwrap();
        let text = String::from_utf8(bytes).unwrap();
        let (headers, body) = text.split_once("\r\n\r\n").unwrap();
        let status = headers.split_whitespace().nth(1).unwrap().parse().unwrap();
        (status, serde_json::from_str(body).unwrap())
    }
    let body = r#"{"repositoryName":"embedded"}"#;
    let (status, document) = request(address, format!("POST / HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nX-Amz-Target: AmazonEC2ContainerRegistry_V20150921.CreateRepository\r\nContent-Length: {}\r\n\r\n{body}", body.len())).await;
    assert_eq!(status, 200);
    assert_eq!(
        document["repository"]["repositoryUri"],
        format!("{address}/000000000000/us-east-1/embedded")
    );
    let (status, token) = request(address, format!("POST / HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nX-Amz-Target: AmazonEC2ContainerRegistry_V20150921.GetAuthorizationToken\r\nContent-Length: 2\r\n\r\n{{}}")).await;
    assert_eq!(status, 200);
    assert_eq!(token["authorizationData"][0]["proxyEndpoint"], endpoint);
    let token = token["authorizationData"][0]["authorizationToken"]
        .as_str()
        .unwrap();
    let (status, catalog) = request(address, format!("GET /v2/_catalog HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nAuthorization: Basic {token}\r\n\r\n")).await;
    assert_eq!(status, 200);
    assert_eq!(
        catalog["repositories"],
        serde_json::json!(["000000000000/us-east-1/embedded"])
    );
    let body = serde_json::json!({"ImageUri":format!("{address}/000000000000/us-east-1/embedded:missing"),"Architecture":"amd64"}).to_string();
    let (status, missing) = request(address, format!("POST / HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nX-Amz-Target: AwsEmulatedEcr.ResolveImage\r\nContent-Length: {}\r\n\r\n{body}", body.len())).await;
    assert_eq!(status, 400);
    assert_eq!(missing["__type"], "ImageNotFoundException");
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    std::fs::remove_dir_all(directory).unwrap();
}
