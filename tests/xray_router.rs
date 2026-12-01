#![cfg(feature = "xray")]
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
async fn request(
    address: std::net::SocketAddr,
    path: &str,
    input: Value,
    account: &str,
) -> (u16, Value) {
    let body = input.to_string();
    let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
    socket.write_all(format!("POST /{path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nAuthorization: AWS4-HMAC-SHA256 Credential={account}/20261201/us-east-1/xray/aws4_request, SignedHeaders=host, Signature=local\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
    let mut response = String::new();
    socket.read_to_string(&mut response).await.unwrap();
    let (headers, body) = response.split_once("\r\n\r\n").unwrap();
    assert!(headers.contains("x-amzn-requestid"));
    (
        headers.split_whitespace().nth(1).unwrap().parse().unwrap(),
        serde_json::from_str(body).unwrap(),
    )
}
#[tokio::test]
async fn embedded_xray_keeps_documents_and_account_scope_across_restart() {
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("xray-router-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let database = directory.join("state.sqlite");
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs_f64();
    let trace = "1-12345678-0123456789abcdef01234567";
    let document=json!({"trace_id":trace,"id":"0123456789abcdef","name":"embedded","start_time":now,"end_time":now+1.0}).to_string();
    for restart in [false, true] {
        let router = aws_mock::xray::router(&database).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        if !restart {
            let (status, body) = request(
                address,
                "TraceSegments",
                json!({"TraceSegmentDocuments":[document]}),
                "123456789012",
            )
            .await;
            assert_eq!(status, 200);
            assert_eq!(body["UnprocessedTraceSegments"], json!([]));
        }
        let (status, body) = request(
            address,
            "Traces",
            json!({"TraceIds":[trace]}),
            "123456789012",
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(body["Traces"][0]["Segments"][0]["Document"], document);
        let (_, other) = request(
            address,
            "Traces",
            json!({"TraceIds":[trace]}),
            "999999999999",
        )
        .await;
        assert_eq!(other["Traces"], json!([]));
        server.abort();
        assert!(server.await.unwrap_err().is_cancelled());
    }
    std::fs::remove_dir_all(directory).unwrap();
}
