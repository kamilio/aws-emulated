#![cfg(feature = "aps")]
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
    socket.write_all(format!("{method} /{path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nAuthorization: AWS4-HMAC-SHA256 Credential={account}/20261204/us-east-1/aps/aws4_request, SignedHeaders=host, Signature=local\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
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
async fn embedded_amp_preserves_receipts_and_namespace_scope() {
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("aps-router-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let database = directory.join("state.sqlite");
    let mut original = Value::Null;
    for restart in [false, true] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let endpoint = format!("http://{address}");
        let router = aws_mock::aps::router(&database, &endpoint).unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let (status, created) = request(
            address,
            "POST",
            "workspaces",
            json!({"alias":"initial","clientToken":"embedded"}),
            "111111111111",
        )
        .await;
        assert_eq!(status, 202);
        if restart {
            assert_eq!(created, original);
        } else {
            original = created.clone();
        }
        let id = created["workspaceId"].as_str().unwrap();
        let path = format!("workspaces/{id}");
        if !restart {
            assert_eq!(
                request(
                    address,
                    "POST",
                    &format!("{path}/rulegroupsnamespaces"),
                    json!({"name":"rules","data":"AAH/"}),
                    "111111111111"
                )
                .await
                .0,
                202
            );
            let (status, body) = request(
                address,
                "POST",
                &format!("{path}/alias"),
                json!({"alias":"updated"}),
                "111111111111",
            )
            .await;
            assert_eq!(status, 204);
            assert!(body.is_null());
        }
        let (status, body) = request(address, "GET", &path, json!({}), "111111111111").await;
        assert_eq!(status, 200);
        assert_eq!(body["workspace"]["alias"], "updated");
        assert_eq!(
            body["workspace"]["prometheusEndpoint"],
            format!("{endpoint}/{path}/")
        );
        assert_eq!(
            request(address, "GET", &path, json!({}), "222222222222")
                .await
                .0,
            404
        );
        let (_, body) = request(
            address,
            "GET",
            &format!("{path}/rulegroupsnamespaces/rules"),
            json!({}),
            "111111111111",
        )
        .await;
        assert_eq!(body["ruleGroupsNamespace"]["data"], "AAH/");
        if restart {
            let (status, body) = request(address, "DELETE", &path, json!({}), "111111111111").await;
            assert_eq!(status, 202);
            assert!(body.is_null());
            assert_eq!(
                request(
                    address,
                    "POST",
                    "workspaces",
                    json!({"alias":"initial","clientToken":"embedded"}),
                    "111111111111"
                )
                .await
                .1,
                original
            );
            assert_eq!(
                request(address, "GET", &path, json!({}), "111111111111")
                    .await
                    .0,
                404
            );
        }
        server.abort();
        assert!(server.await.unwrap_err().is_cancelled());
    }
    std::fs::remove_dir_all(directory).unwrap();
}
