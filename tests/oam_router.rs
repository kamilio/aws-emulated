#![cfg(feature = "oam")]
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn request(
    address: std::net::SocketAddr,
    operation: &str,
    input: Value,
    account: &str,
) -> (u16, Value) {
    let body = input.to_string();
    let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
    socket.write_all(format!("POST /{operation} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nAuthorization: AWS4-HMAC-SHA256 Credential={account}/20261201/us-east-1/oam/aws4_request, SignedHeaders=host, Signature=local\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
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
async fn embedded_oam_preserves_cross_account_links_and_ownership() {
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("oam-router-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let database = directory.join("state.sqlite");
    let mut sink = Value::Null;
    let mut link = Value::Null;
    for restart in [false, true] {
        let router = aws_mock::oam::router(&database).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        if !restart {
            let (status, created) = request(
                address,
                "CreateSink",
                json!({"Name":"embedded"}),
                "111111111111",
            )
            .await;
            assert_eq!(status, 200);
            sink = created["Arn"].clone();
            let policy = json!({"Statement":[{"Effect":"Allow","Principal":{"AWS":"222222222222"},"Action":["oam:CreateLink","oam:UpdateLink"],"Resource":sink}]}).to_string();
            assert_eq!(
                request(
                    address,
                    "PutSinkPolicy",
                    json!({"SinkIdentifier":sink,"Policy":policy}),
                    "111111111111"
                )
                .await
                .0,
                200
            );
            let (status, created) = request(address, "CreateLink", json!({"SinkIdentifier":sink,"LabelTemplate":"$AccountName","ResourceTypes":["AWS::Logs::LogGroup"]}), "222222222222").await;
            assert_eq!(status, 200);
            link = created["Arn"].clone();
        }
        let (status, body) = request(
            address,
            "GetLink",
            json!({"Identifier":link}),
            "222222222222",
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(body["SinkArn"], sink);
        assert_eq!(body["Label"], "222222222222");
        let (status, body) = request(
            address,
            "GetLink",
            json!({"Identifier":link}),
            "111111111111",
        )
        .await;
        assert_eq!(status, 404);
        assert_eq!(body["__type"], "ResourceNotFoundException");
        assert_eq!(
            request(
                address,
                "DeleteSink",
                json!({"Identifier":sink}),
                "111111111111"
            )
            .await
            .0,
            409
        );
        let (_, body) = request(
            address,
            "ListAttachedLinks",
            json!({"SinkIdentifier":sink}),
            "111111111111",
        )
        .await;
        assert_eq!(body["Items"][0]["LinkArn"], link);
        if restart {
            assert_eq!(
                request(
                    address,
                    "DeleteLink",
                    json!({"Identifier":link}),
                    "222222222222"
                )
                .await
                .0,
                200
            );
            assert_eq!(
                request(
                    address,
                    "DeleteSink",
                    json!({"Identifier":sink}),
                    "111111111111"
                )
                .await
                .0,
                200
            );
        }
        server.abort();
        assert!(server.await.unwrap_err().is_cancelled());
    }
    std::fs::remove_dir_all(directory).unwrap();
}
