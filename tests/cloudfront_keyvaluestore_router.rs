#![cfg(feature = "cloudfrontkeyvaluestore")]
use aws_mock::{Context, Store, cloudfrontkeyvaluestore as kvs};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn request(
    address: std::net::SocketAddr,
    method: &str,
    path: &str,
    etag: &str,
    body: &str,
) -> String {
    let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
    let bytes = format!(
        "{method} {path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nContent-Type: application/json\r\nIf-Match: {etag}\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    socket.write_all(bytes.as_bytes()).await.unwrap();
    let mut response = String::new();
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        socket.read_to_string(&mut response),
    )
    .await
    .unwrap()
    .unwrap();
    response
}

#[tokio::test]
async fn standalone_library_owns_catalog_and_persists_http_data() {
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("kvs-router-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let path = directory.join("state.sqlite");
    let ctx = Context {
        account: "000000000000".into(),
        region: "us-east-1".into(),
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    let store = Store::open(&path).unwrap();
    let owner = kvs::catalog(&store).unwrap();
    let created =
        kvs::control(&store, &ctx, &owner, "Create", &json!({"Name":"embedded"})).unwrap();
    let arn = created["Document"]["ARN"].as_str().unwrap();
    let initial = kvs::handle(
        &store,
        &ctx,
        "DescribeKeyValueStore",
        &json!({"KvsARN":arn}),
    )
    .unwrap();
    let encoded = percent_encoding::utf8_percent_encode(arn, percent_encoding::NON_ALPHANUMERIC);
    let url = format!("/key-value-stores/{encoded}/keys/path%2Fembedded");
    drop(store);
    for restart in [false, true] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let router = kvs::router(&path).unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        if !restart {
            let response = request(
                address,
                "PUT",
                &url,
                initial["ETag"].as_str().unwrap(),
                r#"{"Value":"embedded Rust"}"#,
            )
            .await;
            assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        }
        let response = request(address, "GET", &url, "", "").await;
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        let body: Value = serde_json::from_str(response.split_once("\r\n\r\n").unwrap().1).unwrap();
        assert_eq!(body["Key"], "path/embedded");
        assert_eq!(body["Value"], "embedded Rust");
        server.abort();
        let _ = server.await;
    }
    let store = Store::open(&path).unwrap();
    assert_eq!(kvs::catalog(&store).unwrap(), owner);
    let doc = kvs::control(
        &store,
        &ctx,
        &owner,
        "Describe",
        &json!({"Name":"embedded"}),
    )
    .unwrap();
    assert_eq!(doc["ETag"], created["ETag"]);
    kvs::control(
        &store,
        &ctx,
        &owner,
        "Delete",
        &json!({"Name":"embedded","IfMatch":doc["ETag"]}),
    )
    .unwrap();
    assert_eq!(
        kvs::handle(
            &store,
            &ctx,
            "GetKey",
            &json!({"KvsARN":arn,"Key":"path/embedded"})
        )
        .unwrap_err()
        .code,
        "ResourceNotFoundException"
    );
    drop(store);
    std::fs::remove_dir_all(directory).unwrap();
}
