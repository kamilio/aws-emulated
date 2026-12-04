#![cfg(feature = "s3")]
use aws_mock::{Context, Store, s3};
use axum::{
    body::{Bytes, to_bytes},
    http::{HeaderMap, Method},
};

#[tokio::test]
async fn embedded_archive_restoration_preserves_data_and_expiry_on_restart() {
    let root = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("s3-storage-{}", uuid::Uuid::new_v4()));
    let path = root.join("state.sqlite");
    let ctx = Context {
        account: "111122223333".into(),
        region: "us-east-1".into(),
        endpoint: "http://localhost".into(),
        identity: None,
        access_key: String::new(),
    };
    let store = Store::open(&path).unwrap();
    for (method, uri, class, body, status) in [
        (Method::PUT, "/archive-bucket", "", "", 200),
        (
            Method::PUT,
            "/archive-bucket/data",
            "GLACIER",
            "archived data",
            200,
        ),
        (Method::GET, "/archive-bucket/data", "", "", 403),
        (Method::HEAD, "/archive-bucket/data", "", "", 200),
        (
            Method::POST,
            "/archive-bucket/data?restore",
            "",
            "<RestoreRequest><Days>1</Days></RestoreRequest>",
            202,
        ),
        (Method::GET, "/archive-bucket/data", "", "", 200),
    ] {
        let mut headers = HeaderMap::new();
        if !class.is_empty() {
            headers.insert("x-amz-storage-class", class.parse().unwrap());
        }
        let response = s3::handle(
            &store,
            &ctx,
            &method,
            &uri.parse().unwrap(),
            &headers,
            Bytes::from(body),
        );
        assert_eq!(response.status(), status);
        if method == Method::GET && status == 200 {
            assert!(
                response.headers()["x-amz-restore"]
                    .to_str()
                    .unwrap()
                    .contains("ongoing-request=\"false\"")
            );
            assert_eq!(
                to_bytes(response.into_body(), 1024).await.unwrap(),
                "archived data"
            );
        }
    }
    drop(store);
    let store = Store::open(&path).unwrap();
    let response = s3::handle(
        &store,
        &ctx,
        &Method::GET,
        &"/archive-bucket/data".parse().unwrap(),
        &HeaderMap::new(),
        Bytes::new(),
    );
    assert_eq!(response.status(), 200);
    assert_eq!(
        to_bytes(response.into_body(), 1024).await.unwrap(),
        "archived data"
    );
    store
        .lock()
        .unwrap()
        .execute("UPDATE s3_objects SET restored_until=0", [])
        .unwrap();
    let response = s3::handle(
        &store,
        &ctx,
        &Method::GET,
        &"/archive-bucket/data".parse().unwrap(),
        &HeaderMap::new(),
        Bytes::new(),
    );
    assert_eq!(response.status(), 403);
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}
