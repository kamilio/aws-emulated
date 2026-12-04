#![cfg(feature = "s3")]
use aws_mock::{Context, Store};
use axum::{
    body::{Bytes, to_bytes},
    http::{HeaderMap, Method},
};

#[tokio::test]
async fn embedded_bucket_and_object_acls_survive_restart_without_other_services() {
    let root = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("s3-acl-{}", uuid::Uuid::new_v4()));
    let database = root.join("state.sqlite");
    let ctx = Context {
        account: "111122223333".into(),
        region: "us-east-1".into(),
        endpoint: "http://localhost".into(),
        identity: None,
        access_key: String::new(),
    };
    for restart in [false, true] {
        let store = Store::open(&database).unwrap();
        if !restart {
            let mut headers = HeaderMap::new();
            headers.insert(
                "x-amz-object-ownership",
                "BucketOwnerPreferred".parse().unwrap(),
            );
            let response = aws_mock::s3::handle(
                &store,
                &ctx,
                &Method::PUT,
                &"/embedded-acl".parse().unwrap(),
                &headers,
                Bytes::new(),
            );
            assert_eq!(response.status(), 200);
            headers.clear();
            headers.insert(
                "x-amz-grant-full-control",
                "id=\"delivery-account\"".parse().unwrap(),
            );
            for (path, body) in [
                ("/embedded-acl?acl", Bytes::new()),
                ("/embedded-acl/object", Bytes::from_static(b"embedded data")),
            ] {
                let response = aws_mock::s3::handle(
                    &store,
                    &ctx,
                    &Method::PUT,
                    &path.parse().unwrap(),
                    &headers,
                    body,
                );
                assert_eq!(response.status(), 200);
            }
        }
        for path in ["/embedded-acl?acl", "/embedded-acl/object?acl"] {
            let response = aws_mock::s3::handle(
                &store,
                &ctx,
                &Method::GET,
                &path.parse().unwrap(),
                &HeaderMap::new(),
                Bytes::new(),
            );
            assert_eq!(response.status(), 200);
            let body = to_bytes(response.into_body(), 16384).await.unwrap();
            let xml = roxmltree::Document::parse(std::str::from_utf8(&body).unwrap()).unwrap();
            let ids: Vec<_> = xml
                .descendants()
                .filter(|node| node.has_tag_name("Grantee"))
                .map(|node| {
                    node.children()
                        .find(|child| child.has_tag_name("ID"))
                        .unwrap()
                        .text()
                        .unwrap()
                })
                .collect();
            assert_eq!(ids, ["111122223333", "delivery-account"]);
        }
    }
    std::fs::remove_dir_all(root).unwrap();
}
