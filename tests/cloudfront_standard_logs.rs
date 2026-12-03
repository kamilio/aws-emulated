#![cfg(all(feature = "cloudfront", feature = "s3"))]
use aws_mock::{Context, Store};
use axum::{
    body::{Body, Bytes, to_bytes},
    http::{HeaderMap, Method, Request},
};
use std::{io::Read, sync::Arc};

#[tokio::test]
async fn embedded_streaming_and_borrowed_interfaces_deliver_standard_logs() {
    let root = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("cloudfront-standard-{}", uuid::Uuid::new_v4()));
    let store = Arc::new(Store::open(&root.join("state.sqlite")).unwrap());
    let ctx = Context {
        account: "000000000000".into(),
        region: "us-east-1".into(),
        endpoint: "http://localhost".into(),
        identity: None,
        access_key: String::new(),
    };
    let mut headers = HeaderMap::new();
    headers.insert("x-amz-object-ownership", "ObjectWriter".parse().unwrap());
    assert_eq!(
        aws_mock::s3::handle(
            &store,
            &ctx,
            &Method::PUT,
            &"/embedded-logs".parse().unwrap(),
            &headers,
            Bytes::new()
        )
        .status(),
        200
    );
    let origin = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = origin.local_addr().unwrap().port();
    let origin = tokio::spawn(async move {
        axum::serve(origin, axum::Router::new().fallback(|| async { "payload" }))
            .await
            .unwrap()
    });
    let config = format!(
        "<DistributionConfig><CallerReference>embedded</CallerReference><Comment></Comment><Enabled>true</Enabled><Origins><Quantity>1</Quantity><Items><Origin><Id>app</Id><DomainName>127.0.0.1</DomainName><CustomOriginConfig><HTTPPort>{port}</HTTPPort><HTTPSPort>443</HTTPSPort><OriginProtocolPolicy>http-only</OriginProtocolPolicy></CustomOriginConfig></Origin></Items></Origins><DefaultCacheBehavior><TargetOriginId>app</TargetOriginId><ViewerProtocolPolicy>allow-all</ViewerProtocolPolicy></DefaultCacheBehavior><Logging><Enabled>true</Enabled><Bucket>embedded-logs.s3.amazonaws.com</Bucket><Prefix>logs/</Prefix><IncludeCookies>false</IncludeCookies></Logging></DistributionConfig>"
    );
    let response = aws_mock::cloudfront::handle(
        &store,
        &ctx,
        &Method::POST,
        &"/2020-05-31/distribution".parse().unwrap(),
        &HeaderMap::new(),
        Bytes::from(config),
    );
    assert_eq!(response.status(), 201);
    let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    let xml = roxmltree::Document::parse(std::str::from_utf8(&bytes).unwrap()).unwrap();
    let id = xml
        .root_element()
        .children()
        .find(|n| n.has_tag_name("Id"))
        .unwrap()
        .text()
        .unwrap();
    let uri = format!("/_cloudfront/{id}/borrowed?query=retained")
        .parse()
        .unwrap();
    let response = aws_mock::cloudfront::serve(
        &store,
        &Method::GET,
        &uri,
        &HeaderMap::new(),
        Bytes::new(),
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        to_bytes(response.into_body(), 100).await.unwrap(),
        "payload"
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let router = axum::Router::new().layer(axum::middleware::from_fn_with_state(
        store.clone(),
        aws_mock::cloudfront::middleware,
    ));
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let socket = tokio::net::TcpStream::connect(address).await.unwrap();
    let (mut sender, connection) =
        hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(socket))
            .await
            .unwrap();
    let connection = tokio::spawn(connection);
    let response = sender
        .send_request(
            Request::builder()
                .uri(format!("/_cloudfront/{id}/streamed"))
                .header("host", address.to_string())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        to_bytes(Body::new(response.into_body()), 100)
            .await
            .unwrap(),
        "payload"
    );
    aws_mock::cloudfront::deliver_standard_logs(&store, None)
        .await
        .unwrap();
    let count: i64 = store
        .lock()
        .unwrap()
        .query_row("SELECT count(*) FROM cloudfront_log_deliveries", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(count, 0);
    let listing = aws_mock::s3::handle(
        &store,
        &ctx,
        &Method::GET,
        &"/embedded-logs?list-type=2".parse().unwrap(),
        &HeaderMap::new(),
        Bytes::new(),
    );
    let bytes = to_bytes(listing.into_body(), 1024 * 1024).await.unwrap();
    let xml = roxmltree::Document::parse(std::str::from_utf8(&bytes).unwrap()).unwrap();
    let keys = xml
        .descendants()
        .filter(|n| n.has_tag_name("Key"))
        .map(|n| n.text().unwrap().to_owned())
        .collect::<Vec<_>>();
    assert_eq!(keys.len(), 2);
    for key in keys {
        let response = aws_mock::s3::handle(
            &store,
            &ctx,
            &Method::GET,
            &format!("/embedded-logs/{key}").parse().unwrap(),
            &HeaderMap::new(),
            Bytes::new(),
        );
        let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        let mut text = String::new();
        flate2::read::GzDecoder::new(bytes.as_ref())
            .read_to_string(&mut text)
            .unwrap();
        let fields = text.lines().nth(2).unwrap().split('\t').collect::<Vec<_>>();
        match fields[7] {
            "/borrowed" => {
                assert_eq!(fields[3], "-");
                assert_eq!(fields[18], "-");
                assert_eq!(fields[11], "query=retained");
            }
            "/streamed" => assert_eq!(fields[3], "7"),
            other => panic!("unexpected path: {other}"),
        };
    }
    drop(sender);
    connection.abort();
    let _ = connection.await;
    server.abort();
    let _ = server.await;
    origin.abort();
    let _ = origin.await;
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}
