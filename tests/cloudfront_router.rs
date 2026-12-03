#![cfg(feature = "cloudfront")]
use axum::{
    body::{Body, Bytes, to_bytes},
    http::{HeaderMap, Request},
};

async fn request(
    address: std::net::SocketAddr,
    method: &str,
    path: &str,
    body: &str,
) -> (u16, HeaderMap, Bytes) {
    let socket = tokio::net::TcpStream::connect(address).await.unwrap();
    let (mut sender, connection) =
        hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(socket))
            .await
            .unwrap();
    tokio::spawn(async move {
        let _ = connection.await;
    });
    let response = sender
        .send_request(
            Request::builder()
                .method(method)
                .uri(path)
                .header("host", address.to_string())
                .body(Body::from(body.to_owned()))
                .unwrap(),
        )
        .await
        .unwrap();
    let (parts, body) = response.into_parts();
    (
        parts.status.as_u16(),
        parts.headers,
        to_bytes(Body::new(body), 1024 * 1024).await.unwrap(),
    )
}

#[tokio::test]
async fn embedded_cloudfront_serves_real_origin_and_preserves_state() {
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("cloudfront-router-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let database = directory.join("state.sqlite");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let origin = tokio::spawn(async move {
        axum::serve(
            listener,
            axum::Router::new().fallback(|| async { [0u8, 255, 42].to_vec() }),
        )
        .await
        .unwrap()
    });
    let mut id = String::new();
    let mut etag = String::new();
    for restart in [false, true] {
        let router = aws_mock::cloudfront::router(&database).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        if !restart {
            let config = format!(
                "<DistributionConfig><CallerReference>embedded</CallerReference><Comment></Comment><Enabled>true</Enabled><Origins><Quantity>1</Quantity><Items><Origin><Id>app</Id><DomainName>127.0.0.1</DomainName><CustomOriginConfig><HTTPPort>{port}</HTTPPort><HTTPSPort>443</HTTPSPort><OriginProtocolPolicy>http-only</OriginProtocolPolicy></CustomOriginConfig></Origin></Items></Origins><DefaultCacheBehavior><TargetOriginId>app</TargetOriginId><ViewerProtocolPolicy>allow-all</ViewerProtocolPolicy></DefaultCacheBehavior></DistributionConfig>"
            );
            let (status, headers, body) =
                request(address, "POST", "/2020-05-31/distribution", &config).await;
            assert_eq!(status, 201);
            etag = headers["etag"].to_str().unwrap().into();
            let xml = std::str::from_utf8(&body).unwrap();
            let xml = roxmltree::Document::parse(xml).unwrap();
            id = xml
                .root_element()
                .children()
                .find(|n| n.has_tag_name("Id"))
                .unwrap()
                .text()
                .unwrap()
                .into();
        }
        let (status, headers, body) = request(
            address,
            "GET",
            &format!("/2020-05-31/distribution/{id}"),
            "",
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(headers["etag"], etag);
        assert!(
            std::str::from_utf8(&body)
                .unwrap()
                .contains("<OriginGroups><Quantity>0</Quantity></OriginGroups>")
        );
        let (status, _, body) =
            request(address, "GET", &format!("/_cloudfront/{id}/object"), "").await;
        assert_eq!(status, 200);
        assert_eq!(body.as_ref(), &[0u8, 255, 42]);
        server.abort();
        assert!(server.await.unwrap_err().is_cancelled());
    }
    origin.abort();
    assert!(origin.await.unwrap_err().is_cancelled());
    std::fs::remove_dir_all(directory).unwrap();
}
