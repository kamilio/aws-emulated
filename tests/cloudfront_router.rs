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
        // Both embedding entry points capture default records without requiring
        // the Logs module or holding the viewer body until delivery completes.
        let store = aws_mock::Store::open(&database).unwrap();
        let uri = format!("/_cloudfront/{id}/direct?credential=never-capture")
            .parse()
            .unwrap();
        let response = aws_mock::cloudfront::serve(
            &store,
            &axum::http::Method::GET,
            &uri,
            &HeaderMap::new(),
            Bytes::new(),
            None,
        )
        .await
        .unwrap();
        let request_id = response.headers()["x-amz-cf-id"]
            .to_str()
            .unwrap()
            .to_owned();
        assert_eq!(
            to_bytes(response.into_body(), 1024).await.unwrap().as_ref(),
            &[0u8, 255, 42]
        );
        let db = store.lock().unwrap();
        let query = if cfg!(feature = "logs") {
            "SELECT message FROM logs_events ORDER BY id"
        } else {
            "SELECT json_extract(events, '$[0].message') FROM native_log_deliveries ORDER BY id"
        };
        let raw: Vec<String> = db
            .prepare(query)
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(raw.len(), if restart { 4 } else { 2 });
        assert!(!raw.join(" ").contains("never-capture"));
        let record: serde_json::Value = serde_json::from_str(raw.last().unwrap()).unwrap();
        assert_eq!(record["requestId"], request_id);
        assert_eq!(record["path"], "/direct");
        assert_eq!(record["status"], 200);
        assert!(record["clientIp"].is_null());
    }
    origin.abort();
    assert!(origin.await.unwrap_err().is_cancelled());
    std::fs::remove_dir_all(directory).unwrap();
}

#[cfg(feature = "acm")]
#[tokio::test]
async fn synchronous_cloudfront_handler_protects_local_acm_certificates() {
    use aws_mock::{Context, Store};
    use axum::http::{Method, Uri};
    use serde_json::json;
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("cloudfront-sync-{}", uuid::Uuid::new_v4()));
    let store = Store::open(&directory.join("state.sqlite")).unwrap();
    let ctx = Context {
        account: "000000000000".into(),
        region: "us-east-1".into(),
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    let cert = aws_mock::acm::handle(
        &store,
        &ctx,
        "RequestCertificate",
        &json!({"DomainName":"app.local","ValidationMethod":"DNS"}),
    )
    .unwrap();
    let arn = cert["CertificateArn"].as_str().unwrap();
    let config = format!(
        "<DistributionConfig><CallerReference>certificate</CallerReference><Aliases><Quantity>1</Quantity><Items><CNAME>app.local</CNAME></Items></Aliases><Comment></Comment><Enabled>false</Enabled><Origins><Quantity>1</Quantity><Items><Origin><Id>app</Id><DomainName>127.0.0.1</DomainName><CustomOriginConfig><HTTPPort>8080</HTTPPort><HTTPSPort>443</HTTPSPort><OriginProtocolPolicy>http-only</OriginProtocolPolicy></CustomOriginConfig></Origin></Items></Origins><DefaultCacheBehavior><TargetOriginId>app</TargetOriginId><ViewerProtocolPolicy>allow-all</ViewerProtocolPolicy></DefaultCacheBehavior><ViewerCertificate><ACMCertificateArn>{arn}</ACMCertificateArn><MinimumProtocolVersion>TLSv1.2_2021</MinimumProtocolVersion><SSLSupportMethod>sni-only</SSLSupportMethod></ViewerCertificate></DistributionConfig>"
    );
    let response = aws_mock::cloudfront::handle(
        &store,
        &ctx,
        &Method::POST,
        &"/2020-05-31/distribution".parse::<Uri>().unwrap(),
        &HeaderMap::new(),
        Bytes::from(config),
    );
    assert_eq!(response.status(), 201);
    let version = response.headers()["etag"].clone();
    let body = to_bytes(response.into_body(), 1_000_000).await.unwrap();
    let xml = roxmltree::Document::parse(std::str::from_utf8(&body).unwrap()).unwrap();
    let id = xml
        .root_element()
        .children()
        .find(|n| n.has_tag_name("Id"))
        .unwrap()
        .text()
        .unwrap();
    assert_eq!(
        aws_mock::acm::handle(&store, &ctx, "DeleteCertificate", &cert)
            .unwrap_err()
            .code,
        "ResourceInUseException"
    );
    let mut headers = HeaderMap::new();
    headers.insert("if-match", version);
    let response = aws_mock::cloudfront::handle(
        &store,
        &ctx,
        &Method::DELETE,
        &format!("/2020-05-31/distribution/{id}")
            .parse::<Uri>()
            .unwrap(),
        &headers,
        Bytes::new(),
    );
    assert_eq!(response.status(), 204);
    aws_mock::acm::handle(&store, &ctx, "DeleteCertificate", &cert).unwrap();
    drop(store);
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test]
async fn embedded_viewer_owns_tls_connections_and_retains_its_identity() {
    use aws_mock::{Context, Store};
    use axum::http::{Method, Uri};
    use axum::response::IntoResponse;
    use std::{
        net::{IpAddr, Ipv4Addr},
        sync::Arc,
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio_rustls::rustls::{
        self,
        pki_types::{CertificateDer, ServerName, pem::PemObject},
    };
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("cloudfront-https-{}", uuid::Uuid::new_v4()));
    let path = directory.join("state.sqlite");
    let store = Arc::new(Store::open(&path).unwrap());
    let ctx = Context {
        account: "000000000000".into(),
        region: "us-east-1".into(),
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let origin = tokio::spawn(async move {
        axum::serve(
            listener,
            axum::Router::new().fallback(|mut request: Request<Body>| async move {
                if request.headers().contains_key("upgrade") {
                    let upgrade = hyper::upgrade::on(&mut request);
                    tokio::spawn(async move {
                        let stream = hyper_util::rt::TokioIo::new(upgrade.await.unwrap());
                        let (mut reader, mut writer) = tokio::io::split(stream);
                        let _ = tokio::io::copy(&mut reader, &mut writer).await;
                    });
                    (
                        axum::http::StatusCode::SWITCHING_PROTOCOLS,
                        [
                            ("connection", "upgrade"),
                            ("upgrade", "websocket"),
                            ("sec-websocket-accept", "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="),
                        ],
                    )
                        .into_response()
                } else {
                    "embedded HTTPS".into_response()
                }
            }),
        )
        .await
        .unwrap()
    });
    let config = format!(
        "<DistributionConfig><CallerReference>https</CallerReference><Comment></Comment><Enabled>true</Enabled><Origins><Quantity>1</Quantity><Items><Origin><Id>app</Id><DomainName>127.0.0.1</DomainName><CustomOriginConfig><HTTPPort>{port}</HTTPPort><HTTPSPort>443</HTTPSPort><OriginProtocolPolicy>http-only</OriginProtocolPolicy></CustomOriginConfig></Origin></Items></Origins><DefaultCacheBehavior><TargetOriginId>app</TargetOriginId><ViewerProtocolPolicy>https-only</ViewerProtocolPolicy></DefaultCacheBehavior></DistributionConfig>"
    );
    let response = aws_mock::cloudfront::handle(
        &store,
        &ctx,
        &Method::POST,
        &"/2020-05-31/distribution".parse::<Uri>().unwrap(),
        &HeaderMap::new(),
        Bytes::from(config),
    );
    assert_eq!(response.status(), 201);
    let raw = to_bytes(response.into_body(), 1_000_000).await.unwrap();
    let doc = roxmltree::Document::parse(std::str::from_utf8(&raw).unwrap()).unwrap();
    let id = doc
        .root_element()
        .children()
        .find(|n| n.has_tag_name("Id"))
        .unwrap()
        .text()
        .unwrap();
    let name = format!("{}.cloudfront.localhost", id.to_ascii_lowercase());
    let mut previous = None;
    for websocket in [false, true] {
        let viewer =
            aws_mock::cloudfront::bind_viewer(store.clone(), None, IpAddr::V4(Ipv4Addr::LOCALHOST))
                .await
                .unwrap();
        if let Some(address) = previous {
            assert_eq!(address, viewer.address)
        }
        previous = Some(viewer.address);
        let response = aws_mock::cloudfront::handle(
            &store,
            &ctx,
            &Method::GET,
            &"/_aws/cloudfront/ca.pem".parse::<Uri>().unwrap(),
            &HeaderMap::new(),
            Bytes::new(),
        );
        let pem = to_bytes(response.into_body(), 1_000_000).await.unwrap();
        let mut roots = rustls::RootCertStore::empty();
        for cert in CertificateDer::pem_slice_iter(&pem) {
            roots.add(cert.unwrap()).unwrap();
        }
        let config = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
        let stream = tokio::net::TcpStream::connect(viewer.address)
            .await
            .unwrap();
        let stream = tokio_rustls::TlsConnector::from(Arc::new(config))
            .connect(ServerName::try_from(name.clone()).unwrap(), stream)
            .await
            .unwrap();
        let (mut sender, connection) =
            hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(stream))
                .await
                .unwrap();
        let connection = tokio::spawn(connection.with_upgrades());
        let response = sender
            .send_request(
                Request::builder()
                    .uri("/object")
                    .header("host", &name)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(
            to_bytes(Body::new(response.into_body()), 1000)
                .await
                .unwrap(),
            "embedded HTTPS"
        );
        let upgraded = if websocket {
            let mut response = sender
                .send_request(
                    Request::builder()
                        .uri("/socket")
                        .header("host", &name)
                        .header("connection", "upgrade")
                        .header("upgrade", "websocket")
                        .header("sec-websocket-version", "13")
                        .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), 101);
            let mut socket =
                hyper_util::rt::TokioIo::new(hyper::upgrade::on(&mut response).await.unwrap());
            socket.write_all(b"upgraded").await.unwrap();
            let mut bytes = [0; 8];
            tokio::time::timeout(
                std::time::Duration::from_secs(2),
                socket.read_exact(&mut bytes),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(&bytes, b"upgraded");
            Some(socket)
        } else {
            None
        };
        drop(viewer);
        if let Some(mut socket) = upgraded {
            let result =
                tokio::time::timeout(std::time::Duration::from_secs(2), socket.read(&mut [0; 1]))
                    .await
                    .unwrap();
            assert!(
                matches!(result, Ok(0) | Err(_)),
                "viewer left its tunnel alive"
            );
        }
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(2), connection)
                .await
                .is_ok()
        );
        assert!(
            tokio::net::TcpStream::connect(previous.unwrap())
                .await
                .is_err()
        );
    }
    origin.abort();
    let _ = origin.await;
    drop(store);
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test]
async fn embedded_functions_preserve_published_binary_code() {
    use aws_mock::{Context, Store};
    use axum::http::Method;
    use base64::{Engine, engine::general_purpose::STANDARD};
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("cloudfront-functions-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let database = directory.join("state.sqlite");
    let code = b"function handler(event) { return event.request; }\0\xff";
    let store = Store::open(&database).unwrap();
    let ctx = Context {
        account: "000000000000".into(),
        region: "us-east-1".into(),
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    let body = format!(
        "<CreateFunctionRequest><Name>embedded</Name><FunctionConfig><Comment></Comment><Runtime>cloudfront-js-2.0</Runtime></FunctionConfig><FunctionCode>{}</FunctionCode></CreateFunctionRequest>",
        STANDARD.encode(code)
    );
    let response = aws_mock::cloudfront::handle(
        &store,
        &ctx,
        &Method::POST,
        &"/2020-05-31/function".parse().unwrap(),
        &HeaderMap::new(),
        Bytes::from(body),
    );
    assert_eq!(response.status(), 201);
    let development = response.headers()["etag"].to_str().unwrap().to_owned();
    let mut headers = HeaderMap::new();
    headers.insert("if-match", development.parse().unwrap());
    let response = aws_mock::cloudfront::handle(
        &store,
        &ctx,
        &Method::POST,
        &"/2020-05-31/function/embedded/publish".parse().unwrap(),
        &headers,
        Bytes::new(),
    );
    assert_eq!(response.status(), 200);
    let live = response.headers()["etag"].to_str().unwrap().to_owned();
    assert_ne!(development, live);
    drop(store);
    for _ in 0..2 {
        let router = aws_mock::cloudfront::router(&database).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        for (stage, etag) in [("DEVELOPMENT", &development), ("LIVE", &live)] {
            let (status, headers, body) = request(
                address,
                "GET",
                &format!("/2020-05-31/function/embedded?Stage={stage}"),
                "",
            )
            .await;
            assert_eq!(status, 200);
            assert_eq!(headers["content-type"], "application/octet-stream");
            assert_eq!(headers["etag"], etag.as_str());
            assert_eq!(body.as_ref(), code);
        }
        server.abort();
        let _ = server.await;
    }
    std::fs::remove_dir_all(directory).unwrap();
}

#[cfg(feature = "cloudfrontkeyvaluestore")]
#[tokio::test]
async fn synchronous_functions_protect_and_release_local_key_value_stores() {
    use aws_mock::{Context, Store, cloudfrontkeyvaluestore as kvs};
    use axum::http::Method;
    use serde_json::json;
    let directory = std::env::current_dir().unwrap().join(".work").join(format!(
        "cloudfront-function-store-{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&directory).unwrap();
    let store = Store::open(&directory.join("state.sqlite")).unwrap();
    let ctx = Context {
        account: "000000000000".into(),
        region: "us-east-1".into(),
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    let owner = kvs::catalog(&store).unwrap();
    let created =
        kvs::control(&store, &ctx, &owner, "Create", &json!({"Name":"embedded"})).unwrap();
    let arn = created["Document"]["ARN"].as_str().unwrap();
    let input = format!(
        "<CreateFunctionRequest><Name>embedded</Name><FunctionCode>Y29kZQ==</FunctionCode><FunctionConfig><Comment></Comment><Runtime>cloudfront-js-2.0</Runtime><KeyValueStoreAssociations><Quantity>1</Quantity><Items><KeyValueStoreAssociation><KeyValueStoreARN>{arn}</KeyValueStoreARN></KeyValueStoreAssociation></Items></KeyValueStoreAssociations></FunctionConfig></CreateFunctionRequest>"
    );
    let response = aws_mock::cloudfront::handle(
        &store,
        &ctx,
        &Method::POST,
        &"/2020-05-31/function".parse().unwrap(),
        &HeaderMap::new(),
        Bytes::from(input),
    );
    assert_eq!(response.status(), 201);
    let mut headers = HeaderMap::new();
    headers.insert("if-match", response.headers()["etag"].clone());
    let deletion = json!({"Name":"embedded","IfMatch":created["ETag"]});
    assert_eq!(
        kvs::control(&store, &ctx, &owner, "Delete", &deletion)
            .unwrap_err()
            .code,
        "CannotDeleteEntityWhileInUse"
    );
    let response = aws_mock::cloudfront::handle(
        &store,
        &ctx,
        &Method::POST,
        &"/2020-05-31/function/embedded/publish".parse().unwrap(),
        &headers,
        Bytes::new(),
    );
    assert_eq!(response.status(), 200);
    let response = aws_mock::cloudfront::handle(
        &store,
        &ctx,
        &Method::DELETE,
        &"/2020-05-31/function/embedded".parse().unwrap(),
        &headers,
        Bytes::new(),
    );
    assert_eq!(response.status(), 204);
    kvs::control(&store, &ctx, &owner, "Delete", &deletion).unwrap();
    drop(store);
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test]
async fn embedded_cloudfront_verifies_persisted_trusted_keys() {
    use base64::Engine;
    use p256::{
        ecdsa::{Signature, SigningKey, signature::Signer},
        pkcs8::{EncodePublicKey, LineEnding},
    };
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("cloudfront-signed-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let database = directory.join("state.sqlite");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let origin = tokio::spawn(async move {
        axum::serve(
            listener,
            axum::Router::new().fallback(|| async { "private content" }),
        )
        .await
        .unwrap();
    });
    let signer = SigningKey::from_slice(&[7u8; 32]).unwrap();
    let pem = signer
        .verifying_key()
        .to_public_key_pem(LineEnding::LF)
        .unwrap();
    let store = aws_mock::Store::open(&database).unwrap();
    let ctx = aws_mock::Context::from_request(&HeaderMap::new(), &"/".parse().unwrap(), "");
    async fn create(
        store: &aws_mock::Store,
        ctx: &aws_mock::Context,
        path: &str,
        xml: String,
    ) -> String {
        let response = aws_mock::cloudfront::handle(
            store,
            ctx,
            &axum::http::Method::POST,
            &path.parse().unwrap(),
            &HeaderMap::new(),
            Bytes::from(xml),
        );
        assert_eq!(response.status(), 201);
        let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        let document = roxmltree::Document::parse(std::str::from_utf8(&body).unwrap()).unwrap();
        document
            .root_element()
            .children()
            .find(|n| n.has_tag_name("Id"))
            .unwrap()
            .text()
            .unwrap()
            .to_owned()
    }
    let key = create(&store,&ctx,"/2020-05-31/public-key",format!("<PublicKeyConfig><CallerReference>embedded</CallerReference><Name>embedded</Name><EncodedKey>{pem}</EncodedKey></PublicKeyConfig>")).await;
    let group = create(&store,&ctx,"/2020-05-31/key-group",format!("<KeyGroupConfig><Name>embedded</Name><Items><PublicKey>{key}</PublicKey></Items></KeyGroupConfig>")).await;
    let dist = create(&store,&ctx,"/2020-05-31/distribution",format!("<DistributionConfig><CallerReference>embedded</CallerReference><Comment></Comment><Enabled>true</Enabled><Origins><Quantity>1</Quantity><Items><Origin><Id>app</Id><DomainName>127.0.0.1</DomainName><CustomOriginConfig><HTTPPort>{port}</HTTPPort><HTTPSPort>443</HTTPSPort><OriginProtocolPolicy>http-only</OriginProtocolPolicy></CustomOriginConfig></Origin></Items></Origins><DefaultCacheBehavior><TargetOriginId>app</TargetOriginId><ViewerProtocolPolicy>allow-all</ViewerProtocolPolicy><TrustedKeyGroups><Enabled>true</Enabled><Quantity>1</Quantity><Items><KeyGroup>{group}</KeyGroup></Items></TrustedKeyGroups></DefaultCacheBehavior></DistributionConfig>")).await;
    drop(store);
    let policy = serde_json::json!({"Statement":[{"Resource":"*","Condition":{"DateLessThan":{"AWS:EpochTime":chrono::Utc::now().timestamp()+600}}}]}).to_string();
    let signature: Signature = signer.sign(policy.as_bytes());
    let encode = |bytes: &[u8]| {
        base64::engine::general_purpose::STANDARD
            .encode(bytes)
            .replace('+', "-")
            .replace('=', "_")
            .replace('/', "~")
    };
    let signed = format!(
        "/_cloudfront/{dist}/private?Policy={}&Signature={}&Key-Pair-Id={key}&Hash-Algorithm=SHA256",
        encode(policy.as_bytes()),
        encode(signature.to_der().as_bytes())
    );
    for _ in 0..2 {
        let router = aws_mock::cloudfront::router(&database).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let (status, _, body) = request(address, "GET", &signed, "").await;
        assert_eq!(status, 200);
        assert_eq!(body, "private content");
        assert_eq!(
            request(address, "GET", &format!("/_cloudfront/{dist}/private"), "")
                .await
                .0,
            403
        );
        server.abort();
        let _ = server.await;
    }
    origin.abort();
    let _ = origin.await;
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test]
async fn embedded_origin_group_and_custom_error_page_survive_restart() {
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("cloudfront-failover-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let database = directory.join("state.sqlite");
    let primary = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let primary_port = primary.local_addr().unwrap().port();
    let first = tokio::spawn(async move {
        axum::serve(
            primary,
            axum::Router::new().fallback(|| async {
                (
                    axum::http::StatusCode::SERVICE_UNAVAILABLE,
                    "primary unavailable",
                )
            }),
        )
        .await
        .unwrap();
    });
    let secondary = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let secondary_port = secondary.local_addr().unwrap().port();
    let second = tokio::spawn(async move {
        axum::serve(
            secondary,
            axum::Router::new().fallback(|uri: axum::http::Uri| async move {
                if uri.path() == "/errors/index" {
                    (axum::http::StatusCode::OK, "fallback page")
                } else {
                    (axum::http::StatusCode::NOT_FOUND, "secondary missing")
                }
            }),
        )
        .await
        .unwrap();
    });
    let origin = |id: &str, port: u16| {
        format!(
            "<Origin><Id>{id}</Id><DomainName>127.0.0.1</DomainName><CustomOriginConfig><HTTPPort>{port}</HTTPPort><HTTPSPort>443</HTTPSPort><OriginProtocolPolicy>http-only</OriginProtocolPolicy></CustomOriginConfig></Origin>"
        )
    };
    let config = format!(
        "<DistributionConfig><CallerReference>failover</CallerReference><Comment></Comment><Enabled>true</Enabled><Origins><Quantity>2</Quantity><Items>{}{}</Items></Origins><OriginGroups><Quantity>1</Quantity><Items><OriginGroup><Id>available</Id><FailoverCriteria><StatusCodes><Quantity>1</Quantity><Items><StatusCode>503</StatusCode></Items></StatusCodes></FailoverCriteria><Members><Quantity>2</Quantity><Items><OriginGroupMember><OriginId>primary</OriginId></OriginGroupMember><OriginGroupMember><OriginId>secondary</OriginId></OriginGroupMember></Items></Members></OriginGroup></Items></OriginGroups><DefaultCacheBehavior><TargetOriginId>available</TargetOriginId><ViewerProtocolPolicy>allow-all</ViewerProtocolPolicy></DefaultCacheBehavior><CustomErrorResponses><Quantity>1</Quantity><Items><CustomErrorResponse><ErrorCode>404</ErrorCode><ResponseCode>200</ResponseCode><ResponsePagePath>/errors/index</ResponsePagePath></CustomErrorResponse></Items></CustomErrorResponses></DistributionConfig>",
        origin("primary", primary_port),
        origin("secondary", secondary_port)
    );
    let mut id = String::new();
    for restart in [false, true] {
        let router = aws_mock::cloudfront::router(&database).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        if !restart {
            let (status, _, body) =
                request(address, "POST", "/2020-05-31/distribution", &config).await;
            assert_eq!(status, 201);
            let xml = roxmltree::Document::parse(std::str::from_utf8(&body).unwrap()).unwrap();
            id = xml
                .root_element()
                .children()
                .find(|n| n.has_tag_name("Id"))
                .unwrap()
                .text()
                .unwrap()
                .to_owned();
        }
        let (status, _, body) =
            request(address, "GET", &format!("/_cloudfront/{id}/missing"), "").await;
        assert_eq!(status, 200);
        assert_eq!(body, "fallback page");
        let (status, _, body) =
            request(address, "HEAD", &format!("/_cloudfront/{id}/missing"), "").await;
        assert_eq!(status, 200);
        assert!(body.is_empty());
        server.abort();
        let _ = server.await;
    }
    first.abort();
    let _ = first.await;
    second.abort();
    let _ = second.await;
    std::fs::remove_dir_all(directory).unwrap();
}
