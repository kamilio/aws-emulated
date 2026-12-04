use super::*;
use aws_mock::Context;
use base64::{Engine, engine::general_purpose::STANDARD};
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};
fn context() -> Context {
    Context {
        account: "111111111111".into(),
        region: "us-east-1".into(),
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    }
}
async fn source(endpoint: &str, bus: &Value, name: &str, auth: Value) -> Value {
    let mut input = create(bus, name);
    input["Configuration"]["WebhookEventsConfiguration"]["AuthConfiguration"] = auth;
    input["Configuration"]["WebhookEventsConfiguration"]
        .as_object_mut()
        .unwrap()
        .remove("DeduplicationConfiguration");
    ok(endpoint, "CreateEventSource", input).await
}
fn webhook(endpoint: &str, created: &Value) -> reqwest::RequestBuilder {
    let url = reqwest::Url::parse(
        created["EventSourceDetails"]["WebhookDetails"]["WebhookUrl"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    reqwest::Client::new()
        .post(format!("{endpoint}{}", url.path()))
        .header("host", url.host_str().unwrap())
}
async fn status(request: reqwest::RequestBuilder, expected: u16) {
    let response = request.send().await.unwrap();
    assert_eq!(response.status().as_u16(), expected);
    assert_eq!(response.headers()["content-type"], "text/plain");
    assert!(response.headers().contains_key("x-amzn-requestid"));
    if expected == 400 {
        assert_eq!(response.headers()["connection"], "close");
    }
    let text = response.text().await.unwrap();
    assert_eq!(
        text,
        match expected {
            200 => "OK",
            400 => "Bad Request",
            403 => "Forbidden",
            404 => "Not Found",
            _ => "Internal Server Error",
        }
    );
}
fn static_auth() -> Value {
    json!({"StaticTokenAuthConfiguration":{"TokenHttpHeader":"X-Token","SecretValue":"supplied-credential"}})
}
#[tokio::test]
async fn http_precedence_strict_json_body_limit_and_scope() {
    let dir = Directory::new();
    let (endpoint, server, store) = shared(&dir.0.join("state.sqlite"), None).await;
    let bus = ok(&endpoint, "CreateEventBus", json!({"Name":"http"})).await["EventBusArn"].clone();
    let created = source(&endpoint, &bus, "http", static_auth()).await;
    for body in [
        b"".as_slice(),
        b"  ",
        b"{bad",
        br#"{"a":1,"a":2}"#,
        br#"[{"a":1,"\u0061":2}]"#,
        br#"{"x":{"n":1,"n":2}}"#,
        b"{}{}",
        b"1 2",
        b"\xef\xbb\xbf{}",
        b"\"\xc0\x80\"",
        b"{\"a\":NaN}",
        b"[1,]",
    ] {
        status(
            webhook(&endpoint, &created)
                .header("X-Token", "wrong")
                .body(body.to_vec()),
            403,
        )
        .await;
        status(
            webhook(&endpoint, &created)
                .header("X-Token", "supplied-credential")
                .body(body.to_vec()),
            400,
        )
        .await;
    }
    let url = reqwest::Url::parse(
        created["EventSourceDetails"]["WebhookDetails"]["WebhookUrl"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    status(
        reqwest::Client::new()
            .get(format!("{endpoint}/invalid"))
            .header("host", url.host_str().unwrap().to_uppercase()),
        400,
    )
    .await;
    let response = reqwest::Client::new()
        .head(format!("{endpoint}{}", url.path()))
        .header("host", url.host_str().unwrap())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 400);
    assert_eq!(response.headers()["content-length"], "11");
    assert!(response.bytes().await.unwrap().is_empty());
    status(
        reqwest::Client::new()
            .post(format!("{endpoint}{}x", url.path()))
            .header("host", url.host_str().unwrap())
            .body(vec![b'a'; 1024 * 1024 + 1]),
        404,
    )
    .await;
    status(
        webhook(&endpoint, &created)
            .header("X-Token", "wrong")
            .body(vec![b'a'; 1024 * 1024 + 1]),
        400,
    )
    .await;
    for body in [
        "null",
        "true",
        "12.50",
        "123456789012345678901234567890",
        "\"str\"",
        " [ 1, 2 ] ",
        "{\"raw\":\"é😀\"}",
        "{\"$serde_json::private::Number\":\"123\"}",
    ] {
        status(
            webhook(&endpoint, &created)
                .header("X-Token", "supplied-credential")
                .header("authorization", "invalid-AWS-credentials")
                .body(body),
            200,
        )
        .await;
    }
    let at_limit = format!("\"{}\"", "a".repeat(1024 * 1024 - 2));
    status(
        webhook(&endpoint, &created)
            .header("X-Token", "supplied-credential")
            .body(at_limit),
        200,
    )
    .await;
    assert_eq!(
        store
            .lock()
            .unwrap()
            .query_row("SELECT sequence FROM eventbridgev2_sequences", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        9
    );
    ok(
        &endpoint,
        "DeleteEventSource",
        json!({"EventSourceArn":created["EventSourceArn"]}),
    )
    .await;
    status(
        webhook(&endpoint, &created)
            .header("X-Token", "supplied-credential")
            .body("{bad"),
        403,
    )
    .await;
    server.abort();
    let _ = server.await;
}
fn sign(key: &[u8], data: &[u8], algorithm: &str, encoding: &str) -> String {
    let bytes = if algorithm == "SHA1" {
        let mut mac = Hmac::<sha1::Sha1>::new_from_slice(key).unwrap();
        mac.update(data);
        mac.finalize().into_bytes().to_vec()
    } else {
        let mut mac = Hmac::<Sha256>::new_from_slice(key).unwrap();
        mac.update(data);
        mac.finalize().into_bytes().to_vec()
    };
    if encoding == "BASE64" {
        STANDARD.encode(bytes)
    } else {
        bytes.iter().map(|v| format!("{v:02X}")).collect()
    }
}
#[tokio::test]
async fn basic_and_hmac_validate_the_exact_signed_body_and_timestamp() {
    let dir = Directory::new();
    let (endpoint, server, _store) = shared(&dir.0.join("state.sqlite"), None).await;
    let bus = ok(&endpoint, "CreateEventBus", json!({"Name":"auth"})).await["EventBusArn"].clone();
    let basic = source(
        &endpoint,
        &bus,
        "basic",
        json!({"BasicHttpAuthConfiguration":{"Username":"alice","Password":"pass:word"}}),
    )
    .await;
    status(
        webhook(&endpoint, &basic)
            .header(
                "authorization",
                format!("bAsIc {}", STANDARD.encode("alice:pass:word")),
            )
            .body("{}"),
        200,
    )
    .await;
    for credentials in ["alice:wrong", "other:pass:word", "alicepass:word"] {
        status(
            webhook(&endpoint, &basic)
                .header(
                    "authorization",
                    format!("Basic {}", STANDARD.encode(credentials)),
                )
                .body("{}"),
            403,
        )
        .await;
    }
    status(
        webhook(&endpoint, &basic)
            .header(
                "authorization",
                format!("Basic  {}", STANDARD.encode("alice:pass:word")),
            )
            .body("{}"),
        403,
    )
    .await;
    let key = b"0123456789abcdef0123456789abcdef";
    let body = " {\"a\":1} \n";
    for algorithm in ["SHA1", "SHA256"] {
        for encoding in ["HEX", "BASE64"] {
            let created=source(&endpoint,&bus,&format!("hmac-{algorithm}-{encoding}"),json!({"HmacAuthConfiguration":{"Algorithm":algorithm,"Encoding":encoding,"SignatureHttpHeader":"X-Sig","SignaturePrefix":"sig=","Delimiter":" ","SignedMessageComposition":"BODY","SecretEncoding":"BASE64","SecretValue":format!("whsec_{}",STANDARD.encode(key))}})).await;
            let signature = sign(key, body.as_bytes(), algorithm, encoding);
            status(
                webhook(&endpoint, &created)
                    .header("X-Sig", format!("sig=invalid sig={signature}"))
                    .body(body),
                200,
            )
            .await;
            status(
                webhook(&endpoint, &created)
                    .header("X-Sig", format!("sig={signature}"))
                    .body("{\"a\":1}"),
                403,
            )
            .await;
            if encoding == "BASE64" {
                status(
                    webhook(&endpoint, &created)
                        .header("X-Sig", format!("sig={}", signature.trim_end_matches('=')))
                        .body(body),
                    200,
                )
                .await;
            }
        }
    }
    let timestamped=source(&endpoint,&bus,"timestamp",json!({"HmacAuthConfiguration":{"Algorithm":"SHA256","Encoding":"HEX","SignatureHttpHeader":"X-Sig","TimestampHttpHeader":"x-sig","TimestampPrefix":"t=","SignaturePrefix":"v1=","Delimiter":",","SignedMessageComposition":"TIMESTAMP_DOT_BODY","SecretValue":std::str::from_utf8(key).unwrap()}})).await;
    for offset in [0, -299, 299, -301, 301] {
        let timestamp = (chrono::Utc::now().timestamp() + offset).to_string();
        let signature = sign(
            key,
            format!("{timestamp}.{body}").as_bytes(),
            "SHA256",
            "HEX",
        );
        status(
            webhook(&endpoint, &timestamped)
                .header("X-Sig", format!("v1=bad,t={timestamp},v1={signature}"))
                .body(body),
            if offset.abs() > 300 { 403 } else { 200 },
        )
        .await;
    }
    let timestamp = chrono::Utc::now().to_rfc3339();
    let signature = sign(
        key,
        format!("{timestamp}.{body}").as_bytes(),
        "SHA256",
        "HEX",
    );
    status(
        webhook(&endpoint, &timestamped)
            .header("X-Sig", format!("t={timestamp},v1={signature}"))
            .body(body),
        200,
    )
    .await;
    let with_id=source(&endpoint,&bus,"message-id",json!({"HmacAuthConfiguration":{"Algorithm":"SHA256","Encoding":"BASE64","SignatureHttpHeader":"X-Sig","TimestampHttpHeader":"X-Time","MessageIdHttpHeader":"X-Id","SignedMessageComposition":"MESSAGE_ID_DOT_TIMESTAMP_DOT_BODY","SecretValue":std::str::from_utf8(key).unwrap()}})).await;
    for id in ["message-1", "message.1"] {
        let signature = sign(
            key,
            format!("{id}.{timestamp}.{body}").as_bytes(),
            "SHA256",
            "BASE64",
        );
        status(
            webhook(&endpoint, &with_id)
                .header("X-Sig", signature)
                .header("X-Time", &timestamp)
                .header("X-Id", id)
                .body(body),
            if id.contains('.') { 403 } else { 200 },
        )
        .await;
    }
    server.abort();
    let _ = server.await;
}
#[tokio::test]
async fn rotations_have_fifteen_minutes_of_grace_and_deleted_secrets_fail_closed() {
    let dir = Directory::new();
    let (endpoint, server, store) = shared(&dir.0.join("state.sqlite"), None).await;
    let bus =
        ok(&endpoint, "CreateEventBus", json!({"Name":"rotate-http"})).await["EventBusArn"].clone();
    let created = source(&endpoint, &bus, "rotated", static_auth()).await;
    let arn = &created["EventSourceArn"];
    let secret = &created["EventSourceDetails"]["WebhookDetails"]["SecretArn"];
    ok(&endpoint,"RotateWebhookCredentials",json!({"EventSourceArn":arn,"ClientToken":"first","Credential":{"StaticTokenSecretValue":"new-token"}})).await;
    for value in ["supplied-credential", "new-token"] {
        status(
            webhook(&endpoint, &created)
                .header("X-Token", value)
                .body("{}"),
            200,
        )
        .await;
    }
    store.lock().unwrap().execute("UPDATE secret_versions SET document=json_set(document,'$.CreatedDate',?1) WHERE document LIKE '%AWSCURRENT%'",[chrono::Utc::now().timestamp() as f64-901.0]).unwrap();
    status(
        webhook(&endpoint, &created)
            .header("X-Token", "supplied-credential")
            .body("{}"),
        403,
    )
    .await;
    status(
        webhook(&endpoint, &created)
            .header("X-Token", "new-token")
            .body("{}"),
        200,
    )
    .await;
    aws_mock::secretsmanager::handle(
        &store,
        &context(),
        "DeleteSecret",
        &json!({"SecretId":secret}),
    )
    .unwrap();
    status(
        webhook(&endpoint, &created)
            .header("X-Token", "new-token")
            .body("{}"),
        403,
    )
    .await;
    aws_mock::secretsmanager::handle(
        &store,
        &context(),
        "RestoreSecret",
        &json!({"SecretId":secret}),
    )
    .unwrap();
    status(
        webhook(&endpoint, &created)
            .header("X-Token", "new-token")
            .body("{}"),
        200,
    )
    .await;
    ok(&endpoint, "RevokeResource", json!({"Arn":arn})).await;
    status(
        webhook(&endpoint, &created)
            .header("X-Token", "new-token")
            .body("{bad"),
        403,
    )
    .await;
    server.abort();
    let _ = server.await;
}
#[cfg(feature = "sqs")]
#[tokio::test]
async fn raw_and_metadata_delivery_deduplicate_per_source_and_roll_back_failed_admission() {
    use super::super::subscriber_tests::{queue_server, sqs};
    let dir = Directory::new();
    let (queue, queue_task) = queue_server(&dir.0.join("queue.sqlite"), None).await;
    let publication = dir.0.join("endpoints.json");
    std::fs::write(&publication, json!({"services":{"sqs":queue}}).to_string()).unwrap();
    let (endpoint, server, store) = shared(
        &dir.0.join("state.sqlite"),
        Some(Discovery::new(&publication).unwrap()),
    )
    .await;
    let bus = ok(&endpoint, "CreateEventBus", json!({"Name":"delivery-http"})).await["EventBusArn"]
        .clone();
    let mut queues = Vec::new();
    for transform in ["RAW", "WITH_METADATA"] {
        let url =
            sqs(&queue, "CreateQueue", json!({"QueueName":transform})).await["QueueUrl"].clone();
        let arn = sqs(
            &queue,
            "GetQueueAttributes",
            json!({"QueueUrl":url,"AttributeNames":["QueueArn"]}),
        )
        .await["Attributes"]["QueueArn"]
            .clone();
        ok(&endpoint,"CreateSubscriber",json!({"EventBusArn":bus,"Name":transform,"InvokeConfiguration":{"TargetArn":arn,"RoleArn":"arn:aws:iam::111111111111:role/delivery"},"Transformer":{"Type":transform}})).await;
        queues.push(url);
    }
    let created = ok(&endpoint, "CreateEventSource", create(&bus, "dedup")).await;
    let body = " {\"z\":1,\"a\":\"\\u00e9\\/\"} \n";
    for _ in 0..2 {
        status(
            webhook(&endpoint, &created)
                .header("X-Token", "supplied-credential")
                .header("X-Request", "one")
                .header("X-Request", "two")
                .body(body),
            200,
        )
        .await;
    }
    let raw = sqs(
        &queue,
        "ReceiveMessage",
        json!({"QueueUrl":queues[0],"MaxNumberOfMessages":10}),
    )
    .await;
    assert_eq!(raw["Messages"].as_array().unwrap().len(), 1);
    assert_eq!(raw["Messages"][0]["Body"], body);
    let messages = sqs(
        &queue,
        "ReceiveMessage",
        json!({"QueueUrl":queues[1],"MaxNumberOfMessages":10}),
    )
    .await;
    assert_eq!(messages["Messages"].as_array().unwrap().len(), 1);
    let event: Value =
        serde_json::from_str(messages["Messages"][0]["Body"].as_str().unwrap()).unwrap();
    assert_eq!(event["Data"], json!({"z":1,"a":"é/"}));
    assert_eq!(event["Metadata"], json!({"x-request":"one, two"}));
    assert_eq!(event["SystemMetadata"]["ContentType"], "application/json");
    assert_eq!(event["SystemMetadata"]["aws:SequenceNumber"], "1");
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&(body.len() as u32).to_be_bytes());
    bytes.extend_from_slice(body.as_bytes());
    bytes.extend_from_slice(&1u32.to_be_bytes());
    for value in ["x-request", "one, two"] {
        bytes.extend_from_slice(&(value.len() as u32).to_be_bytes());
        bytes.extend_from_slice(value.as_bytes());
    }
    assert_eq!(
        event["SystemMetadata"]["EventGroupId"],
        format!("{:x}", Sha256::digest(bytes))
    );
    let other = ok(&endpoint, "CreateEventSource", create(&bus, "other")).await;
    status(
        webhook(&endpoint, &other)
            .header("X-Token", "supplied-credential")
            .header("X-Request", "one")
            .header("X-Request", "two")
            .body(body),
        200,
    )
    .await;
    assert_eq!(
        store
            .lock()
            .unwrap()
            .query_row("SELECT sequence FROM eventbridgev2_sequences", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        2
    );
    store.lock().unwrap().execute_batch("CREATE TRIGGER fail_admission BEFORE INSERT ON eventbridgev2_deliveries BEGIN SELECT RAISE(ABORT,'failed admission'); END").unwrap();
    status(
        webhook(&endpoint, &created)
            .header("X-Token", "supplied-credential")
            .body("{\"retry\":true}"),
        500,
    )
    .await;
    assert_eq!(
        store
            .lock()
            .unwrap()
            .query_row("SELECT sequence FROM eventbridgev2_sequences", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        2
    );
    assert_eq!(
        store
            .lock()
            .unwrap()
            .query_row(
                "SELECT count(*) FROM eventbridgev2_seen_webhooks",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        2
    );
    store
        .lock()
        .unwrap()
        .execute_batch("DROP TRIGGER fail_admission")
        .unwrap();
    status(
        webhook(&endpoint, &created)
            .header("X-Token", "supplied-credential")
            .body("{\"retry\":true}"),
        200,
    )
    .await;
    store
        .lock()
        .unwrap()
        .execute("UPDATE eventbridgev2_seen_webhooks SET expires=0", [])
        .unwrap();
    status(
        webhook(&endpoint, &created)
            .header("X-Token", "supplied-credential")
            .body("{\"retry\":true}"),
        200,
    )
    .await;
    assert_eq!(
        store
            .lock()
            .unwrap()
            .query_row("SELECT sequence FROM eventbridgev2_sequences", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        4
    );
    server.abort();
    queue_task.abort();
    let _ = server.await;
    let _ = queue_task.await;
}

#[tokio::test]
async fn http1_closes_bad_requests_sends_continue_and_http2_head_has_no_body() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let dir = Directory::new();
    let (endpoint, server, _store) = shared(&dir.0.join("state.sqlite"), None).await;
    let bus =
        ok(&endpoint, "CreateEventBus", json!({"Name":"transport"})).await["EventBusArn"].clone();
    let created = source(&endpoint, &bus, "transport", static_auth()).await;
    let url = reqwest::Url::parse(
        created["EventSourceDetails"]["WebhookDetails"]["WebhookUrl"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    let address = endpoint.trim_start_matches("http://");
    let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
    socket
        .write_all(
            format!(
                "GET {} HTTP/1.1\r\nHost: {}\r\n\r\n",
                url.path(),
                url.host_str().unwrap()
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let mut bytes = Vec::new();
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        socket.read_to_end(&mut bytes),
    )
    .await
    .unwrap()
    .unwrap();
    let response = String::from_utf8(bytes).unwrap();
    assert!(response.starts_with("HTTP/1.1 400"));
    assert!(
        response
            .to_ascii_lowercase()
            .contains("connection: close\r\n")
    );
    assert!(response.ends_with("\r\n\r\nBad Request"));
    let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
    socket.write_all(format!("POST {} HTTP/1.1\r\nHost: {}\r\nX-Token: supplied-credential\r\nContent-Length: 2\r\nExpect: 100-continue\r\nConnection: close\r\n\r\n",url.path(),url.host_str().unwrap()).as_bytes()).await.unwrap();
    let mut head = Vec::new();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !head.ends_with(b"\r\n\r\n") {
            head.push(socket.read_u8().await.unwrap());
        }
    })
    .await
    .unwrap();
    assert!(
        String::from_utf8(head)
            .unwrap()
            .starts_with("HTTP/1.1 100 Continue")
    );
    socket.write_all(b"{}").await.unwrap();
    let mut bytes = Vec::new();
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        socket.read_to_end(&mut bytes),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(String::from_utf8(bytes).unwrap().ends_with("\r\n\r\nOK"));
    let client = reqwest::Client::builder()
        .no_proxy()
        .http2_prior_knowledge()
        .resolve(url.host_str().unwrap(), address.parse().unwrap())
        .build()
        .unwrap();
    let response = client.head(url.clone()).send().await.unwrap();
    assert_eq!(response.version(), reqwest::Version::HTTP_2);
    assert_eq!(response.status(), 400);
    assert_eq!(response.headers()["content-length"], "11");
    assert!(!response.headers().contains_key("connection"));
    assert!(response.bytes().await.unwrap().is_empty());
    let response = client
        .post(url)
        .header("X-Token", "supplied-credential")
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(response.text().await.unwrap(), "OK");
    server.abort();
    let _ = server.await;
}

#[tokio::test]
async fn delayed_credential_reads_cannot_admit_deleted_revoked_or_reconfigured_sources() {
    use axum::response::IntoResponse;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    let dir = Directory::new();
    let publication = dir.0.join("endpoints.json");
    std::fs::write(&publication, json!({"services":{}}).to_string()).unwrap();
    let (endpoint, server, store) = shared(
        &dir.0.join("state.sqlite"),
        Some(Discovery::new(&publication).unwrap()),
    )
    .await;
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let block = Arc::new(AtomicBool::new(false));
    let target = store.clone();
    let waiting = entered.clone();
    let proceed = release.clone();
    let selected = block.clone();
    let app = axum::Router::new().fallback(
        move |headers: axum::http::HeaderMap, body: axum::body::Bytes| {
            let target = target.clone();
            let waiting = waiting.clone();
            let proceed = proceed.clone();
            let selected = selected.clone();
            async move {
                let action = headers["x-amz-target"]
                    .to_str()
                    .unwrap()
                    .rsplit('.')
                    .next()
                    .unwrap();
                let input: Value = serde_json::from_slice(&body).unwrap();
                let result = if action == "GetSecretValue" {
                    aws_mock::secretsmanager::handle_discovered(
                        &target,
                        &context(),
                        action,
                        &input,
                        None,
                    )
                    .await
                } else {
                    aws_mock::secretsmanager::handle_webhook(
                        &target,
                        &context(),
                        action,
                        &input,
                        None,
                    )
                    .await
                };
                if action == "GetSecretValue" && selected.swap(false, Ordering::SeqCst) {
                    waiting.notify_one();
                    proceed.notified().await;
                }
                match result {
                    Ok(v) => axum::Json(v).into_response(),
                    Err(e) => e.json_response(),
                }
            }
        },
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    std::fs::write(
        &publication,
        json!({"services":{"secretsmanager":format!("http://{}",listener.local_addr().unwrap())}})
            .to_string(),
    )
    .unwrap();
    let peer = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let bus = ok(&endpoint, "CreateEventBus", json!({"Name":"race"})).await["EventBusArn"].clone();
    for mutation in ["delete", "revoke", "header"] {
        let created = source(&endpoint, &bus, mutation, static_auth()).await;
        let arn = &created["EventSourceArn"];
        store
            .lock()
            .unwrap()
            .execute(
                "UPDATE eventbridgev2_sources SET owner='remote' WHERE arn=?1",
                [arn.as_str().unwrap()],
            )
            .unwrap();
        block.store(true, Ordering::SeqCst);
        let request = webhook(&endpoint, &created)
            .header("X-Token", "supplied-credential")
            .body("{}");
        let pending = tokio::spawn(async move { request.send().await.unwrap() });
        tokio::time::timeout(std::time::Duration::from_secs(5), entered.notified())
            .await
            .unwrap();
        match mutation {
            "delete" => {
                ok(
                    &endpoint,
                    "DeleteEventSource",
                    json!({"EventSourceArn":arn}),
                )
                .await;
            }
            "revoke" => {
                ok(&endpoint, "RevokeResource", json!({"Arn":arn})).await;
            }
            _ => {
                ok(&endpoint,"UpdateEventSource",json!({"EventSourceArn":arn,"Configuration":{"WebhookEventsConfiguration":{"RoleArn":"arn:aws:iam::111111111111:role/webhook","AuthConfiguration":{"StaticTokenAuthConfiguration":{"TokenHttpHeader":"X-Changed"}}}}})).await;
            }
        }
        release.notify_one();
        assert_eq!(pending.await.unwrap().status(), 403);
    }
    assert_eq!(
        store
            .lock()
            .unwrap()
            .query_row("SELECT count(*) FROM eventbridgev2_sequences", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
    server.abort();
    peer.abort();
    let _ = server.await;
    let _ = peer.await;
}

#[tokio::test]
async fn lambda_webhook_payloads_survive_persistence_and_legacy_batches() {
    use serde_json::value::RawValue;
    use std::collections::BTreeMap;
    let dir = Directory::new();
    let (tx, mut rx) = tokio::sync::mpsc::channel(32);
    let target = axum::Router::new().fallback(move |uri: axum::http::Uri, body: String| {
        let tx = tx.clone();
        async move {
            tx.send((uri, body)).await.unwrap();
            axum::Json(json!({}))
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let target_server = tokio::spawn(async move { axum::serve(listener, target).await.unwrap() });
    let publication = dir.0.join("endpoints.json");
    std::fs::write(
        &publication,
        json!({"services":{"lambda":address}}).to_string(),
    )
    .unwrap();
    let services = Discovery::new(&publication).unwrap();
    let database = dir.0.join("state.sqlite");
    let (endpoint, server, store) = shared(&database, Some(services.clone())).await;
    let bus =
        ok(&endpoint, "CreateEventBus", json!({"Name":"lambda-http"})).await["EventBusArn"].clone();
    for transformer in ["RAW", "WITH_METADATA"] {
        ok(
            &endpoint,
            "CreateSubscriber",
            json!({"Name":transformer,"EventBusArn":bus,
            "Transformer":{"Type":transformer},"InvokeConfiguration":{
                "TargetArn":format!("arn:aws:lambda:us-east-1:111111111111:function:{transformer}"),
                "RoleArn":"arn:aws:iam::111111111111:role/webhook"}}),
        )
        .await;
    }
    let created = source(&endpoint, &bus, "lambda", static_auth()).await;
    let bodies = [
        "true",
        "null",
        "\"quoted\"",
        "123456789012345678901234567890",
        "{\"$serde_json::private::Number\":\"123\"}",
    ];
    for body in bodies {
        status(
            webhook(&endpoint, &created)
                .header("X-Token", "supplied-credential")
                .body(body),
            200,
        )
        .await;
    }
    // Preserve compatibility with batches queued by the previous release.
    // The first input is [true] in either storage format.
    store.lock().unwrap().execute_batch("UPDATE eventbridgev2_deliveries SET document=json_set(document,'$.input.Payload',json('[true]')) WHERE json_extract(document,'$.subscriber.Name')='RAW' AND id=(SELECT min(id) FROM eventbridgev2_deliveries WHERE json_extract(document,'$.subscriber.Name')='RAW')").unwrap();
    stop(server).await;
    drop(store);
    let store = std::sync::Arc::new(aws_mock::Store::open(&database).unwrap());
    let worker = aws_mock::eventbridgev2::worker(&store, &endpoint, Some(services));
    let mut received = BTreeMap::<String, Vec<String>>::new();
    for _ in 0..bodies.len() * 2 {
        let (uri, body) = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap();
        let entries: Vec<Box<RawValue>> = serde_json::from_str(&body).unwrap();
        assert_eq!(entries.len(), 1);
        let name = if uri.path().contains("WITH_METADATA") {
            "WITH_METADATA"
        } else {
            "RAW"
        };
        let data = if name == "WITH_METADATA" {
            let envelope: BTreeMap<String, Box<RawValue>> =
                serde_json::from_str(entries[0].get()).unwrap();
            let system: Value = serde_json::from_str(envelope["SystemMetadata"].get()).unwrap();
            assert_eq!(system["ContentType"], "application/json");
            assert_eq!(system["aws:DeliveryType"], "LIVE");
            envelope["Data"].get().to_owned()
        } else {
            entries[0].get().to_owned()
        };
        received.entry(name.into()).or_default().push(data);
    }
    for transformer in ["RAW", "WITH_METADATA"] {
        assert_eq!(received[transformer], bodies);
    }
    stop(worker).await;
    stop(target_server).await;
}
