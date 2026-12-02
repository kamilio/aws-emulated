#![cfg(feature = "logs")]
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn request(address: std::net::SocketAddr, action: &str, input: Value) -> Value {
    let body = input.to_string();
    let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
    socket.write_all(format!("POST / HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nX-Amz-Target: Logs_20140328.{action}\r\nContent-Type: application/x-amz-json-1.1\r\nContent-Length: {}\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
    let mut response = String::new();
    socket.read_to_string(&mut response).await.unwrap();
    let (headers, body) = response.split_once("\r\n\r\n").unwrap();
    assert!(headers.starts_with("HTTP/1.1 200"), "{response}");
    serde_json::from_str(body).unwrap()
}

#[tokio::test]
async fn embedded_logs_runs_queries_and_retains_results_after_router_restart() {
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("logs-router-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let database = directory.join("state.sqlite");
    let mut id = Value::Null;
    for restart in [false, true] {
        let router = aws_mock::logs::router(&database).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        if !restart {
            request(
                address,
                "CreateLogGroup",
                json!({"logGroupName":"embedded"}),
            )
            .await;
            request(
                address,
                "CreateLogStream",
                json!({"logGroupName":"embedded","logStreamName":"app"}),
            )
            .await;
            let now = chrono::Utc::now().timestamp_millis();
            request(address,"PutLogEvents",json!({"logGroupName":"embedded","logStreamName":"app","logEvents":[{"timestamp":now,"message":"embedded query"}]})).await;
            id=request(address,"StartQuery",json!({"logGroupName":"embedded","startTime":now/1000-1,"endTime":now/1000+1,"queryString":"fields @message"})).await["queryId"].clone();
        }
        let response = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let response = request(address, "GetQueryResults", json!({"queryId":id})).await;
                if response["status"] == "Complete" {
                    break response;
                }
                assert!(
                    response["status"] == "Scheduled" || response["status"] == "Running",
                    "{response}"
                );
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            response["results"][0][0],
            json!({"field":"@message","value":"embedded query"})
        );
        server.abort();
        assert!(server.await.unwrap_err().is_cancelled());
    }
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test]
async fn cancellation_between_scan_batches_cannot_publish_stale_results() {
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("logs-query-cancel-{}", uuid::Uuid::new_v4()));
    let store =
        std::sync::Arc::new(aws_mock::Store::open(&directory.join("state.sqlite")).unwrap());
    let context =
        aws_mock::Context::from_request(&axum::http::HeaderMap::new(), &"/".parse().unwrap(), "");
    let call = |action, input| aws_mock::logs::handle(&store, &context, action, &input).unwrap();
    call("CreateLogGroup", json!({"logGroupName":"app"}));
    call(
        "CreateLogStream",
        json!({"logGroupName":"app","logStreamName":"app"}),
    );
    let now = chrono::Utc::now().timestamp_millis();
    let events: Vec<_> = (0..10000)
        .map(|i| json!({"timestamp":now,"message":i.to_string()}))
        .collect();
    call(
        "PutLogEvents",
        json!({"logGroupName":"app","logStreamName":"app","logEvents":events}),
    );
    let id=call("StartQuery",json!({"logGroupName":"app","startTime":now/1000-1,"endTime":now/1000+1,"queryString":"fields @message | sort @timestamp desc"}))["queryId"].clone();
    let worker = aws_mock::logs::start_query_worker(&store);
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            tokio::task::yield_now().await;
            let status = call("GetQueryResults", json!({"queryId":id}))["status"].clone();
            if status == "Running" {
                break;
            }
            assert_eq!(status, "Scheduled");
        }
    })
    .await
    .unwrap();
    assert_eq!(call("StopQuery", json!({"queryId":id}))["success"], true);
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    let response = call("GetQueryResults", json!({"queryId":id}));
    assert_eq!(response["status"], "Cancelled");
    assert_eq!(response["results"], json!([]));
    worker.abort();
    assert!(worker.await.unwrap_err().is_cancelled());
    drop(store);
    std::fs::remove_dir_all(directory).unwrap();
}

#[test]
fn logs_router_can_be_constructed_before_starting_a_runtime() {
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("logs-router-sync-{}", uuid::Uuid::new_v4()));
    let router = aws_mock::logs::router(directory.join("state.sqlite")).unwrap();
    drop(router);
    std::fs::remove_dir_all(directory).unwrap();
}

#[cfg(feature = "kms")]
#[tokio::test]
async fn embedded_encrypted_logs_retain_their_key_after_disassociation() {
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("logs-encryption-{}", uuid::Uuid::new_v4()));
    let database = directory.join("state.sqlite");
    let key = {
        let store = aws_mock::Store::open(&database).unwrap();
        let ctx = aws_mock::Context::from_request(
            &axum::http::HeaderMap::new(),
            &"/".parse().unwrap(),
            "",
        );
        aws_mock::kms::handle(&store, &ctx, "CreateKey", &json!({})).unwrap()["KeyMetadata"]["Arn"]
            .clone()
    };
    let router = aws_mock::logs::router(&database).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    request(
        address,
        "CreateLogGroup",
        json!({"logGroupName":"encrypted","kmsKeyId":key}),
    )
    .await;
    request(
        address,
        "CreateLogStream",
        json!({"logGroupName":"encrypted","logStreamName":"app"}),
    )
    .await;
    let now = chrono::Utc::now().timestamp_millis();
    request(address, "PutLogEvents", json!({"logGroupName":"encrypted","logStreamName":"app","logEvents":[{"timestamp":now,"message":"protected embedded event"}]})).await;
    request(
        address,
        "DisassociateKmsKey",
        json!({"logGroupName":"encrypted"}),
    )
    .await;
    let result = request(
        address,
        "GetLogEvents",
        json!({"logGroupName":"encrypted","logStreamName":"app"}),
    )
    .await;
    assert_eq!(result["events"][0]["message"], "protected embedded event");
    let db = rusqlite::Connection::open(&database).unwrap();
    let (message, ciphertext): (String, Vec<u8>) = db
        .query_row("SELECT message,ciphertext FROM logs_events", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .unwrap();
    assert!(message.is_empty());
    assert!(ciphertext.starts_with(b"AMK2"));
    drop(db);
    server.abort();
    assert!(server.await.unwrap_err().is_cancelled());
    std::fs::remove_dir_all(directory).unwrap();
}
