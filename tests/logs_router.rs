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
    let id=call("StartQuery",json!({"logGroupName":"app","startTime":now/1000-1,"endTime":now/1000+1,"queryString":"stats count(*) as total"}))["queryId"].clone();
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

#[cfg(all(feature = "kms", feature = "discovery"))]
#[tokio::test]
async fn embedded_logs_uses_independent_kms_for_reads_and_queries() {
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("logs-discovered-kms-{}", uuid::Uuid::new_v4()));
    let database = directory.join("logs.sqlite");
    let key_database = directory.join("kms.sqlite");
    let ctx =
        aws_mock::Context::from_request(&axum::http::HeaderMap::new(), &"/".parse().unwrap(), "");
    let key = {
        let store = aws_mock::Store::open(&key_database).unwrap();
        aws_mock::kms::handle(&store, &ctx, "CreateKey", &json!({})).unwrap()["KeyMetadata"]["Arn"]
            .clone()
    };
    let key_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let key_address = key_listener.local_addr().unwrap();
    let key_router = aws_mock::kms::router(&key_database).unwrap();
    let key_server =
        tokio::spawn(async move { axum::serve(key_listener, key_router).await.unwrap() });
    let publication = directory.join("endpoints.json");
    std::fs::write(
        &publication,
        json!({"services":{"kms":format!("http://{key_address}")}}).to_string(),
    )
    .unwrap();
    {
        let store = aws_mock::Store::open(&database).unwrap();
        aws_mock::logs::handle(
            &store,
            &ctx,
            "CreateLogGroup",
            &json!({"logGroupName":"remote"}),
        )
        .unwrap();
        // A previously remote group keeps that ownership when the library gains KMS.
        store
            .lock()
            .unwrap()
            .execute("UPDATE logs_groups SET kms_remote=1", [])
            .unwrap();
    }
    let router = aws_mock::logs::router_discovered(
        &database,
        aws_mock::discovery::Discovery::new(&publication).unwrap(),
    )
    .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    request(
        address,
        "AssociateKmsKey",
        json!({"logGroupName":"remote","kmsKeyId":key}),
    )
    .await;
    request(
        address,
        "CreateLogStream",
        json!({"logGroupName":"remote","logStreamName":"app"}),
    )
    .await;
    let now = chrono::Utc::now().timestamp_millis();
    request(address,"PutLogEvents",json!({"logGroupName":"remote","logStreamName":"app","logEvents":[{"timestamp":now,"message":"independent embedded key"}]})).await;
    let result = request(
        address,
        "GetLogEvents",
        json!({"logGroupName":"remote","logStreamName":"app"}),
    )
    .await;
    assert_eq!(result["events"][0]["message"], "independent embedded key");
    let id = request(address,"StartQuery",json!({"logGroupName":"remote","startTime":now/1000-1,"endTime":now/1000+1,"queryString":"fields @message"})).await["queryId"].clone();
    let result = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let result = request(address, "GetQueryResults", json!({"queryId":id})).await;
            if result["status"] == "Complete" {
                break result;
            }
            assert!(
                result["status"] == "Scheduled" || result["status"] == "Running",
                "{result}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(result["results"][0][0]["value"], "independent embedded key");
    let db = rusqlite::Connection::open(&database).unwrap();
    assert_eq!(
        db.query_row("SELECT message,kms_remote FROM logs_events", [], |r| Ok((
            r.get::<_, String>(0)?,
            r.get::<_, bool>(1)?
        )))
        .unwrap(),
        (String::new(), true)
    );
    drop(db);
    server.abort();
    key_server.abort();
    assert!(server.await.unwrap_err().is_cancelled());
    assert!(key_server.await.unwrap_err().is_cancelled());
    std::fs::remove_dir_all(directory).unwrap();
}

#[test]
fn embedded_resource_policy_survives_restart_and_group_delete_cascades() {
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("logs-policy-{}", uuid::Uuid::new_v4()));
    let database = directory.join("state.sqlite");
    let context =
        aws_mock::Context::from_request(&axum::http::HeaderMap::new(), &"/".parse().unwrap(), "");
    let original = {
        let store = aws_mock::Store::open(&database).unwrap();
        let call =
            |action, input| aws_mock::logs::handle(&store, &context, action, &input).unwrap();
        call("CreateLogGroup", json!({"logGroupName":"app"}));
        let arn = call("DescribeLogGroups", json!({}))["logGroups"][0]["logGroupArn"].clone();
        call(
            "PutResourcePolicy",
            json!({"resourceArn":arn,"policyDocument":"{}"}),
        )["resourcePolicy"]
            .clone()
    };
    {
        let store = aws_mock::Store::open(&database).unwrap();
        let call =
            |action, input| aws_mock::logs::handle(&store, &context, action, &input).unwrap();
        assert_eq!(
            call(
                "DescribeResourcePolicies",
                json!({"policyScope":"RESOURCE"})
            )["resourcePolicies"],
            json!([original])
        );
        let update = call(
            "PutResourcePolicy",
            json!({"resourceArn":original["resourceArn"],"expectedRevisionId":original["revisionId"],"policyDocument":"{\"Statement\":[]}"}),
        );
        assert_ne!(update["revisionId"], original["revisionId"]);
        call("DeleteLogGroup", json!({"logGroupName":"app"}));
        assert_eq!(
            call(
                "DescribeResourcePolicies",
                json!({"policyScope":"RESOURCE"})
            )["resourcePolicies"],
            json!([])
        );
    }
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test]
async fn grouped_queries_resume_and_persist_source_counts_across_scan_batches() {
    let directory = std::env::current_dir().unwrap().join(".work")
        .join(format!("logs-stats-{}", uuid::Uuid::new_v4()));
    let database = directory.join("state.sqlite");
    let context = aws_mock::Context::from_request(&axum::http::HeaderMap::new(), &"/".parse().unwrap(), "");
    let now = chrono::Utc::now().timestamp_millis();
    let id = {
        // Persist admission with no worker. Opening the router must recover this query.
        let store = aws_mock::Store::open(&database).unwrap();
        let call = |action, input| aws_mock::logs::handle(&store, &context, action, &input).unwrap();
        call("CreateLogGroup",json!({"logGroupName":"batches"}));
        call("CreateLogStream",json!({"logGroupName":"batches","logStreamName":"app"}));
        let events: Vec<_> = (0..602).map(|i| json!({"timestamp":now,
            "message":json!({"kind":if i < 600 {"many"} else {"few"}, "id":i}).to_string()})).collect();
        call("PutLogEvents",json!({"logGroupName":"batches","logStreamName":"app","logEvents":events}));
        call("StartQuery",json!({"logGroupName":"batches","startTime":now/1000-1,"endTime":now/1000+1,
            "queryString":"stats count(*) as total, count_distinct(id) as unique, latest(id) as last by kind | sort total desc | limit 1"}))["queryId"].clone()
    };
    for restart in [false,true] {
        let router = aws_mock::logs::router(&database).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener,router).await.unwrap() });
        let result = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let response = request(address,"GetQueryResults",json!({"queryId":id})).await;
                if response["status"] == "Complete" { break response; }
                assert!(response["status"] == "Scheduled" || response["status"] == "Running", "{response}");
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        }).await.unwrap();
        assert_eq!(result["statistics"]["recordsMatched"],602);
        assert_eq!(result["statistics"]["recordsScanned"],602);
        assert_eq!(result["results"],json!([[{"field":"total","value":"600"},
            {"field":"unique","value":"600"},{"field":"last","value":"599"},{"field":"kind","value":"many"}]]));
        if !restart { request(address,"DeleteLogGroup",json!({"logGroupName":"batches"})).await; }
        server.abort();
        assert!(server.await.unwrap_err().is_cancelled());
    }
    std::fs::remove_dir_all(directory).unwrap();
}

#[cfg(feature = "discovery")]
#[tokio::test]
async fn embedded_live_tail_preserves_stream_headers_and_request_id() {
    let directory = std::env::current_dir().unwrap().join(".work").join(format!("logs-live-{}",uuid::Uuid::new_v4()));
    let router = aws_mock::logs::router(&directory.join("state.sqlite")).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {axum::serve(listener,router).await.unwrap()});
    request(address,"CreateLogGroup",json!({"logGroupName":"live"})).await;
    let group=request(address,"DescribeLogGroups",json!({})).await["logGroups"][0]["logGroupArn"].clone();
    let mut response=reqwest::Client::new().post(format!("http://{address}/"))
        .header("x-amz-target","Logs_20140328.StartLiveTail")
        .json(&json!({"logGroupIdentifiers":[group]})).send().await.unwrap();
    assert_eq!(response.headers()["content-type"],"application/vnd.amazon.eventstream");
    let request_id=response.headers()["x-amzn-requestid"].to_str().unwrap().to_owned();
    let frames=tokio::time::timeout(std::time::Duration::from_secs(3),async {
        let mut bytes=Vec::new();let mut frames=Vec::new();
        while frames.len()<3 {
            bytes.extend_from_slice(&response.chunk().await.unwrap().unwrap());
            while bytes.len()>=12 {
                let length=u32::from_be_bytes(bytes[..4].try_into().unwrap()) as usize;
                if bytes.len()<length {break;}
                let headers=u32::from_be_bytes(bytes[4..8].try_into().unwrap()) as usize;
                frames.push(serde_json::from_slice::<Value>(&bytes[12+headers..length-4]).unwrap());
                bytes.drain(..length);
            }
        }
        frames
    }).await.unwrap();
    assert_eq!(frames[0],json!({}));
    assert_eq!(frames[1]["requestId"],request_id);
    assert!(frames[1]["sessionId"].is_string());
    assert_eq!(frames[2],json!({"sessionMetadata":{"sampled":false},"sessionResults":[]}));
    drop(response);
    server.abort();let _=server.await;
    std::fs::remove_dir_all(directory).unwrap();
}
