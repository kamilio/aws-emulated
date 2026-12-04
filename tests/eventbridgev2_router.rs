#![cfg(feature = "eventbridgev2")]
use aws_mock::discovery::Discovery;
use ciborium::Value as Cbor;
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use tokio::task::JoinHandle;

struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        let path = std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("eventbridgev2-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
async fn start(database: &Path, services: Option<Discovery>) -> (String, JoinHandle<()>) {
    let app = aws_mock::eventbridgev2::wire::router(database, services).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    (
        endpoint,
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() }),
    )
}
fn encode(value: &Value) -> Vec<u8> {
    // Construct wire values explicitly: serde_json/arbitrary_precision otherwise
    // serializes its private number representation into CBOR maps in mixed builds.
    fn wire(value: &Value) -> Cbor {
        match value {
            Value::Null => Cbor::Null,
            Value::Bool(v) => Cbor::Bool(*v),
            Value::String(v) => Cbor::Text(v.clone()),
            Value::Number(v) => match v.as_i64() {
                Some(v) => Cbor::Integer(v.into()),
                None => Cbor::Float(v.as_f64().unwrap()),
            },
            Value::Array(v) => Cbor::Array(v.iter().map(wire).collect()),
            Value::Object(v) => Cbor::Map(
                v.iter()
                    .map(|(k, v)| (Cbor::Text(k.clone()), wire(v)))
                    .collect(),
            ),
        }
    }
    let mut body = Vec::new();
    ciborium::ser::into_writer(&wire(value), &mut body).unwrap();
    body
}
fn decode(value: Cbor, field: &str) -> Value {
    match value {
        Cbor::Tag(1, value) => {
            assert!(matches!(field, "CreationTime" | "LastModifiedTime" | "StartingPoint" | "EndPoint"));
            match *value {
                Cbor::Float(n) => json!(n),
                _ => panic!("timestamp is not fractional seconds"),
            }
        }
        Cbor::Map(values) => Value::Object(
            values
                .into_iter()
                .map(|(k, v)| {
                    let Cbor::Text(k) = k else {
                        panic!("non-string key")
                    };
                    let v = decode(v, &k);
                    (k, v)
                })
                .collect(),
        ),
        Cbor::Array(values) => Value::Array(values.into_iter().map(|v| decode(v, "")).collect()),
        Cbor::Text(v) => json!(v),
        Cbor::Bool(v) => json!(v),
        Cbor::Null => Value::Null,
        Cbor::Integer(v) => {
            assert!(!matches!(field, "CreationTime" | "LastModifiedTime" | "StartingPoint" | "EndPoint"));
            json!(i64::try_from(v).unwrap())
        }
        Cbor::Float(_) => panic!("untagged timestamp"),
        _ => panic!("unexpected CBOR value"),
    }
}
async fn raw(
    endpoint: &str,
    operation: &str,
    body: Vec<u8>,
    account: &str,
    region: &str,
) -> (u16, Value) {
    let response = reqwest::Client::new().post(format!("{endpoint}/service/AWSEventsV2/operation/{operation}"))
        .header("content-type","application/cbor").header("smithy-protocol","rpc-v2-cbor")
        .header("authorization",format!("AWS4-HMAC-SHA256 Credential={account}/20261204/{region}/events/aws4_request, SignedHeaders=host, Signature=local"))
        .body(body).send().await.unwrap();
    assert_eq!(response.headers()["content-type"], "application/cbor");
    assert_eq!(response.headers()["smithy-protocol"], "rpc-v2-cbor");
    assert!(response.headers().contains_key("x-amzn-requestid"));
    let status = response.status().as_u16();
    let body = response.bytes().await.unwrap();
    (
        status,
        decode(ciborium::de::from_reader(body.as_ref()).unwrap(), ""),
    )
}
async fn call(endpoint: &str, operation: &str, input: Value) -> (u16, Value) {
    raw(
        endpoint,
        operation,
        encode(&input),
        "111111111111",
        "us-east-1",
    )
    .await
}
async fn ok(endpoint: &str, operation: &str, input: Value) -> Value {
    let (status, body) = call(endpoint, operation, input).await;
    assert_eq!(status, 200, "{body}");
    body
}
async fn rejected(endpoint: &str, operation: &str, input: Value, status: u16, code: &str) {
    let (actual, body) = call(endpoint, operation, input).await;
    assert_eq!(actual, status, "{body}");
    assert_eq!(body["__type"], code, "{body}");
}
async fn stop(server: JoinHandle<()>) {
    server.abort();
    assert!(server.await.unwrap_err().is_cancelled());
}

#[tokio::test]
async fn bus_lifecycle_replay_timestamps_tags_and_restart() {
    let directory = Directory::new();
    let database = directory.0.join("state.sqlite");
    let input = json!({"Name":"orders","Description":"order events","ClientToken":"creation","StorageConfiguration":{"RetentionPeriodInDays":30},"EncryptionConfiguration":{"KmsKeyIdentifier":""},"Tags":{"team":"orders","LastModifiedTime":"tag"}});
    let mut before = Value::Null;
    for restart in [false, true] {
        let (endpoint, server) = start(&database, None).await;
        let created = ok(&endpoint, "CreateEventBus", input.clone()).await;
        assert_eq!(created["State"], "ACTIVE");
        assert_eq!(
            created["StorageConfiguration"],
            input["StorageConfiguration"]
        );
        assert_eq!(
            created["EncryptionConfiguration"],
            input["EncryptionConfiguration"]
        );
        assert!(created.get("LastModifiedTime").is_none());
        assert!(created.get("Tags").is_none());
        let arn = created["EventBusArn"].as_str().unwrap();
        assert!(arn.starts_with("arn:aws:events:us-east-1:111111111111:event-busv2/orders/"));
        assert_eq!(arn.rsplit('/').next().unwrap().len(), 25);
        if restart {
            assert_eq!(created, before);
        } else {
            before = created.clone();
        }
        let described = ok(&endpoint, "DescribeEventBus", json!({"EventBusArn":arn})).await;
        assert_eq!(described["CreationTime"], created["CreationTime"]);
        assert_eq!(described["LastModifiedTime"], created["CreationTime"]);
        rejected(
            &endpoint,
            "CreateEventBus",
            json!({"Name":"orders"}),
            409,
            "ResourceAlreadyExistsException",
        )
        .await;
        let mut changed = input.clone();
        changed["Description"] = json!("changed");
        rejected(
            &endpoint,
            "CreateEventBus",
            changed,
            409,
            "IdempotentParameterMismatchException",
        )
        .await;
        let tag_request = json!({"ResourceArn":arn});
        if !restart {
            assert_eq!(
                ok(&endpoint, "ListTagsForResource", tag_request.clone()).await["Tags"],
                input["Tags"]
            );
            ok(
                &endpoint,
                "TagResource",
                json!({"ResourceArn":arn,"Tags":{"team":"payments","new":"value"}}),
            )
            .await;
            ok(
                &endpoint,
                "UntagResource",
                json!({"ResourceArn":arn,"TagKeys":["new","absent"]}),
            )
            .await;
        }
        assert_eq!(
            ok(&endpoint, "ListTagsForResource", tag_request).await["Tags"],
            json!({"team":"payments","LastModifiedTime":"tag"})
        );
        assert_eq!(
            ok(&endpoint, "DescribeEventBus", json!({"EventBusArn":arn})).await,
            described
        );
        if restart {
            ok(&endpoint, "DeleteEventBus", json!({"EventBusArn":arn})).await;
            rejected(
                &endpoint,
                "DescribeEventBus",
                json!({"EventBusArn":arn}),
                404,
                "ResourceNotFoundException",
            )
            .await;
            rejected(
                &endpoint,
                "DeleteEventBus",
                json!({"EventBusArn":arn}),
                404,
                "ResourceNotFoundException",
            )
            .await;
            let recreated = ok(&endpoint, "CreateEventBus", input.clone()).await;
            assert_ne!(recreated["EventBusArn"], created["EventBusArn"]);
        }
        stop(server).await;
    }
}

#[tokio::test]
async fn pagination_scope_filters_restart_and_cursor_deletion() {
    let directory = Directory::new();
    let database = directory.0.join("state.sqlite");
    let (endpoint, server) = start(&database, None).await;
    let mut arns = Vec::new();
    for n in (0..103).rev() {
        let bus = ok(
            &endpoint,
            "CreateEventBus",
            json!({"Name":format!("page-{n:03}"),"Description":"listed"}),
        )
        .await;
        arns.push(bus["EventBusArn"].clone());
    }
    let first = ok(&endpoint, "ListEventBuses", json!({})).await;
    assert_eq!(first["EventBuses"].as_array().unwrap().len(), 100);
    assert_eq!(first["EventBuses"][0]["Name"], "page-000");
    assert_eq!(first["EventBuses"][99]["Name"], "page-099");
    assert_eq!(first["EventBuses"][0]["EventBusAccountId"], "111111111111");
    let token = first["NextToken"].clone();
    ok(
        &endpoint,
        "DeleteEventBus",
        json!({"EventBusArn":first["EventBuses"][99]["EventBusArn"]}),
    )
    .await;
    for (account, region) in [("222222222222", "us-east-1"), ("111111111111", "eu-west-1")] {
        assert_eq!(
            raw(
                &endpoint,
                "ListEventBuses",
                encode(&json!({})),
                account,
                region
            )
            .await
            .1,
            json!({"EventBuses":[]})
        );
        assert_eq!(
            raw(
                &endpoint,
                "DescribeEventBus",
                encode(&json!({"EventBusArn":arns[0]})),
                account,
                region
            )
            .await
            .0,
            404
        );
        assert_eq!(
            raw(
                &endpoint,
                "ListEventBuses",
                encode(&json!({"NextToken":token})),
                account,
                region
            )
            .await
            .0,
            400
        );
    }
    assert_eq!(
        ok(
            &endpoint,
            "ListEventBuses",
            json!({"EventBusAccountId":"222222222222"})
        )
        .await,
        json!({"EventBuses":[]})
    );
    assert_eq!(
        ok(&endpoint, "ListEventBuses", json!({"NamePrefix":"page-10"})).await["EventBuses"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
    rejected(
        &endpoint,
        "ListEventBuses",
        json!({"NamePrefix":"page","NextToken":token}),
        400,
        "InvalidInputException",
    )
    .await;
    stop(server).await;
    let (endpoint, server) = start(&database, None).await;
    let second = ok(&endpoint, "ListEventBuses", json!({"NextToken":token})).await;
    assert_eq!(
        second["EventBuses"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v["Name"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec!["page-100", "page-101", "page-102"]
    );
    assert!(second.get("NextToken").is_none());
    for (region, partition) in [("cn-north-1", "aws-cn"), ("us-gov-west-1", "aws-us-gov")] {
        let (status, created) = raw(
            &endpoint,
            "CreateEventBus",
            encode(&json!({"Name":"scoped"})),
            "111111111111",
            region,
        )
        .await;
        assert_eq!(status, 200);
        assert!(
            created["EventBusArn"]
                .as_str()
                .unwrap()
                .starts_with(&format!("arn:{partition}:events:{region}:"))
        );
    }
    stop(server).await;
}

#[tokio::test]
async fn validation_limits_and_error_precedence() {
    let directory = Directory::new();
    let (endpoint, server) = start(&directory.0.join("state.sqlite"), None).await;
    for input in [
        json!({}),
        json!({"Name":"bad name"}),
        json!({"Name":"-bad"}),
        json!({"Name":"x","Description":"line\nbreak"}),
        json!({"Name":"x","StorageConfiguration":{"RetentionPeriodInDays":0}}),
        json!({"Name":"x","StorageConfiguration":{"RetentionPeriodInDays":1.5}}),
        json!({"Name":"x","StorageConfiguration":{"RetentionPeriodInDays":366}}),
        json!({"Name":"x","EncryptionConfiguration":[]}),
        json!({"Name":"x","ClientToken":"has space"}),
        json!({"Name":"x","Tags":{" bad":"v"}}),
        json!({"Name":"x","Tags":{"key":"v "}}),
    ] {
        rejected(
            &endpoint,
            "CreateEventBus",
            input,
            400,
            "InvalidInputException",
        )
        .await;
    }
    rejected(&endpoint,"CreateEventBus",json!({"Name":"x","Tags":{"AWS:reserved":"v"},"EncryptionConfiguration":{"KmsKeyIdentifier":"missing"}}),403,"AccessDeniedException").await;
    let many: Value = (0..51).map(|i| (format!("tag{i}"), json!("v"))).collect();
    rejected(
        &endpoint,
        "CreateEventBus",
        json!({"Name":"x","Tags":many}),
        400,
        "LimitExceededException",
    )
    .await;
    let bus = ok(
        &endpoint,
        "CreateEventBus",
        json!({"Name":"x","ClientToken":"original"}),
    )
    .await;
    let arn = &bus["EventBusArn"];
    rejected(
        &endpoint,
        "CreateEventBus",
        json!({"Name":"x","Tags":many}),
        409,
        "ResourceAlreadyExistsException",
    )
    .await;
    rejected(
        &endpoint,
        "CreateEventBus",
        json!({"Name":"x","ClientToken":"original","Tags":many}),
        409,
        "IdempotentParameterMismatchException",
    )
    .await;
    rejected(
        &endpoint,
        "CreateEventBus",
        json!({"Name":"other","ClientToken":"original","Tags":many}),
        400,
        "LimitExceededException",
    )
    .await;
    rejected(
        &endpoint,
        "TagResource",
        json!({"ResourceArn":arn,"Tags":many}),
        400,
        "LimitExceededException",
    )
    .await;
    assert_eq!(
        ok(&endpoint, "ListTagsForResource", json!({"ResourceArn":arn})).await,
        json!({"Tags":{}})
    );
    let foreign = arn
        .as_str()
        .unwrap()
        .replace("111111111111", "222222222222");
    rejected(
        &endpoint,
        "TagResource",
        json!({"ResourceArn":foreign,"Tags":{"team":"local"}}),
        403,
        "AccessDeniedException",
    )
    .await;
    rejected(
        &endpoint,
        "UntagResource",
        json!({"ResourceArn":arn,"TagKeys":["aWs:reserved"]}),
        403,
        "AccessDeniedException",
    )
    .await;
    rejected(
        &endpoint,
        "TagResource",
        json!({"ResourceArn":arn.as_str().unwrap().replace("us-east-1","us-west-2"),"Tags":{"team":"local"}}),
        400,
        "InvalidInputException",
    )
    .await;
    for input in [
        json!({"MaxResults":0}),
        json!({"MaxResults":101}),
        json!({"MaxResults":1.5}),
        json!({"NextToken":"invalid"}),
        json!({"NamePrefix":""}),
        json!({"EventBusAccountId":"bad"}),
    ] {
        rejected(
            &endpoint,
            "ListEventBuses",
            input,
            400,
            "InvalidInputException",
        )
        .await;
    }
    rejected(
        &endpoint,
        "GetResourcePolicy",
        json!({}),
        400,
        "UnsupportedOperation",
    )
    .await;
    stop(server).await;
}

#[tokio::test]
async fn concurrent_creates_tags_and_failed_transactions() {
    let directory = Directory::new();
    let database = directory.0.join("state.sqlite");
    let (endpoint, server) = start(&database, None).await;
    let mut tasks = Vec::new();
    for _ in 0..12 {
        let endpoint = endpoint.clone();
        tasks.push(tokio::spawn(async move {
            call(
                &endpoint,
                "CreateEventBus",
                json!({"Name":"race","ClientToken":"same"}),
            )
            .await
        }));
    }
    let mut original = Value::Null;
    for task in tasks {
        let (status, v) = task.await.unwrap();
        assert_eq!(status, 200);
        if original.is_null() {
            original = v
        } else {
            assert_eq!(v, original)
        }
    }
    let mut tasks = Vec::new();
    for n in 0..20 {
        let endpoint = endpoint.clone();
        let arn = original["EventBusArn"].clone();
        tasks.push(tokio::spawn(async move {
            let mut tags = serde_json::Map::new();
            tags.insert(format!("key{n}"), json!("value"));
            ok(
                &endpoint,
                "TagResource",
                json!({"ResourceArn":arn,"Tags":tags}),
            )
            .await
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    let tagged = json!({"ResourceArn":original["EventBusArn"]});
    let tags = ok(&endpoint, "ListTagsForResource", tagged.clone()).await;
    assert_eq!(tags["Tags"].as_object().unwrap().len(), 20);
    let db = rusqlite::Connection::open(&database).unwrap();
    for (verb, operation, input) in [
        (
            "INSERT",
            "CreateEventBus",
            json!({"Name":"failure","ClientToken":"recover"}),
        ),
        (
            "UPDATE",
            "TagResource",
            json!({"ResourceArn":original["EventBusArn"],"Tags":{"bad":"write"}}),
        ),
        (
            "DELETE",
            "DeleteEventBus",
            json!({"EventBusArn":original["EventBusArn"]}),
        ),
    ] {
        db.execute_batch(&format!("CREATE TRIGGER refuse_write BEFORE {verb} ON eventbridgev2_buses BEGIN SELECT RAISE(ABORT,'injected failure'); END;")).unwrap();
        rejected(&endpoint, operation, input, 500, "InternalException").await;
        db.execute_batch("DROP TRIGGER refuse_write").unwrap();
        assert_eq!(
            ok(&endpoint, "ListTagsForResource", tagged.clone()).await,
            tags
        );
    }
    assert_eq!(
        ok(&endpoint, "ListEventBuses", json!({})).await["EventBuses"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    ok(
        &endpoint,
        "CreateEventBus",
        json!({"Name":"failure","ClientToken":"recover"}),
    )
    .await;
    stop(server).await;
}

#[tokio::test]
async fn malformed_cbor_and_http_contract() {
    let directory = Directory::new();
    let (endpoint, server) = start(&directory.0.join("state.sqlite"), None).await;
    for body in [
        vec![0xff],
        vec![0xa0, 0xa0],
        vec![0xa2, 0x61, b'a', 1, 0x61, b'a', 2],
        vec![0xa1, 1, 1],
        vec![0xa1, 0x61, b'x', 0xfb, 0x7f, 0xf0, 0, 0, 0, 0, 0, 0],
    ] {
        let (status, body) = raw(&endpoint, "ListEventBuses", body, "test", "us-east-1").await;
        assert_eq!(status, 400);
        assert_eq!(body["__type"], "SerializationException");
    }
    assert_eq!(
        raw(&endpoint, "ListEventBuses", vec![], "test", "us-east-1")
            .await
            .0,
        200
    );
    rejected(
        &endpoint,
        "ListEventBuses",
        json!([]),
        400,
        "InvalidInputException",
    )
    .await;
    let response = reqwest::Client::new()
        .get(format!(
            "{endpoint}/service/AWSEventsV2/operation/ListEventBuses"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), 400);
    stop(server).await;
}

#[cfg(not(feature = "kms"))]
#[tokio::test]
async fn independent_key_check_releases_database_and_rechecks_creation() {
    use axum::{Json, Router, extract::State};
    use std::sync::Arc;
    let directory = Directory::new();
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let app=Router::new().route("/",axum::routing::post(
        |State((entered,release)): State<(Arc<tokio::sync::Notify>,Arc<tokio::sync::Notify>)>,headers:axum::http::HeaderMap,body:axum::body::Bytes| async move {
            let input: Value=serde_json::from_slice(&body).unwrap();
            assert_eq!(headers["x-amz-target"],"TrentService.DescribeKey");
            assert!(headers["authorization"].to_str().unwrap().contains("111111111111/19700101/us-east-1/kms/aws4_request"));
            assert_eq!(input,json!({"KeyId":"alias/slow"}));
            entered.notify_one();release.notified().await;
            Json(json!({"KeyMetadata":{"Arn":"arn:aws:kms:us-east-1:111111111111:key/customer","KeyManager":"CUSTOMER"}}))
        }
    )).with_state((entered.clone(),release.clone()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let kms = format!("http://{}", listener.local_addr().unwrap());
    let key_server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let publication = directory.0.join("endpoints.json");
    std::fs::write(&publication, json!({"services":{"kms":kms}}).to_string()).unwrap();
    let (endpoint, server) = start(
        &directory.0.join("state.sqlite"),
        Some(Discovery::new(publication).unwrap()),
    )
    .await;
    let pending = {
        let endpoint = endpoint.clone();
        tokio::spawn(async move {
            call(&endpoint,"CreateEventBus",json!({"Name":"race","ClientToken":"remote","EncryptionConfiguration":{"KmsKeyIdentifier":"alias/slow"}})).await
        })
    };
    tokio::time::timeout(std::time::Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    // The local create must commit while the earlier request is still waiting on KMS.
    let concurrent = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        ok(
            &endpoint,
            "CreateEventBus",
            json!({"Name":"race","Description":"committed during key check"}),
        ),
    )
    .await
    .unwrap();
    release.notify_one();
    let (status, body) = pending.await.unwrap();
    assert_eq!(status, 409);
    assert_eq!(body["__type"], "ResourceAlreadyExistsException");
    let described = ok(
        &endpoint,
        "DescribeEventBus",
        json!({"EventBusArn":concurrent["EventBusArn"]}),
    )
    .await;
    assert_eq!(described["Description"], "committed during key check");
    assert!(described.get("EncryptionConfiguration").is_none());
    stop(key_server).await;
    rejected(
        &endpoint,
        "CreateEventBus",
        json!({"Name":"unavailable","EncryptionConfiguration":{"KmsKeyIdentifier":"alias/slow"}}),
        500,
        "InternalException",
    )
    .await;
    assert_eq!(
        ok(&endpoint, "ListEventBuses", json!({})).await["EventBuses"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    stop(server).await;
}

#[cfg(all(feature = "cli", feature = "s3", feature = "eventbridge"))]
#[tokio::test]
async fn cli_keeps_v1_v2_and_s3_operation_paths_separate() {
    struct Process(std::process::Child);
    impl Drop for Process {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let directory = Directory::new();
    let announcement = directory.0.join("endpoint.json");
    let log = std::fs::File::create(directory.0.join("server.log")).unwrap();
    let mut process = Process(
        std::process::Command::new(env!("CARGO_BIN_EXE_aws-mock"))
            .args(["--bind", "127.0.0.1:0", "--data"])
            .arg(directory.0.join("state.sqlite"))
            .arg("--endpoint-file")
            .arg(&announcement)
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn()
            .unwrap(),
    );
    let publication = tokio::time::timeout(std::time::Duration::from_secs(15), async {
        loop {
            assert!(process.0.try_wait().unwrap().is_none());
            if let Ok(bytes) = std::fs::read(&announcement) {
                break serde_json::from_slice::<Value>(&bytes).unwrap();
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let endpoint = publication["services"]["eventsv2"].as_str().unwrap();
    assert_eq!(publication["services"]["events"], endpoint);
    assert_eq!(publication["services"]["s3"], endpoint);
    let client = reqwest::Client::new();
    let response = client
        .put(format!("{endpoint}/service"))
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success());
    let path = format!("{endpoint}/service/AWSEventsV2/operation/ListEventBuses");
    assert!(
        client
            .put(&path)
            .body("S3 object with a V2-shaped key")
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );
    let response = client.get(&path).send().await.unwrap();
    assert!(response.status().is_success());
    assert_eq!(
        response.text().await.unwrap(),
        "S3 object with a V2-shaped key"
    );
    assert_eq!(
        ok(endpoint, "ListEventBuses", json!({})).await,
        json!({"EventBuses":[]})
    );
    let created = ok(endpoint, "CreateEventBus", json!({"Name":"same"})).await;
    let v1: Value = client
        .post(endpoint)
        .header("x-amz-target", "AWSEvents.CreateEventBus")
        .header("authorization", "AWS4-HMAC-SHA256 Credential=111111111111/20261204/us-east-1/events/aws4_request, SignedHeaders=host, Signature=local")
        .header("content-type", "application/x-amz-json-1.1")
        .json(&json!({"Name":"same"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        v1["EventBusArn"]
            .as_str()
            .unwrap()
            .contains(":event-bus/same")
    );
    assert_ne!(v1["EventBusArn"], created["EventBusArn"]);
    rejected(
        endpoint,
        "DescribeEventBus",
        json!({"EventBusArn":v1["EventBusArn"]}),
        404,
        "ResourceNotFoundException",
    )
    .await;
}

#[path = "eventbridgev2/subscribers.rs"]
mod subscriber_tests;

#[path = "eventbridgev2/sources.rs"]
mod source_tests;

#[path = "eventbridgev2/webhooks.rs"]
mod webhook_tests;

#[path = "eventbridgev2/shapes.rs"]
mod shape_tests;
