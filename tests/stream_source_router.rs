#![cfg(any(feature = "kinesis", feature = "dynamodb"))]
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn request(address: std::net::SocketAddr, target: &str, input: Value) -> (u16, Value) {
    let body = input.to_string();
    let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
    socket.write_all(format!("POST / HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nX-Amz-Target: {target}\r\nContent-Type: application/x-amz-json-1.1\r\nContent-Length: {}\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
    let mut response = String::new();
    socket.read_to_string(&mut response).await.unwrap();
    let (headers, body) = response.split_once("\r\n\r\n").unwrap();
    let status = headers.split_whitespace().nth(1).unwrap().parse().unwrap();
    (status, serde_json::from_str(body).unwrap())
}

async fn successful(address: std::net::SocketAddr, target: &str, input: Value) -> Value {
    let (status, value) = request(address, target, input).await;
    assert_eq!(status, 200, "{value}");
    value
}

async fn independent_source(kind: &str) {
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("stream-router-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let database = directory.join("state.sqlite");
    let mut arn = Value::Null;
    let mut identity = Value::Null;
    let prefix = if kind == "kinesis" {
        "AwsEmulatedKinesis"
    } else {
        "AwsEmulatedDynamoDb"
    };
    for restart in [false, true] {
        let router = match kind {
            #[cfg(feature = "kinesis")]
            "kinesis" => aws_mock::kinesis::router(&database).unwrap(),
            #[cfg(feature = "dynamodb")]
            "dynamodb" => aws_mock::dynamodb::router(&database).unwrap(),
            _ => unreachable!(),
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        if !restart {
            if kind == "kinesis" {
                successful(
                    address,
                    "Kinesis_20131202.CreateStream",
                    json!({"StreamName":"events","ShardCount":1}),
                )
                .await;
                arn = successful(
                    address,
                    "Kinesis_20131202.DescribeStreamSummary",
                    json!({"StreamName":"events"}),
                )
                .await["StreamDescriptionSummary"]["StreamARN"]
                    .clone();
                successful(
                    address,
                    "Kinesis_20131202.PutRecord",
                    json!({"StreamName":"events","PartitionKey":"same","Data":"cGF5bG9hZA=="}),
                )
                .await;
            } else {
                arn = successful(address,"DynamoDB_20120810.CreateTable",json!({"TableName":"events","BillingMode":"PAY_PER_REQUEST","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],"StreamSpecification":{"StreamEnabled":true,"StreamViewType":"NEW_AND_OLD_IMAGES"}})).await["TableDescription"]["LatestStreamArn"].clone();
                successful(
                    address,
                    "DynamoDB_20120810.PutItem",
                    json!({"TableName":"events","Item":{"pk":{"S":"payload"}}}),
                )
                .await;
            }
        }
        let source = successful(
            address,
            &format!("{prefix}.GetLambdaSource"),
            json!({"SourceARN":arn,"StartingPosition":"TRIM_HORIZON"}),
        )
        .await;
        if restart {
            assert_eq!(source["Source"], identity);
        } else {
            identity = source["Source"].clone();
        }
        let shard = source["Shards"][0]["Document"]["ShardId"].clone();
        assert_eq!(source["Shards"][0]["Checkpoint"], 0);
        let input = json!({"SourceARN":arn,"Source":identity,"ShardId":shard,"After":0,"End":null,"Limit":1,"FilterThrough":0,"Admitted":[]});
        let batch = successful(
            address,
            &format!("{prefix}.ReadLambdaSource"),
            input.clone(),
        )
        .await;
        let records = batch["Records"].as_array().unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0]["Record"]["eventSourceARN"], arn);
        if kind == "kinesis" {
            assert_eq!(records[0]["Record"]["kinesis"]["data"], "cGF5bG9hZA==");
            let firehose = successful(
                address,
                "AwsEmulatedKinesis.GetSource",
                json!({"StreamARN":arn}),
            )
            .await;
            assert_eq!(firehose["Source"], identity);
            let read = successful(
                address,
                "AwsEmulatedKinesis.ReadSource",
                json!({"StreamARN":arn,"Source":identity,"AfterSequenceNumber":"0"}),
            )
            .await;
            assert_eq!(read["Records"][0]["Data"], "cGF5bG9hZA==");
        } else {
            assert_eq!(
                records[0]["Record"]["dynamodb"]["NewImage"]["pk"]["S"],
                "payload"
            );
        }
        let mut wrong = input;
        wrong["Source"] = json!(uuid::Uuid::new_v4().to_string());
        let (status, _) = request(address, &format!("{prefix}.ReadLambdaSource"), wrong).await;
        assert_eq!(status, 400);
        server.abort();
        assert!(server.await.unwrap_err().is_cancelled());
    }
    #[cfg(not(feature = "lambda"))]
    {
        let db = rusqlite::Connection::open(&database).unwrap();
        let count: i64 = db
            .query_row(
                "SELECT count(*) FROM sqlite_master WHERE name LIKE 'lambda_%'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(count, 0);
    }
    std::fs::remove_dir_all(directory).unwrap();
}

#[cfg(feature = "kinesis")]
#[tokio::test]
async fn kinesis_embedded_source_preserves_identity_and_payload_across_restart() {
    independent_source("kinesis").await;
}

#[cfg(feature = "dynamodb")]
#[tokio::test]
async fn dynamodb_embedded_source_preserves_identity_and_payload_across_restart() {
    independent_source("dynamodb").await;
}
