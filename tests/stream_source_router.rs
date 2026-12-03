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
    let reader = uuid::Uuid::new_v4().to_string();
    let mut pin = Value::Null;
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
        let pinned = successful(
            address,
            &format!("{prefix}.GetPipeSource"),
            json!({"SourceARN":arn,"Reader":reader,"StartingPosition":"LATEST"}),
        )
        .await;
        if restart {
            assert_eq!(pinned, pin);
            successful(
                address,
                &format!("{prefix}.ReleasePipeSource"),
                json!({"SourceARN":arn,"Reader":reader}),
            )
            .await;
            let (status, _) = request(
                address,
                &format!("{prefix}.GetPipeSource"),
                json!({"SourceARN":arn,"Reader":reader,"StartingPosition":"LATEST"}),
            )
            .await;
            assert_eq!(status, 400);
        } else {
            pin = pinned;
            if kind == "kinesis" {
                successful(
                    address,
                    "Kinesis_20131202.PutRecord",
                    json!({"StreamName":"events","PartitionKey":"same","Data":"YWZ0ZXItcGlu"}),
                )
                .await;
            } else {
                successful(
                    address,
                    "DynamoDB_20120810.PutItem",
                    json!({"TableName":"events","Item":{"pk":{"S":"after-pin"}}}),
                )
                .await;
            }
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

#[cfg(all(feature = "kinesis", feature = "kms", feature = "discovery"))]
#[tokio::test]
async fn discovered_encryption_uses_embedded_kms_without_copying_keys() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("stream-kms-router-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let database = directory.join("stream.sqlite");
    let key_database = directory.join("keys.sqlite");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let key_address = listener.local_addr().unwrap();
    let router = aws_mock::kms::router(&key_database).unwrap();
    let keys = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let key =
        successful(key_address, "TrentService.CreateKey", json!({})).await["KeyMetadata"]["Arn"]
            .clone();
    let publication = directory.join("endpoints.json");
    std::fs::write(
        &publication,
        json!({"services":{"kms":format!("http://{key_address}")}}).to_string(),
    )
    .unwrap();
    // Model a remotely owned stream reopened by a build that now includes KMS.
    // Its existing ownership must win over the newly available local catalog.
    {
        let store = aws_mock::Store::open(&database).unwrap();
        let ctx = aws_mock::Context::from_request(&Default::default(), &"/".parse().unwrap(), "");
        aws_mock::kinesis::handle(
            &store,
            &ctx,
            "CreateStream",
            &json!({"StreamName":"events","ShardCount":1}),
        )
        .unwrap();
    }
    rusqlite::Connection::open(&database)
        .unwrap()
        .execute("UPDATE kinesis_streams SET kms_remote=1", [])
        .unwrap();
    let payload = STANDARD.encode(vec![42; 8192]);
    assert_eq!(
        request(
            key_address,
            "TrentService.Encrypt",
            json!({"KeyId":key,"Plaintext":payload})
        )
        .await
        .0,
        400
    );
    for restart in [false, true] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let router = aws_mock::kinesis::router_discovered(
            &database,
            aws_mock::discovery::Discovery::new(&publication).unwrap(),
        )
        .unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let rejected:Value=reqwest::Client::new().post(format!("http://{address}"))
            .header("X-Amz-Target","Kinesis_20131202.ListStreams")
            .header("Authorization","AWS4-HMAC-SHA256 Credential=AKIAUNKNOWNISSUEDKEY/20260101/us-east-1/kinesis/aws4_request, SignedHeaders=host, Signature=local")
            .json(&json!({})).send().await.unwrap().json().await.unwrap();
        assert_eq!(rejected["__type"], "ServiceDisabled");
        if !restart {
            successful(
                address,
                "Kinesis_20131202.StartStreamEncryption",
                json!({"StreamName":"events","EncryptionType":"KMS","KeyId":key}),
            )
            .await;
            successful(
                address,
                "Kinesis_20131202.PutRecord",
                json!({"StreamName":"events","PartitionKey":"same","Data":payload}),
            )
            .await;
        }
        let source = successful(
            address,
            "AwsEmulatedKinesis.GetSource",
            json!({"StreamName":"events"}),
        )
        .await;
        let page = successful(
            address,
            "AwsEmulatedKinesis.ReadSource",
            json!({"StreamName":"events","Source":source["Source"],"AfterSequenceNumber":"0"}),
        )
        .await;
        assert_eq!(page["Records"][0]["Data"], payload);
        let arn = successful(
            address,
            "Kinesis_20131202.DescribeStreamSummary",
            json!({"StreamName":"events"}),
        )
        .await["StreamDescriptionSummary"]["StreamARN"]
            .clone();
        let source = successful(
            address,
            "AwsEmulatedKinesis.GetLambdaSource",
            json!({"SourceARN":arn,"StartingPosition":"TRIM_HORIZON"}),
        )
        .await;
        let page=successful(address,"AwsEmulatedKinesis.ReadLambdaSource",json!({"SourceARN":arn,"Source":source["Source"],"ShardId":source["Shards"][0]["Document"]["ShardId"],"After":0,"Limit":1,"FilterThrough":0,"Admitted":[]})).await;
        assert_eq!(page["Records"][0]["Record"]["kinesis"]["data"], payload);
        server.abort();
        assert!(server.await.unwrap_err().is_cancelled());
    }
    let db = rusqlite::Connection::open(&database).unwrap();
    assert_eq!(
        db.query_row("SELECT count(*) FROM kms_keys", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
    let (seq, shard, partition, ciphertext): (i64, String, String, Vec<u8>) = db
        .query_row(
            "SELECT seq,shard,partition_key,data FROM kinesis_records",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .unwrap();
    assert!(ciphertext.starts_with(b"AMK2"));
    let context = json!({"aws:kinesis:arn":"arn:aws:kinesis:us-east-1:000000000000:stream/events","ShardId":shard,"SequenceNumber":format!("{seq:056}"),"PartitionKey":partition});
    let entry = json!({"KeyId":key,"CiphertextBlob":STANDARD.encode(ciphertext),"EncryptionContext":context});
    assert_eq!(
        successful(
            key_address,
            "AwsEmulatedKms.DecryptKinesisRecords",
            json!({"Records":[entry]})
        )
        .await["Records"][0]["Plaintext"],
        payload
    );
    for (field, value) in [
        (
            "aws:kinesis:arn",
            "arn:aws:kinesis:us-east-1:111111111111:stream/events",
        ),
        ("ShardId", "shardId-000000000001"),
        ("SequenceNumber", "2"),
        ("PartitionKey", "other"),
    ] {
        let mut altered = entry.clone();
        altered["EncryptionContext"][field] = json!(value);
        let (status, response) = request(
            key_address,
            "AwsEmulatedKms.DecryptKinesisRecords",
            json!({"Records":[altered]}),
        )
        .await;
        if field == "aws:kinesis:arn" {
            assert_eq!(status, 400);
        } else {
            assert_eq!(status, 200);
            assert_eq!(
                response["Records"][0]["Error"]["Code"],
                "InvalidCiphertextException"
            );
            assert!(response["Records"][0].get("Plaintext").is_none());
        }
    }
    drop(db);
    keys.abort();
    assert!(keys.await.unwrap_err().is_cancelled());
    std::fs::remove_dir_all(directory).unwrap();
}
