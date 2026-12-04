use super::*;
const QUEUE: &str = "arn:aws:sqs:us-east-1:111111111111:orders";
fn config(bus: &Value, name: &str) -> Value {
    json!({"Name":name,"EventBusArn":bus,"InvokeConfiguration":{"RoleArn":"arn:aws:iam::111111111111:role/events","TargetArn":QUEUE}})
}
fn entry(n: i64) -> Value {
    json!({"Source":"shop","DetailType":"Order","Detail":json!({"n":n}).to_string()})
}

#[tokio::test]
async fn subscriber_lifecycle_revocation_orphans_and_replay() {
    let dir = Directory::new();
    let database = dir.0.join("state.sqlite");
    let (endpoint, server) = start(&database, None).await;
    let bus =
        ok(&endpoint, "CreateEventBus", json!({"Name":"orders"})).await["EventBusArn"].clone();
    let mut input = config(&bus, "consumer");
    input["ClientToken"] = json!("receipt");
    input["Description"] = json!("original");
    input["Tags"] = json!({"team":"orders"});
    let created = ok(&endpoint, "CreateSubscriber", input.clone()).await;
    let arn = created["SubscriberArn"].clone();
    assert_eq!(created["StartingPosition"], "LATEST");
    assert_eq!(created["Type"], "UNORDERED");
    assert_eq!(created["State"], "RUNNING");
    assert!(created.get("InvokeConfiguration").is_none());
    rejected(
        &endpoint,
        "DeleteEventBus",
        json!({"EventBusArn":bus}),
        409,
        "ResourceInUseException",
    )
    .await;
    ok(
        &endpoint,
        "UpdateSubscriber",
        json!({"SubscriberArn":arn,"State":"STOPPED","Description":"updated"}),
    )
    .await;
    let updated = ok(
        &endpoint,
        "DescribeSubscriber",
        json!({"SubscriberArn":arn}),
    )
    .await;
    assert_eq!(updated["InvokeConfiguration"], input["InvokeConfiguration"]);
    assert_eq!(updated["CreationTime"], created["CreationTime"]);
    assert_eq!(updated["Description"], "updated");
    assert_eq!(
        ok(&endpoint, "CreateSubscriber", input.clone()).await["State"],
        "STOPPED"
    );
    rejected(
        &endpoint,
        "UpdateSubscriber",
        json!({"SubscriberArn":arn,"InvokeConfiguration":{"TargetArn":QUEUE}}),
        400,
        "InvalidInputException",
    )
    .await;
    assert_eq!(
        ok(
            &endpoint,
            "DescribeSubscriber",
            json!({"SubscriberArn":arn})
        )
        .await,
        updated
    );
    assert_eq!(
        ok(&endpoint, "ListTagsForResource", json!({"ResourceArn":arn})).await["Tags"],
        input["Tags"]
    );
    ok(
        &endpoint,
        "TagResource",
        json!({"ResourceArn":arn,"Tags":{"new":"tag"}}),
    )
    .await;
    ok(&endpoint, "RevokeResource", json!({"Arn":arn})).await;
    let revoked = ok(
        &endpoint,
        "DescribeSubscriber",
        json!({"SubscriberArn":arn}),
    )
    .await;
    assert_eq!(revoked["Revoked"], true);
    ok(&endpoint, "RevokeResource", json!({"Arn":arn})).await;
    assert_eq!(
        ok(
            &endpoint,
            "DescribeSubscriber",
            json!({"SubscriberArn":arn})
        )
        .await,
        revoked
    );
    rejected(
        &endpoint,
        "UpdateSubscriber",
        json!({"SubscriberArn":arn,"State":"RUNNING"}),
        409,
        "InvalidStateException",
    )
    .await;
    rejected(
        &endpoint,
        "TagResource",
        json!({"ResourceArn":arn,"Tags":{"new":"value"}}),
        409,
        "InvalidStateException",
    )
    .await;
    assert_eq!(
        ok(&endpoint, "ListTagsForResource", json!({"ResourceArn":arn})).await["Tags"]["new"],
        "tag"
    );
    ok(&endpoint, "DeleteEventBus", json!({"EventBusArn":bus})).await;
    let orphan = ok(
        &endpoint,
        "DescribeSubscriber",
        json!({"SubscriberArn":arn}),
    )
    .await;
    assert_eq!(
        orphan["Description"],
        "*** Not accessible: event bus deleted ***"
    );
    assert!(orphan.get("InvokeConfiguration").is_none());
    stop(server).await;
    let (endpoint, server) = start(&database, None).await;
    assert_eq!(
        ok(
            &endpoint,
            "DescribeSubscriber",
            json!({"SubscriberArn":arn})
        )
        .await,
        orphan
    );
    let replacement =
        ok(&endpoint, "CreateEventBus", json!({"Name":"orders"})).await["EventBusArn"].clone();
    assert_ne!(replacement, bus);
    let new = ok(
        &endpoint,
        "CreateSubscriber",
        config(&replacement, "consumer"),
    )
    .await;
    assert_ne!(new["SubscriberArn"], arn);
    assert_eq!(
        ok(
            &endpoint,
            "ListSubscribers",
            json!({"EventBusArn":replacement})
        )
        .await["Subscribers"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let first = ok(&endpoint, "ListSubscribers", json!({"MaxResults":1})).await;
    let next = first["NextToken"].clone();
    assert!(next.is_string());
    ok(
        &endpoint,
        "DeleteSubscriber",
        json!({"SubscriberArn":first["Subscribers"][0]["SubscriberArn"]}),
    )
    .await;
    let rest = ok(&endpoint, "ListSubscribers", json!({"NextToken":next})).await;
    assert_eq!(rest["Subscribers"].as_array().unwrap().len(), 1);
    stop(server).await;
}

#[tokio::test]
async fn publish_partial_failures_atomic_sequences_and_failed_admission() {
    let dir = Directory::new();
    let database = dir.0.join("state.sqlite");
    let (endpoint, server) = start(&database, None).await;
    let bus =
        ok(&endpoint, "CreateEventBus", json!({"Name":"sequence"})).await["EventBusArn"].clone();
    let result=ok(&endpoint,"PutEvents",json!({"EventBusArn":bus,"Entries":[entry(1),{"Source":"x","DetailType":"x","Detail":"[]"},entry(3)]})).await;
    assert_eq!(result["FailedEntryCount"], 1);
    assert_eq!(result["Entries"][0]["SequenceNumber"], "1");
    assert_eq!(result["Entries"][2]["SequenceNumber"], "2");
    assert_eq!(result["Entries"][0]["SuccessCode"], "PUBLISHED");
    rejected(
        &endpoint,
        "PutEvents",
        json!({"EventBusArn":bus,"Entries":[entry(4),{"DetailType":"missing source"}]}),
        400,
        "InvalidInputException",
    )
    .await;
    let db = rusqlite::Connection::open(&database).unwrap();
    db.execute_batch("CREATE TRIGGER fail_sequence BEFORE UPDATE ON eventbridgev2_sequences BEGIN SELECT RAISE(ABORT,'failure'); END").unwrap();
    rejected(
        &endpoint,
        "PutEvents",
        json!({"EventBusArn":bus,"Entries":[entry(5)]}),
        500,
        "InternalException",
    )
    .await;
    assert_eq!(
        db.query_row("SELECT sequence FROM eventbridgev2_sequences", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        2
    );
    db.execute_batch("DROP TRIGGER fail_sequence").unwrap();
    stop(server).await;
    let (endpoint, server) = start(&database, None).await;
    assert_eq!(
        ok(
            &endpoint,
            "PutEvents",
            json!({"EventBusArn":bus,"Entries":[entry(6)]})
        )
        .await["Entries"][0]["SequenceNumber"],
        "3"
    );
    stop(server).await;
}

#[tokio::test]
async fn filters_expressions_and_partial_updates_are_validated_atomically() {
    let dir = Directory::new();
    let (endpoint, server) = start(&dir.0.join("state.sqlite"), None).await;
    let bus =
        ok(&endpoint, "CreateEventBus", json!({"Name":"validation"})).await["EventBusArn"].clone();
    for filters in [
        json!([]),
        json!([{"Scope":"DATA","Pattern":"{\"x\":[{\"wildcard\":\"*\"}]}"}]),
        json!([{"Scope":"DATA","Pattern":"{}"},{"Scope":"DATA","Pattern":"{}"}]),
        json!([{"Scope":"METADATA","Pattern":"{\"key\":[1]}"}]),
        json!([{"Scope":"DATA","Pattern":"{\"x\":[{\"cidr\":\"10.0.0.0/8\"}]}"}]),
    ] {
        let mut input = config(&bus, "invalid");
        input["FilterConfiguration"] = json!({"Filters":filters});
        rejected(
            &endpoint,
            "CreateSubscriber",
            input,
            400,
            "InvalidInputException",
        )
        .await;
    }
    let mut input = config(&bus, "valid");
    input["StartingPosition"] = json!("POINT_IN_TIME");
    input["PointInTimeConfiguration"] = json!({"PointType":"TIMESTAMP","StartingPoint":1234.567});
    input["InvokeConfiguration"]["SqsParameters"] = json!({"MessageGroupId":"{% $events.SystemMetadata.EventGroupId %}","MessageDeduplicationId":"{% $events.SystemMetadata.`aws:EventId` %}"});
    input["FilterConfiguration"] = json!({"Filters":[{"Scope":"DATA","Pattern":"{\"detail\":{\"n\":[{\"numeric\":[\">=\",2,\"<\",5]}]}}"}]});
    let created = ok(&endpoint, "CreateSubscriber", input.clone()).await;
    let arn = created["SubscriberArn"].clone();
    let before = ok(
        &endpoint,
        "DescribeSubscriber",
        json!({"SubscriberArn":arn}),
    )
    .await;
    assert_eq!(
        before["PointInTimeConfiguration"]["StartingPoint"],
        1234.567
    );
    rejected(&endpoint,"UpdateSubscriber",json!({"SubscriberArn":arn,"Description":"must not commit","InvokeConfiguration":{"RoleArn":"invalid"}}),400,"InvalidInputException").await;
    assert_eq!(
        ok(
            &endpoint,
            "DescribeSubscriber",
            json!({"SubscriberArn":arn})
        )
        .await,
        before
    );
    for params in [
        json!({"MessageGroupId":"{% $events.Data.detail + 1 %}"}),
        json!({"MessageGroupId":"{% $events.Data[0] %}"}),
    ] {
        let mut input = input.clone();
        input["Name"] = json!("bad-expression");
        input["InvokeConfiguration"]["SqsParameters"] = params;
        rejected(
            &endpoint,
            "CreateSubscriber",
            input,
            400,
            "InvalidInputException",
        )
        .await;
    }
    stop(server).await;
}

#[cfg(feature = "sqs")]
pub(super) async fn queue_server(database: &Path, address: Option<&str>) -> (String, JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind(address.unwrap_or("127.0.0.1:0"))
        .await
        .unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let router = aws_mock::sqs::router(database, &endpoint).unwrap();
    (
        endpoint,
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() }),
    )
}
#[cfg(feature = "sqs")]
pub(super) async fn sqs(endpoint: &str, action: &str, input: Value) -> Value {
    let response=reqwest::Client::new().post(endpoint).header("x-amz-target",format!("AmazonSQS.{action}"))
        .header("authorization","AWS4-HMAC-SHA256 Credential=111111111111/20261204/us-east-1/sqs/aws4_request, SignedHeaders=host, Signature=local").json(&input).send().await.unwrap();
    let status = response.status();
    let value: Value = response.json().await.unwrap();
    assert!(status.is_success(), "{value}");
    value
}
#[cfg(feature = "sqs")]
#[tokio::test]
async fn real_independent_fifo_filters_attributes_outages_and_restart() {
    let dir = Directory::new();
    let database = dir.0.join("source.sqlite");
    let queue_db = dir.0.join("sqs.sqlite");
    let (queue_endpoint, queue_task) = queue_server(&queue_db, None).await;
    let url = sqs(
        &queue_endpoint,
        "CreateQueue",
        json!({"QueueName":"orders.fifo","Attributes":{"FifoQueue":"true"}}),
    )
    .await["QueueUrl"]
        .clone();
    let arn = sqs(
        &queue_endpoint,
        "GetQueueAttributes",
        json!({"QueueUrl":url,"AttributeNames":["QueueArn"]}),
    )
    .await["Attributes"]["QueueArn"]
        .clone();
    let publication = dir.0.join("endpoints.json");
    std::fs::write(
        &publication,
        json!({"services":{"sqs":queue_endpoint}}).to_string(),
    )
    .unwrap();
    let discovery = Discovery::new(&publication).unwrap();
    let (endpoint, server) = start(&database, Some(discovery.clone())).await;
    let bus =
        ok(&endpoint, "CreateEventBus", json!({"Name":"delivery"})).await["EventBusArn"].clone();
    let mut input = config(&bus, "fifo");
    input["InvokeConfiguration"]["TargetArn"] = arn;
    input["InvokeConfiguration"]["SqsParameters"] = json!({"MessageGroupId":"{% $events.SystemMetadata.EventGroupId %}","MessageDeduplicationId":"{% $events.SystemMetadata.`aws:EventId` %}","MessageAttributes":{"number":{"DataType":"Number","StringValue":"{% $events.Data.detail.n %}"},"bytes":{"DataType":"Binary","BinaryValue":"AP8="}}});
    input["Transformer"] = json!({"Type":"WITH_METADATA"});
    input["FilterConfiguration"] = json!({"Filters":[{"Scope":"DATA","Pattern":"{\"detail\":{\"n\":[{\"numeric\":[\">=\",2]}]}}"},{"Scope":"SYSTEM_METADATA","Pattern":"{\"aws:Source\":[\"shop\"]}"}]});
    let subscriber = ok(&endpoint, "CreateSubscriber", input).await["SubscriberArn"].clone();
    let entries: Vec<_> = (1..=3)
        .map(|n| {
            let mut v = entry(n);
            v["SystemMetadata"] = json!({"EventGroupId":"customer"});
            v["Time"] = json!(1234.567);
            v
        })
        .collect();
    let published = ok(
        &endpoint,
        "PutEvents",
        json!({"EventBusArn":bus,"Entries":entries}),
    )
    .await;
    assert_eq!(published["FailedEntryCount"], 0);
    let response=sqs(&queue_endpoint,"ReceiveMessage",json!({"QueueUrl":url,"MaxNumberOfMessages":10,"MessageAttributeNames":["All"],"AttributeNames":["All"]})).await;
    let messages = response["Messages"].as_array().unwrap();
    assert_eq!(messages.len(), 2);
    for (i, message) in messages.iter().enumerate() {
        let body: Value = serde_json::from_str(message["Body"].as_str().unwrap()).unwrap();
        assert_eq!(body["Data"]["detail"]["n"], (i + 2) as u64);
        assert_eq!(body["Data"]["time"], "1970-01-01T00:20:34Z");
        assert_eq!(
            body["SystemMetadata"]["aws:SequenceNumber"],
            (i + 2).to_string()
        );
        assert_eq!(body["Metadata"], json!({}));
        assert_eq!(message["MessageAttributes"]["bytes"]["BinaryValue"], "AP8=");
        assert_eq!(message["Attributes"]["MessageGroupId"], "customer");
        sqs(
            &queue_endpoint,
            "DeleteMessage",
            json!({"QueueUrl":url,"ReceiptHandle":message["ReceiptHandle"]}),
        )
        .await;
    }
    let db = rusqlite::Connection::open(&database).unwrap();
    db.execute_batch("CREATE TRIGGER fail_delivery BEFORE INSERT ON eventbridgev2_deliveries BEGIN SELECT RAISE(ABORT,'failure'); END").unwrap();
    let mut pending = entry(9);
    pending["SystemMetadata"] = json!({"EventGroupId":"customer"});
    rejected(
        &endpoint,
        "PutEvents",
        json!({"EventBusArn":bus,"Entries":[pending]}),
        500,
        "InternalException",
    )
    .await;
    assert_eq!(
        db.query_row("SELECT sequence FROM eventbridgev2_sequences", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        3
    );
    db.execute_batch("DROP TRIGGER fail_delivery").unwrap();
    stop(queue_task).await;
    let accepted = ok(
        &endpoint,
        "PutEvents",
        json!({"EventBusArn":bus,"Entries":[pending]}),
    )
    .await;
    assert_eq!(accepted["Entries"][0]["SequenceNumber"], "4");
    assert_eq!(
        db.query_row("SELECT count(*) FROM eventbridgev2_deliveries", [], |r| r
            .get::<_, i64>(
            0
        ))
        .unwrap(),
        1
    );
    ok(
        &endpoint,
        "UpdateSubscriber",
        json!({"SubscriberArn":subscriber,"Transformer":{"Type":"RAW"}}),
    )
    .await;
    stop(server).await;
    let (endpoint, server) = start(&database, Some(discovery)).await;
    let (_, queue_task) = queue_server(
        &queue_db,
        Some(queue_endpoint.strip_prefix("http://").unwrap()),
    )
    .await;
    let response = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let value = sqs(&queue_endpoint, "ReceiveMessage", json!({"QueueUrl":url})).await;
            if value["Messages"].as_array().is_some_and(|v| !v.is_empty()) {
                break value;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
    let body: Value =
        serde_json::from_str(response["Messages"][0]["Body"].as_str().unwrap()).unwrap();
    assert_eq!(body["Data"]["detail"]["n"], 9);
    assert_eq!(body["SystemMetadata"]["aws:SequenceNumber"], "4");
    ok(&endpoint, "RevokeResource", json!({"Arn":subscriber})).await;
    ok(&endpoint, "DeleteEventBus", json!({"EventBusArn":bus})).await;
    stop(server).await;
    stop(queue_task).await;
}

struct Invocation {
    uri: axum::http::Uri,
    headers: axum::http::HeaderMap,
    payload: Value,
    reply: tokio::sync::oneshot::Sender<axum::http::StatusCode>,
}
async fn lambda_target() -> (
    String,
    JoinHandle<()>,
    tokio::sync::mpsc::Receiver<Invocation>,
) {
    let (tx, rx) = tokio::sync::mpsc::channel::<Invocation>(128);
    let app = axum::Router::new().fallback(
        move |uri: axum::http::Uri,
              headers: axum::http::HeaderMap,
              axum::Json(payload): axum::Json<Value>| {
            let tx = tx.clone();
            async move {
                let (reply, response) = tokio::sync::oneshot::channel();
                tx.send(Invocation {
                    uri,
                    headers,
                    payload,
                    reply,
                })
                .await
                .unwrap();
                let status = response
                    .await
                    .unwrap_or(axum::http::StatusCode::SERVICE_UNAVAILABLE);
                (status, axum::Json(json!({})))
            }
        },
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    (
        endpoint,
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() }),
        rx,
    )
}
async fn invocation(rx: &mut tokio::sync::mpsc::Receiver<Invocation>) -> Invocation {
    tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap()
}
fn lambda_config(bus: &Value, name: &str) -> Value {
    let mut input = config(bus, name);
    input["InvokeConfiguration"]["TargetArn"] = json!(format!(
        "arn:aws:lambda:us-east-1:111111111111:function:{name}"
    ));
    input
}
#[tokio::test]
async fn lambda_batches_order_retries_cancellation_and_restart() {
    let dir = Directory::new();
    let database = dir.0.join("state.sqlite");
    let (target, target_server, mut rx) = lambda_target().await;
    let publication = dir.0.join("endpoints.json");
    std::fs::write(
        &publication,
        json!({"services":{"lambda":target}}).to_string(),
    )
    .unwrap();
    let discovery = Discovery::new(&publication).unwrap();
    let (endpoint, server) = start(&database, Some(discovery.clone())).await;
    let bus =
        ok(&endpoint, "CreateEventBus", json!({"Name":"lambda"})).await["EventBusArn"].clone();
    let mut input = lambda_config(&bus, "consumer");
    input["BatchConfiguration"] = json!({"MaxBatchSize":2});
    input["InvokeConfiguration"]["LambdaParameters"] =
        json!({"Qualifier":"{% $events.Data.detail.alias %}"});
    ok(&endpoint, "CreateSubscriber", input).await;
    let entries: Vec<_> = (0..5).map(|n| json!({"Source":"shop","DetailType":"Order","Detail":json!({"n":n,"alias":if n<2 {"blue"} else {"green"}}).to_string()})).collect();
    // Publishing must complete while the first request-response invocation is held.
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        ok(
            &endpoint,
            "PutEvents",
            json!({"EventBusArn":bus,"Entries":entries}),
        ),
    )
    .await
    .unwrap();
    let first = invocation(&mut rx).await;
    assert!(first.uri.path().ends_with("/invocations"));
    assert_eq!(first.uri.query(), Some("Qualifier=blue"));
    assert_eq!(first.headers["x-amz-invocation-type"], "RequestResponse");
    assert!(
        first.headers["authorization"]
            .to_str()
            .unwrap()
            .contains("111111111111/19700101/us-east-1/lambda/")
    );
    assert_eq!(first.payload.as_array().unwrap().len(), 2);
    assert_eq!(first.payload[0]["detail"]["n"], 0);
    assert_eq!(first.payload[1]["detail"]["n"], 1);
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(250), rx.recv())
            .await
            .is_err()
    );
    first
        .reply
        .send(axum::http::StatusCode::SERVICE_UNAVAILABLE)
        .unwrap();
    let retry = invocation(&mut rx).await;
    assert_eq!(retry.payload, first.payload);
    // Abort the source while the target still holds an unacknowledged invocation.
    stop(server).await;
    let (endpoint, server) = start(&database, Some(discovery)).await;
    let replay = invocation(&mut rx).await;
    assert_eq!(replay.payload, first.payload);
    let _ = retry.reply.send(axum::http::StatusCode::OK);
    replay.reply.send(axum::http::StatusCode::OK).unwrap();
    let second = invocation(&mut rx).await;
    assert_eq!(second.uri.query(), Some("Qualifier=green"));
    assert_eq!(second.payload.as_array().unwrap().len(), 2);
    assert_eq!(second.payload[0]["detail"]["n"], 2);
    second.reply.send(axum::http::StatusCode::OK).unwrap();
    let third = invocation(&mut rx).await;
    assert_eq!(third.payload.as_array().unwrap().len(), 1);
    assert_eq!(third.payload[0]["detail"]["n"], 4);
    third.reply.send(axum::http::StatusCode::OK).unwrap();
    let mut input = lambda_config(&bus, "metadata");
    input["Transformer"] = json!({"Type":"WITH_METADATA"});
    input["InvokeConfiguration"]["LambdaParameters"] = json!({"InvocationType":"EVENT"});
    let metadata = ok(&endpoint, "CreateSubscriber", input).await["SubscriberArn"].clone();
    // Missing qualifier expressions drop only this event for the original subscriber.
    ok(
        &endpoint,
        "PutEvents",
        json!({"EventBusArn":bus,"Entries":[entry(9)]}),
    )
    .await;
    let event = invocation(&mut rx).await;
    assert_eq!(event.headers["x-amz-invocation-type"], "Event");
    assert_eq!(event.payload[0]["Data"]["detail"]["n"], 9);
    assert_eq!(
        event.payload[0]["SystemMetadata"]["aws:SequenceNumber"],
        "6"
    );
    ok(&endpoint, "RevokeResource", json!({"Arn":metadata})).await;
    event
        .reply
        .send(axum::http::StatusCode::SERVICE_UNAVAILABLE)
        .unwrap();
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(1200), rx.recv())
            .await
            .is_err()
    );
    stop(server).await;
    stop(target_server).await;
}

#[tokio::test]
async fn delayed_subscriber_heads_do_not_starve_ready_subscribers() {
    let dir = Directory::new();
    let database = dir.0.join("state.sqlite");
    let (endpoint, server) = start(&database, None).await;
    let bus =
        ok(&endpoint, "CreateEventBus", json!({"Name":"fairness"})).await["EventBusArn"].clone();
    for n in 0..70 {
        let mut input = lambda_config(&bus, &format!("consumer-{n:02}"));
        input["BatchConfiguration"] = json!({"MaxBatchSize":1});
        ok(&endpoint, "CreateSubscriber", input).await;
    }
    ok(
        &endpoint,
        "PutEvents",
        json!({"EventBusArn":bus,"Entries":[entry(1),entry(2)]}),
    )
    .await;
    stop(server).await;
    let db = rusqlite::Connection::open(&database).unwrap();
    assert_eq!(
        db.query_row("SELECT count(*) FROM eventbridgev2_deliveries", [], |r| r
            .get::<_, i64>(
            0
        ))
        .unwrap(),
        140
    );
    db.execute_batch("UPDATE eventbridgev2_deliveries SET available=0;
        UPDATE eventbridgev2_deliveries SET available=9999999999
        WHERE id IN (SELECT min(id) FROM eventbridgev2_deliveries GROUP BY subscriber ORDER BY min(id) LIMIT 64);").unwrap();
    let (target, target_server, mut rx) = lambda_target().await;
    let publication = dir.0.join("endpoints.json");
    std::fs::write(
        &publication,
        json!({"services":{"lambda":target}}).to_string(),
    )
    .unwrap();
    let (_, server) = start(&database, Some(Discovery::new(&publication).unwrap())).await;
    let mut seen = std::collections::HashMap::<String, Vec<i64>>::new();
    for _ in 0..12 {
        let event = invocation(&mut rx).await;
        assert!(
            (64..70).any(|n| event.uri.path().contains(&format!("consumer-{n}"))),
            "{}",
            event.uri
        );
        seen.entry(event.uri.path().to_owned())
            .or_default()
            .push(event.payload[0]["detail"]["n"].as_i64().unwrap());
        event.reply.send(axum::http::StatusCode::OK).unwrap();
    }
    assert_eq!(seen.len(), 6);
    assert!(seen.values().all(|values| values == &[1, 2]));
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(250), rx.recv())
            .await
            .is_err()
    );
    assert_eq!(
        db.query_row("SELECT count(*) FROM eventbridgev2_deliveries", [], |r| r
            .get::<_, i64>(
            0
        ))
        .unwrap(),
        128
    );
    stop(server).await;
    stop(target_server).await;
}

#[tokio::test]
async fn filters_preserve_floci_nested_arrays_literal_keys_and_numbers() {
    let dir = Directory::new();
    let (target, target_server, mut rx) = lambda_target().await;
    let publication = dir.0.join("endpoints.json");
    std::fs::write(
        &publication,
        json!({"services":{"lambda":target}}).to_string(),
    )
    .unwrap();
    let (endpoint, server) = start(
        &dir.0.join("state.sqlite"),
        Some(Discovery::new(&publication).unwrap()),
    )
    .await;
    let bus =
        ok(&endpoint, "CreateEventBus", json!({"Name":"patterns"})).await["EventBusArn"].clone();
    let cases = [
        (
            json!({"a.b":[1]}),
            vec![json!({"a.b":1}), json!({"a":{"b":1}})],
            vec![0],
        ),
        (
            json!({"items":{"x":[1],"y":[2]}}),
            vec![
                json!({"items":[{"x":1},{"y":2}]}),
                json!({"items":[{"x":1,"y":2}]}),
            ],
            vec![1],
        ),
        (
            json!({"value":[1]}),
            vec![
                json!({"value":1.0}),
                json!({"value":"1"}),
                json!({"value":1}),
            ],
            vec![0, 2],
        ),
        (
            json!({"value":[{"anything-but":[1.0]}]}),
            vec![json!({"value":1}), json!({"value":2})],
            vec![1],
        ),
        (
            json!({"value":[{"exists":true}]}),
            vec![
                json!({"value":[]}),
                json!({"value":{}}),
                json!({"value":null}),
                json!({}),
            ],
            vec![0, 1, 2],
        ),
        (
            json!({"value":[{"anything-but":{"equals-ignore-case":[true,"DENIED"]}}]}),
            vec![
                json!({"value":"TRUE"}),
                json!({"value":"denied"}),
                json!({"value":"allowed"}),
            ],
            vec![2],
        ),
        (
            json!({"$or":[{"value":[{"prefix":{"equals-ignore-case":"OK"}}]},{"value":[{"suffix":"yes"}]}]}),
            vec![
                json!({"value":"ok-done"}),
                json!({"value":"say-yes"}),
                json!({"value":"no"}),
            ],
            vec![0, 1],
        ),
    ];
    for (n, (pattern, details, matched)) in cases.into_iter().enumerate() {
        let mut input = lambda_config(&bus, &format!("case-{n}"));
        input["FilterConfiguration"] =
            json!({"Filters":[{"Scope":"DATA","Pattern":json!({"detail":pattern}).to_string()}]});
        let subscriber = ok(&endpoint, "CreateSubscriber", input).await["SubscriberArn"].clone();
        let entries: Vec<_> = details
            .iter()
            .map(|detail| json!({"Source":"shop","DetailType":"Order","Detail":detail.to_string()}))
            .collect();
        ok(
            &endpoint,
            "PutEvents",
            json!({"EventBusArn":bus,"Entries":entries}),
        )
        .await;
        let event = invocation(&mut rx).await;
        let actual: Vec<_> = event
            .payload
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v["detail"].clone())
            .collect();
        let expected: Vec<_> = matched.iter().map(|i| details[*i].clone()).collect();
        assert_eq!(actual, expected, "case {n}");
        event.reply.send(axum::http::StatusCode::OK).unwrap();
        ok(
            &endpoint,
            "DeleteSubscriber",
            json!({"SubscriberArn":subscriber}),
        )
        .await;
    }
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(250), rx.recv())
            .await
            .is_err()
    );
    stop(server).await;
    stop(target_server).await;
}

#[tokio::test]
async fn publisher_finishes_its_queue_delivery_after_a_large_backlog() {
    let dir = Directory::new();
    let store = aws_mock::Store::open(&dir.0.join("state.sqlite")).unwrap();
    let ctx = aws_mock::Context {
        account: "111111111111".into(),
        region: "us-east-1".into(),
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    let bus = aws_mock::eventbridgev2::handle(
        &store,
        &ctx,
        "CreateEventBus",
        &json!({"Name":"backlog"}),
        None,
    )
    .await
    .unwrap()["EventBusArn"]
        .clone();
    aws_mock::eventbridgev2::handle(
        &store,
        &ctx,
        "CreateSubscriber",
        &config(&bus, "consumer"),
        None,
    )
    .await
    .unwrap();
    for _ in 0..6 {
        aws_mock::eventbridgev2::handle(
            &store,
            &ctx,
            "PutEvents",
            &json!({"EventBusArn":bus,"Entries":(0..100).map(entry).collect::<Vec<_>>()}),
            None,
        )
        .await
        .unwrap();
    }
    store
        .lock()
        .unwrap()
        .execute("UPDATE eventbridgev2_deliveries SET available=0", [])
        .unwrap();
    let sends = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter = sends.clone();
    let app = axum::Router::new().fallback(move |headers: axum::http::HeaderMap| {
        let counter = counter.clone();
        async move {
            if headers["x-amz-target"] == "AmazonSQS.GetQueueUrl" {
                axum::Json(json!({"QueueUrl":"http://127.0.0.1/111111111111/orders"}))
            } else {
                counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                axum::Json(json!({"MessageId":"acknowledged"}))
            }
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let publication = dir.0.join("endpoints.json");
    std::fs::write(
        &publication,
        json!({"services":{"sqs":format!("http://{}",listener.local_addr().unwrap())}}).to_string(),
    )
    .unwrap();
    let target = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let discovery = Discovery::new(&publication).unwrap();
    aws_mock::eventbridgev2::handle(
        &store,
        &ctx,
        "PutEvents",
        &json!({"EventBusArn":bus,"Entries":[entry(601)]}),
        Some(&discovery),
    )
    .await
    .unwrap();
    assert_eq!(sends.load(std::sync::atomic::Ordering::SeqCst), 601);
    assert_eq!(
        store
            .lock()
            .unwrap()
            .query_row("SELECT count(*) FROM eventbridgev2_deliveries", [], |r| r
                .get::<_, i64>(
                0
            ))
            .unwrap(),
        0
    );
    stop(target).await;
}

#[tokio::test]
async fn event_timestamps_round_milliseconds_before_truncating_seconds() {
    let dir = Directory::new();
    let (target, target_server, mut rx) = lambda_target().await;
    let publication = dir.0.join("endpoints.json");
    std::fs::write(
        &publication,
        json!({"services":{"lambda":target}}).to_string(),
    )
    .unwrap();
    let (endpoint, server) = start(
        &dir.0.join("state.sqlite"),
        Some(Discovery::new(&publication).unwrap()),
    )
    .await;
    let bus = ok(&endpoint, "CreateEventBus", json!({"Name":"times"})).await["EventBusArn"].clone();
    let mut input = lambda_config(&bus, "consumer");
    input["StartingPosition"] = json!("POINT_IN_TIME");
    input["PointInTimeConfiguration"] =
        json!({"PointType":"TIMESTAMP","StartingPoint":1.0009,"EndPoint":2.9999});
    let subscriber = ok(&endpoint, "CreateSubscriber", input).await;
    assert_eq!(
        subscriber["PointInTimeConfiguration"],
        json!({"PointType":"TIMESTAMP","StartingPoint":1.001,"EndPoint":3.0})
    );
    let times = [0.9999, -0.0009, -0.0005, -0.0004];
    let entries: Vec<_> = times
        .iter()
        .map(|time| {
            let mut v = entry(1);
            v["Time"] = json!(time);
            v
        })
        .collect();
    ok(
        &endpoint,
        "PutEvents",
        json!({"EventBusArn":bus,"Entries":entries}),
    )
    .await;
    let request = invocation(&mut rx).await;
    let actual: Vec<_> = request
        .payload
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["time"].as_str().unwrap())
        .collect();
    assert_eq!(
        actual,
        [
            "1970-01-01T00:00:01Z",
            "1969-12-31T23:59:59Z",
            "1970-01-01T00:00:00Z",
            "1970-01-01T00:00:00Z"
        ]
    );
    request.reply.send(axum::http::StatusCode::OK).unwrap();
    let mut invalid = entry(2);
    invalid["Time"] = json!(1e300);
    rejected(
        &endpoint,
        "PutEvents",
        json!({"EventBusArn":bus,"Entries":[entry(2),invalid]}),
        400,
        "InvalidInputException",
    )
    .await;
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(200), rx.recv())
            .await
            .is_err()
    );
    stop(server).await;
    stop(target_server).await;
}
