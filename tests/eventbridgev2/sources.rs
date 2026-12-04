use super::*;
#[cfg(feature = "eventbridge")]
use std::sync::Arc;
#[cfg(feature = "eventbridge")]
fn context() -> aws_mock::Context {
    aws_mock::Context {
        account: "111111111111".into(),
        region: "us-east-1".into(),
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    }
}
fn create_source(bus: &Value, name: &str) -> Value {
    json!({"Name":name,"ClientToken":format!("create-{name}"),"EventBusArn":bus,"Configuration":{"AwsServiceEventsConfiguration":{"AwsService":"aws.s3"}}})
}
#[cfg(feature = "eventbridge")]
async fn bridge(
    database: &Path,
    address: Option<&str>,
) -> (String, JoinHandle<()>, Arc<aws_mock::Store>) {
    use axum::response::IntoResponse;
    let store = Arc::new(aws_mock::Store::open(database).unwrap());
    let state = store.clone();
    let app = axum::Router::new().fallback(
        move |headers: axum::http::HeaderMap, uri: axum::http::Uri, body: axum::body::Bytes| {
            let store = state.clone();
            async move {
                let input: Value = serde_json::from_slice(&body).unwrap();
                let ctx = aws_mock::Context::from_request(&headers, &uri, "");
                let target = headers["x-amz-target"].to_str().unwrap();
                let result = if target == "AwsEmulatedEvents.PutV2Rule" {
                    aws_mock::eventbridge::managed::put_v2_rule(&store, &ctx, &input)
                } else {
                    aws_mock::eventbridge::handle(
                        &store,
                        &ctx,
                        target.rsplit('.').next().unwrap(),
                        &input,
                    )
                };
                match result {
                    Ok(value) => axum::Json(value).into_response(),
                    Err(error) => error.json_response(),
                }
            }
        },
    );
    let listener = tokio::net::TcpListener::bind(address.unwrap_or("127.0.0.1:0"))
        .await
        .unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    (
        endpoint,
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() }),
        store,
    )
}
#[tokio::test]
async fn failed_sources_validation_replay_pagination_and_orphans() {
    let dir = Directory::new();
    let database = dir.0.join("state.sqlite");
    let (endpoint, server) = start(&database, None).await;
    let bus =
        ok(&endpoint, "CreateEventBus", json!({"Name":"sources"})).await["EventBusArn"].clone();
    for pattern in [
        "[]",
        "broken",
        "{\"source\":[\"aws.s3\"]}",
        "{\"account\":[\"111111111111\"]}",
    ] {
        let mut input = create_source(&bus, "bad");
        input["Configuration"]["AwsServiceEventsConfiguration"]["Pattern"] = json!(pattern);
        rejected(
            &endpoint,
            "CreateEventSource",
            input,
            400,
            "InvalidInputException",
        )
        .await;
    }
    assert_eq!(
        ok(&endpoint, "ListEventSources", json!({})).await["EventSources"],
        json!([])
    );
    for n in 0..3 {
        let mut input = create_source(&bus, &format!("failed-{n}"));
        input["Configuration"]["AwsServiceEventsConfiguration"]["Pattern"] = json!("{}");
        rejected(
            &endpoint,
            "CreateEventSource",
            input.clone(),
            400,
            "InvalidInputException",
        )
        .await;
        rejected(
            &endpoint,
            "CreateEventSource",
            input.clone(),
            400,
            "InvalidInputException",
        )
        .await;
        input["Description"] = json!("changed");
        rejected(
            &endpoint,
            "CreateEventSource",
            input,
            409,
            "IdempotentParameterMismatchException",
        )
        .await;
    }
    let page = ok(
        &endpoint,
        "ListEventSources",
        json!({"EventBusArn":bus,"MaxResults":1}),
    )
    .await;
    let arn = page["EventSources"][0]["EventSourceArn"].clone();
    assert_eq!(page["EventSources"][0]["State"], "CREATE_FAILED");
    assert_eq!(page["EventSources"][0]["Type"], "AWS_SERVICE_EVENTS");
    ok(
        &endpoint,
        "UpdateEventSource",
        json!({"EventSourceArn":arn,"Description":"kept"}),
    )
    .await;
    ok(
        &endpoint,
        "TagResource",
        json!({"ResourceArn":arn,"Tags":{"team":"dev"}}),
    )
    .await;
    assert_eq!(
        ok(&endpoint, "ListTagsForResource", json!({"ResourceArn":arn})).await["Tags"],
        json!({"team":"dev"})
    );
    rejected(
        &endpoint,
        "ListEventSources",
        json!({"NextToken":page["NextToken"]}),
        400,
        "InvalidInputException",
    )
    .await;
    ok(
        &endpoint,
        "DeleteEventSource",
        json!({"EventSourceArn":arn}),
    )
    .await;
    let rest = ok(
        &endpoint,
        "ListEventSources",
        json!({"EventBusArn":bus,"NextToken":page["NextToken"]}),
    )
    .await;
    assert_eq!(rest["EventSources"].as_array().unwrap().len(), 2);
    let revoked = rest["EventSources"][0]["EventSourceArn"].clone();
    ok(&endpoint, "RevokeResource", json!({"Arn":revoked})).await;
    rejected(
        &endpoint,
        "UpdateEventSource",
        json!({"EventSourceArn":revoked,"Description":"denied"}),
        409,
        "InvalidStateException",
    )
    .await;
    rejected(
        &endpoint,
        "TagResource",
        json!({"ResourceArn":revoked,"Tags":{"team":"bad"}}),
        409,
        "InvalidStateException",
    )
    .await;
    ok(&endpoint, "DeleteEventBus", json!({"EventBusArn":bus})).await;
    stop(server).await;
    let (endpoint, server) = start(&database, None).await;
    rejected(
        &endpoint,
        "DescribeEventSource",
        json!({"EventSourceArn":revoked}),
        404,
        "ResourceNotFoundException",
    )
    .await;
    assert_eq!(
        ok(&endpoint, "ListEventSources", json!({})).await["EventSources"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    stop(server).await;
}

#[cfg(all(feature = "eventbridge", feature = "sqs"))]
#[tokio::test]
async fn independent_managed_rules_forward_real_service_events_and_deduplicate() {
    let dir = Directory::new();
    let database = dir.0.join("v2.sqlite");
    let (v1, v1task, v1store) = bridge(&dir.0.join("v1.sqlite"), None).await;
    let (queue, qtask) = subscriber_tests::queue_server(&dir.0.join("queue.sqlite"), None).await;
    let url=subscriber_tests::sqs(&queue,"CreateQueue",json!({"QueueName":"events"})).await["QueueUrl"].clone();
    let publication = dir.0.join("endpoints.json");
    std::fs::write(
        &publication,
        json!({"services":{"events":v1,"sqs":queue}}).to_string(),
    )
    .unwrap();
    let discovery = Discovery::new(&publication).unwrap();
    let (endpoint, server) = start(&database, Some(discovery.clone())).await;
    std::fs::write(
        &publication,
        json!({"services":{"events":v1,"sqs":queue,"eventsv2":endpoint}}).to_string(),
    )
    .unwrap();
    let bus = ok(
        &endpoint,
        "CreateEventBus",
        json!({"Name":"service-events"}),
    )
    .await["EventBusArn"]
        .clone();
    let subscriber=ok(&endpoint,"CreateSubscriber",json!({"Name":"consumer","EventBusArn":bus,"InvokeConfiguration":{"RoleArn":"arn:aws:iam::111111111111:role/events","TargetArn":"arn:aws:sqs:us-east-1:111111111111:events"},"Transformer":{"Type":"WITH_METADATA"}})).await["SubscriberArn"].clone();
    let source = ok(&endpoint, "CreateEventSource", create_source(&bus, "s3")).await;
    assert_eq!(source["State"], "ACTIVE");
    assert!(source.get("Configuration").is_none());
    let arn = source["EventSourceArn"].clone();
    let name = arn.as_str().unwrap().rsplit('/').next().unwrap();
    let rule =
        aws_mock::eventbridge::handle(&v1store, &context(), "DescribeRule", &json!({"Name":name}))
            .unwrap();
    assert_eq!(rule["ManagedBy"], "events.amazonaws.com");
    assert_eq!(
        serde_json::from_str::<Value>(rule["EventPattern"].as_str().unwrap()).unwrap(),
        json!({"source":["aws.s3"],"account":["111111111111"],"region":["us-east-1"]})
    );
    for action in ["EnableRule", "DisableRule", "DeleteRule"] {
        assert_eq!(
            aws_mock::eventbridge::handle(&v1store, &context(), action, &json!({"Name":name}))
                .unwrap_err()
                .code,
            "ManagedRuleException"
        );
    }
    assert_eq!(
        aws_mock::eventbridge::handle(
            &v1store,
            &context(),
            "PutRule",
            &json!({"Name":name,"EventPattern":"{\"source\":[\"other\"]}"})
        )
        .unwrap_err()
        .code,
        "ManagedRuleException"
    );
    assert_eq!(
        aws_mock::eventbridge::handle(
            &v1store,
            &context(),
            "TagResource",
            &json!({"ResourceARN":rule["Arn"],"Tags":[{"Key":"test","Value":"x"}]})
        )
        .unwrap_err()
        .code,
        "ManagedRuleException"
    );
    let second = ok(
        &endpoint,
        "CreateEventSource",
        create_source(&bus, "second"),
    )
    .await["EventSourceArn"]
        .clone();
    let event = json!({"version":"0","id":uuid::Uuid::new_v4().to_string(),"account":"111111111111","region":"us-east-1","source":"aws.s3","detail-type":"Object Created","time":"2026-12-04T00:00:00Z","resources":["arn:aws:s3:::bucket"],"detail":{"bucket":{"name":"bucket"},"object":{"key":"first"}}});
    aws_mock::eventbridge::put_s3_event(&v1store, &context(), &event).unwrap();
    assert_eq!(
        aws_mock::eventbridge::tick_discovered(&v1store, &discovery)
            .await
            .unwrap(),
        2
    );
    let received = subscriber_tests::sqs(
        &queue,
        "ReceiveMessage",
        json!({"QueueUrl":url,"WaitTimeSeconds":2,"MaxNumberOfMessages":10}),
    )
    .await;
    assert_eq!(received["Messages"].as_array().unwrap().len(), 1);
    let body: Value =
        serde_json::from_str(received["Messages"][0]["Body"].as_str().unwrap()).unwrap();
    assert_eq!(body["Data"], event);
    assert_eq!(body["SystemMetadata"]["EventGroupId"], event["id"]);
    assert_ne!(body["SystemMetadata"]["aws:EventId"], event["id"]);
    assert_eq!(body["SystemMetadata"]["aws:SequenceNumber"], "1");
    subscriber_tests::sqs(
        &queue,
        "DeleteMessage",
        json!({"QueueUrl":url,"ReceiptHandle":received["Messages"][0]["ReceiptHandle"]}),
    )
    .await;
    // Invalid updates persist failure/configuration while retaining the earlier rule.
    rejected(&endpoint,"UpdateEventSource",json!({"EventSourceArn":arn,"Configuration":{"AwsServiceEventsConfiguration":{"AwsService":"aws.states","Pattern":"{}"}}}),400,"InvalidInputException").await;
    assert_eq!(
        ok(
            &endpoint,
            "DescribeEventSource",
            json!({"EventSourceArn":arn})
        )
        .await["State"],
        "UPDATE_FAILED"
    );
    assert_eq!(
        aws_mock::eventbridge::handle(&v1store, &context(), "DescribeRule", &json!({"Name":name}))
            .unwrap()["EventPattern"],
        rule["EventPattern"]
    );
    // Queued events lose their authority if Force removes the managed rule.
    ok(&endpoint, "RevokeResource", json!({"Arn":second})).await;
    let mut pending = event.clone();
    pending["id"] = json!(uuid::Uuid::new_v4().to_string());
    aws_mock::eventbridge::put_s3_event(&v1store, &context(), &pending).unwrap();
    aws_mock::eventbridge::handle(
        &v1store,
        &context(),
        "RemoveTargets",
        &json!({"Rule":name,"Ids":[name],"Force":true}),
    )
    .unwrap();
    aws_mock::eventbridge::handle(
        &v1store,
        &context(),
        "DeleteRule",
        &json!({"Name":name,"Force":true}),
    )
    .unwrap();
    aws_mock::eventbridge::handle(
        &v1store,
        &context(),
        "PutRule",
        &json!({"Name":name,"EventPattern":"{\"source\":[\"aws.s3\"]}"}),
    )
    .unwrap();
    aws_mock::eventbridge::tick_discovered(&v1store, &discovery)
        .await
        .unwrap();
    assert!(
        subscriber_tests::sqs(
            &queue,
            "ReceiveMessage",
            json!({"QueueUrl":url,"WaitTimeSeconds":1})
        )
        .await
        .get("Messages")
        .is_none()
    );
    aws_mock::eventbridge::handle(&v1store, &context(), "DeleteRule", &json!({"Name":name}))
        .unwrap();
    // Removing a source cleans its rule; a delayed older revision cannot restore it.
    let receipt: String = v1store
        .lock()
        .unwrap()
        .query_row(
            "SELECT receipt FROM eventbridge_v2_rules WHERE source=?1",
            [arn.as_str().unwrap()],
            |r| r.get(0),
        )
        .unwrap();
    ok(
        &endpoint,
        "DeleteEventSource",
        json!({"EventSourceArn":arn}),
    )
    .await;
    aws_mock::eventbridge::managed::put_v2_rule(
        &v1store,
        &context(),
        &serde_json::from_str(&receipt).unwrap(),
    )
    .unwrap();
    assert!(
        aws_mock::eventbridge::handle(&v1store, &context(), "DescribeRule", &json!({"Name":name}))
            .is_err()
    );
    ok(&endpoint, "RevokeResource", json!({"Arn":second})).await;
    let mut later = event.clone();
    later["id"] = json!(uuid::Uuid::new_v4().to_string());
    aws_mock::eventbridge::put_s3_event(&v1store, &context(), &later).unwrap();
    aws_mock::eventbridge::tick_discovered(&v1store, &discovery)
        .await
        .unwrap();
    assert!(
        subscriber_tests::sqs(
            &queue,
            "ReceiveMessage",
            json!({"QueueUrl":url,"WaitTimeSeconds":1})
        )
        .await
        .get("Messages")
        .is_none()
    );
    ok(
        &endpoint,
        "DeleteSubscriber",
        json!({"SubscriberArn":subscriber}),
    )
    .await;
    ok(&endpoint, "DeleteEventBus", json!({"EventBusArn":bus})).await;
    stop(server).await;
    stop(v1task).await;
    stop(qtask).await;
}

#[cfg(feature = "eventbridge")]
#[tokio::test]
async fn pending_rule_changes_recover_after_outages_and_failed_acknowledgements() {
    let dir = Directory::new();
    let database = dir.0.join("v2.sqlite");
    let (v1, task, store) = bridge(&dir.0.join("v1.sqlite"), None).await;
    let publication = dir.0.join("endpoints.json");
    std::fs::write(&publication, json!({"services":{"events":v1}}).to_string()).unwrap();
    let discovery = Discovery::new(&publication).unwrap();
    let (endpoint, server) = start(&database, Some(discovery.clone())).await;
    let bus =
        ok(&endpoint, "CreateEventBus", json!({"Name":"recovery"})).await["EventBusArn"].clone();
    let db = rusqlite::Connection::open(&database).unwrap();
    db.execute_batch("CREATE TRIGGER fail_ack BEFORE DELETE ON eventbridgev2_source_changes BEGIN SELECT RAISE(ABORT,'failure'); END").unwrap();
    let request = create_source(&bus, "pending");
    rejected(
        &endpoint,
        "CreateEventSource",
        request.clone(),
        500,
        "InternalException",
    )
    .await;
    let source = ok(&endpoint, "ListEventSources", json!({})).await["EventSources"][0].clone();
    assert_eq!(source["State"], "CREATING");
    assert_eq!(
        store
            .lock()
            .unwrap()
            .query_row("SELECT count(*) FROM eventbridge_rules", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        1
    );
    db.execute_batch("DROP TRIGGER fail_ack").unwrap();
    assert_eq!(
        ok(&endpoint, "CreateEventSource", request).await["State"],
        "ACTIVE"
    );
    stop(task).await;
    drop(store);
    ok(
        &endpoint,
        "DeleteEventSource",
        json!({"EventSourceArn":source["EventSourceArn"]}),
    )
    .await;
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM eventbridgev2_source_changes",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        1
    );
    stop(server).await;
    let (_, server) = start(&database, Some(discovery)).await;
    let (_, task, store) = bridge(
        &dir.0.join("v1.sqlite"),
        Some(v1.strip_prefix("http://").unwrap()),
    )
    .await;
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if db
                .query_row(
                    "SELECT count(*) FROM eventbridgev2_source_changes",
                    [],
                    |r| r.get::<_, i64>(0),
                )
                .unwrap()
                == 0
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        store
            .lock()
            .unwrap()
            .query_row("SELECT count(*) FROM eventbridge_rules", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
    stop(server).await;
    stop(task).await;
}

#[cfg(feature = "eventbridge")]
#[tokio::test]
async fn local_forwarding_admission_and_acknowledgement_are_atomic() {
    let dir = Directory::new();
    let store = aws_mock::Store::open(&dir.0.join("shared.sqlite")).unwrap();
    let mut ctx = context();
    ctx.endpoint = "http://127.0.0.1:1".into();
    let bus = aws_mock::eventbridgev2::handle(
        &store,
        &ctx,
        "CreateEventBus",
        &json!({"Name":"local"}),
        None,
    )
    .await
    .unwrap()["EventBusArn"]
        .clone();
    let source = aws_mock::eventbridgev2::handle(
        &store,
        &ctx,
        "CreateEventSource",
        &create_source(&bus, "s3"),
        None,
    )
    .await
    .unwrap();
    aws_mock::eventbridgev2::handle(&store,&ctx,"CreateSubscriber",&json!({"Name":"lambda","EventBusArn":bus,"InvokeConfiguration":{"RoleArn":"arn:aws:iam::111111111111:role/events","TargetArn":"arn:aws:lambda:us-east-1:111111111111:function:consumer"}}),None).await.unwrap();
    let event = json!({"version":"0","id":uuid::Uuid::new_v4().to_string(),"account":ctx.account,"region":ctx.region,"source":"aws.s3","detail-type":"Object Created","time":"2026-12-04T00:00:00Z","resources":["arn:aws:s3:::bucket"],"detail":{"bucket":{"name":"bucket"},"object":{"key":"atomic"}}});
    aws_mock::eventbridge::put_s3_event(&store, &ctx, &event).unwrap();
    store.lock().unwrap().execute_batch("CREATE TRIGGER fail_v2_admission BEFORE INSERT ON eventbridgev2_deliveries BEGIN SELECT RAISE(ABORT,'failure'); END").unwrap();
    assert_eq!(aws_mock::eventbridge::tick(&store).unwrap(), 0);
    assert_eq!(
        store
            .lock()
            .unwrap()
            .query_row(
                "SELECT count(*) FROM eventbridgev2_seen_service_events",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        0
    );
    assert_eq!(
        store
            .lock()
            .unwrap()
            .query_row("SELECT count(*) FROM eventbridgev2_sequences", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
    store
        .lock()
        .unwrap()
        .execute_batch(
            "DROP TRIGGER fail_v2_admission; UPDATE eventbridge_deliveries SET available=0;",
        )
        .unwrap();
    assert_eq!(aws_mock::eventbridge::tick(&store).unwrap(), 1);
    assert_eq!(
        store
            .lock()
            .unwrap()
            .query_row("SELECT count(*) FROM eventbridgev2_deliveries", [], |r| r
                .get::<_, i64>(
                0
            ))
            .unwrap(),
        1
    );
    // The combined process also rechecks the live rule before queued admission.
    let name = source["EventSourceArn"]
        .as_str()
        .unwrap()
        .rsplit('/')
        .next()
        .unwrap();
    let mut pending = event.clone();
    pending["id"] = json!(uuid::Uuid::new_v4().to_string());
    aws_mock::eventbridge::put_s3_event(&store, &ctx, &pending).unwrap();
    aws_mock::eventbridge::handle(
        &store,
        &ctx,
        "RemoveTargets",
        &json!({"Rule":name,"Ids":[name],"Force":true}),
    )
    .unwrap();
    aws_mock::eventbridge::handle(
        &store,
        &ctx,
        "DeleteRule",
        &json!({"Name":name,"Force":true}),
    )
    .unwrap();
    aws_mock::eventbridge::handle(
        &store,
        &ctx,
        "PutRule",
        &json!({"Name":name,"EventPattern":"{\"source\":[\"aws.s3\"]}"}),
    )
    .unwrap();
    assert_eq!(aws_mock::eventbridge::tick(&store).unwrap(), 1);
    assert_eq!(
        store
            .lock()
            .unwrap()
            .query_row("SELECT count(*) FROM eventbridgev2_deliveries", [], |r| r
                .get::<_, i64>(
                0
            ))
            .unwrap(),
        1
    );
    aws_mock::eventbridge::handle(&store, &ctx, "DeleteRule", &json!({"Name":name})).unwrap();
    aws_mock::eventbridgev2::handle(&store,&ctx,"UpdateEventSource",&json!({"EventSourceArn":source["EventSourceArn"],"Configuration":{"AwsServiceEventsConfiguration":{"AwsService":"aws.s3"}}}),None).await.unwrap();
    // User-created targets with the source's bus cannot impersonate its managed rule.
    aws_mock::eventbridge::handle(
        &store,
        &ctx,
        "PutRule",
        &json!({"Name":"user","EventPattern":"{\"source\":[\"aws.s3\"]}"}),
    )
    .unwrap();
    aws_mock::eventbridge::handle(
        &store,
        &ctx,
        "PutTargets",
        &json!({"Rule":"user","Targets":[{"Id":"v2","Arn":bus}]}),
    )
    .unwrap();
    aws_mock::eventbridgev2::handle(
        &store,
        &ctx,
        "RevokeResource",
        &json!({"Arn":source["EventSourceArn"]}),
        None,
    )
    .await
    .unwrap();
    let mut event = event;
    event["id"] = json!(uuid::Uuid::new_v4().to_string());
    aws_mock::eventbridge::put_s3_event(&store, &ctx, &event).unwrap();
    assert_eq!(aws_mock::eventbridge::tick(&store).unwrap(), 1);
    assert_eq!(
        store
            .lock()
            .unwrap()
            .query_row("SELECT count(*) FROM eventbridgev2_deliveries", [], |r| r
                .get::<_, i64>(
                0
            ))
            .unwrap(),
        1
    );
}

#[cfg(feature = "eventbridge")]
#[tokio::test]
async fn deleting_a_source_during_remote_provisioning_cannot_resurrect_its_rule() {
    use axum::response::IntoResponse;
    let dir = Directory::new();
    let store = Arc::new(aws_mock::Store::open(&dir.0.join("bridge.sqlite")).unwrap());
    let entered = Arc::new(tokio::sync::Semaphore::new(0));
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let target = store.clone();
    let notify = entered.clone();
    let gate = release.clone();
    let router = axum::Router::new().fallback(
        move |headers: axum::http::HeaderMap, uri: axum::http::Uri, body: axum::body::Bytes| {
            let store = target.clone();
            let entered = notify.clone();
            let release = gate.clone();
            async move {
                let input: Value = serde_json::from_slice(&body).unwrap();
                if input["Deleted"] != true {
                    entered.add_permits(1);
                    release.acquire().await.unwrap().forget();
                }
                let ctx = aws_mock::Context::from_request(&headers, &uri, "");
                match aws_mock::eventbridge::managed::put_v2_rule(&store, &ctx, &input) {
                    Ok(v) => axum::Json(v).into_response(),
                    Err(e) => e.json_response(),
                }
            }
        },
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let publication = dir.0.join("endpoints.json");
    std::fs::write(
        &publication,
        json!({"services":{"events":format!("http://{}",listener.local_addr().unwrap())}})
            .to_string(),
    )
    .unwrap();
    let peer = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let (endpoint, server) = start(
        &dir.0.join("v2.sqlite"),
        Some(Discovery::new(&publication).unwrap()),
    )
    .await;
    let bus = ok(&endpoint, "CreateEventBus", json!({"Name":"race"})).await["EventBusArn"].clone();
    let address = endpoint.clone();
    let input = create_source(&bus, "late");
    let creating = tokio::spawn(async move { call(&address, "CreateEventSource", input).await });
    tokio::time::timeout(std::time::Duration::from_secs(3), entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let sources = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        ok(&endpoint, "ListEventSources", json!({})),
    )
    .await
    .unwrap();
    let arn = sources["EventSources"][0]["EventSourceArn"].clone();
    ok(
        &endpoint,
        "DeleteEventSource",
        json!({"EventSourceArn":arn}),
    )
    .await;
    release.add_permits(10);
    assert_eq!(creating.await.unwrap().0, 404);
    assert_eq!(
        store
            .lock()
            .unwrap()
            .query_row("SELECT count(*) FROM eventbridge_rules", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
    assert_eq!(
        ok(&endpoint, "ListEventSources", json!({})).await["EventSources"],
        json!([])
    );
    stop(server).await;
    stop(peer).await;
}
