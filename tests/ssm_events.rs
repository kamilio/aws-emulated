#![cfg(feature = "ssm")]
use aws_mock::{Context, Store, ssm};
use serde_json::{Value, json};
use std::path::PathBuf;
struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        let path = std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("ssm-events-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn context() -> Context {
    Context {
        account: "111111111111".into(),
        region: "us-east-1".into(),
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    }
}
fn pending(store: &Store) -> Vec<Value> {
    store
        .lock()
        .unwrap()
        .prepare("SELECT document FROM ssm_events ORDER BY id")
        .unwrap()
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .map(|r| serde_json::from_str(&r.unwrap()).unwrap())
        .collect()
}
fn put(store: &Store, ctx: &Context, input: Value) -> Value {
    ssm::handle(store, ctx, "PutParameter", &input).unwrap()
}

#[test]
fn parameter_and_label_changes_emit_metadata_only_with_noop_suppression() {
    let dir = Directory::new();
    let store = Store::open(&dir.0.join("ssm.sqlite")).unwrap();
    let ctx = context();
    put(
        &store,
        &ctx,
        json!({"Name":"/app/password","Type":"String","Value":"never publish this","Description":"first"}),
    );
    ssm::handle(
        &store,
        &ctx,
        "LabelParameterVersion",
        &json!({"Name":"/app/password","Labels":["stable"]}),
    )
    .unwrap();
    ssm::handle(
        &store,
        &ctx,
        "LabelParameterVersion",
        &json!({"Name":"/app/password","Labels":["stable","aws:invalid"]}),
    )
    .unwrap();
    put(
        &store,
        &ctx,
        json!({"Name":"/app/password","Value":"also private","Overwrite":true,"Description":"second"}),
    );
    ssm::handle(
        &store,
        &ctx,
        "LabelParameterVersion",
        &json!({"Name":"/app/password","ParameterVersion":2,"Labels":["stable"]}),
    )
    .unwrap();
    ssm::handle(
        &store,
        &ctx,
        "LabelParameterVersion",
        &json!({"Name":"/app/password","ParameterVersion":1,"Labels":["old"]}),
    )
    .unwrap();
    ssm::handle(
        &store,
        &ctx,
        "UnlabelParameterVersion",
        &json!({"Name":"/app/password","ParameterVersion":1,"Labels":["old","absent"]}),
    )
    .unwrap();
    ssm::handle(
        &store,
        &ctx,
        "UnlabelParameterVersion",
        &json!({"Name":"/app/password","ParameterVersion":1,"Labels":["old"]}),
    )
    .unwrap();
    ssm::handle(&store,&ctx,"AddTagsToResource",&json!({"ResourceType":"Parameter","ResourceId":"/app/password","Tags":[{"Key":"owner","Value":"test"}]})).unwrap();
    ssm::handle(
        &store,
        &ctx,
        "DeleteParameter",
        &json!({"Name":"/app/password"}),
    )
    .unwrap();
    assert!(
        ssm::handle(
            &store,
            &ctx,
            "DeleteParameter",
            &json!({"Name":"/app/password"})
        )
        .is_err()
    );
    let rows = pending(&store);
    assert_eq!(rows.len(), 7);
    assert_eq!(
        rows.iter()
            .map(|v| v["detail"]["operation"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec![
            "Create",
            "LabelParameterVersion",
            "Update",
            "LabelParameterVersion",
            "LabelParameterVersion",
            "UnlabelParameterVersion",
            "Delete"
        ]
    );
    assert_eq!(rows[1]["detail"]["fromVersion"], "");
    assert_eq!(rows[1]["detail"]["toVersion"], "1");
    assert_eq!(rows[3]["detail"]["fromVersion"], "1");
    assert_eq!(rows[3]["detail"]["toVersion"], "2");
    assert_eq!(rows[4]["detail"]["description"], "first");
    assert_eq!(rows[5]["detail"]["labels"], json!(["old"]));
    assert_eq!(rows[5]["detail"]["fromVersion"], "1");
    assert_eq!(rows[5]["detail"]["toVersion"], "");
    assert_eq!(rows[6]["detail"]["description"], "second");
    let mut ids = std::collections::BTreeSet::new();
    for row in &rows {
        assert_eq!(row["source"], "aws.ssm");
        assert_eq!(row["detail-type"], "Parameter Store Change");
        assert_eq!(
            row["resources"],
            json!(["arn:aws:ssm:us-east-1:111111111111:parameter/app/password"])
        );
        assert!(ids.insert(row["id"].as_str().unwrap()));
        assert!(row["detail"].get("Value").is_none());
        assert!(!row.to_string().contains("private"));
        assert!(!row.to_string().contains("never publish"));
    }
    drop(store);
    let store = Store::open(&dir.0.join("ssm.sqlite")).unwrap();
    assert_eq!(pending(&store), rows);
    put(
        &store,
        &ctx,
        json!({"Name":"/app/password","Type":"String","Value":"recreated"}),
    );
    assert_eq!(
        pending(&store).last().unwrap()["detail"]["operation"],
        "Create"
    );
}

#[test]
fn failed_mutations_and_failed_event_writes_roll_back_together() {
    let dir = Directory::new();
    let store = Store::open(&dir.0.join("ssm.sqlite")).unwrap();
    let ctx = context();
    put(
        &store,
        &ctx,
        json!({"Name":"/atomic","Type":"String","Value":"old"}),
    );
    store.lock().unwrap().execute_batch("CREATE TRIGGER reject_event BEFORE INSERT ON ssm_events BEGIN SELECT RAISE(ABORT,'event write failure'); END").unwrap();
    for (operation, input) in [
        (
            "PutParameter",
            json!({"Name":"/atomic","Value":"new","Overwrite":true}),
        ),
        ("DeleteParameter", json!({"Name":"/atomic"})),
        ("DeleteParameters", json!({"Names":["missing","/atomic"]})),
        (
            "LabelParameterVersion",
            json!({"Name":"/atomic","Labels":["stable"]}),
        ),
    ] {
        assert!(
            ssm::handle(&store, &ctx, operation, &input).is_err(),
            "{operation}"
        );
    }
    let parameter = ssm::handle(&store, &ctx, "GetParameter", &json!({"Name":"/atomic"})).unwrap();
    assert_eq!(parameter["Parameter"]["Value"], "old");
    assert_eq!(parameter["Parameter"]["Version"], 1);
    assert_eq!(
        ssm::handle(
            &store,
            &ctx,
            "GetParameterHistory",
            &json!({"Name":"/atomic"})
        )
        .unwrap()["Parameters"][0]["Labels"],
        json!([])
    );
    store
        .lock()
        .unwrap()
        .execute_batch("DROP TRIGGER reject_event")
        .unwrap();
    assert!(
        ssm::handle(
            &store,
            &ctx,
            "PutParameter",
            &json!({"Name":"/atomic","Value":"invalid","Overwrite":true,"AllowedPattern":"[0-9]+"})
        )
        .is_err()
    );
    assert_eq!(pending(&store).len(), 1);
    put(
        &store,
        &ctx,
        json!({"Name":"/second","Type":"String","Value":"v"}),
    );
    let result = ssm::handle(
        &store,
        &ctx,
        "DeleteParameters",
        &json!({"Names":["/atomic","/second","missing"]}),
    )
    .unwrap();
    assert_eq!(result["InvalidParameters"], json!(["missing"]));
    assert_eq!(pending(&store).len(), 4);
    assert!(
        pending(&store)[2..]
            .iter()
            .all(|v| v["detail"]["operation"] == "Delete")
    );
}

#[cfg(all(feature = "eventbridge", feature = "sqs"))]
#[tokio::test]
async fn local_admission_and_acknowledgement_are_atomic() {
    let dir = Directory::new();
    let store = Store::open(&dir.0.join("state.sqlite")).unwrap();
    let ctx = context();
    aws_mock::sqs::handle(
        &store,
        &tokio::sync::Notify::new(),
        &ctx,
        "CreateQueue",
        json!({"QueueName":"events"}),
    )
    .await
    .unwrap();
    aws_mock::eventbridge::handle(
        &store,
        &ctx,
        "PutRule",
        &json!({"Name":"ssm","EventPattern":"{\"source\":[\"aws.ssm\"]}"}),
    )
    .unwrap();
    aws_mock::eventbridge::handle(&store,&ctx,"PutTargets",&json!({"Rule":"ssm","Targets":[{"Id":"queue","Arn":"arn:aws:sqs:us-east-1:111111111111:events"}]})).unwrap();
    put(
        &store,
        &ctx,
        json!({"Name":"/native","Type":"String","Value":"private"}),
    );
    store.lock().unwrap().execute_batch("CREATE TRIGGER reject_ack BEFORE DELETE ON ssm_events BEGIN SELECT RAISE(ABORT,'lost acknowledgement'); END").unwrap();
    assert!(ssm::events::deliver(&store).is_err());
    assert_eq!(pending(&store).len(), 1);
    assert_eq!(
        store
            .lock()
            .unwrap()
            .query_row("SELECT count(*) FROM eventbridge_deliveries", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
    store
        .lock()
        .unwrap()
        .execute_batch("DROP TRIGGER reject_ack")
        .unwrap();
    assert_eq!(ssm::events::deliver(&store).unwrap(), 1);
    assert!(pending(&store).is_empty());
    assert_eq!(aws_mock::eventbridge::tick(&store).unwrap(), 1);
    assert_eq!(
        store
            .lock()
            .unwrap()
            .query_row("SELECT count(*) FROM messages", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        1
    );
}

#[cfg(all(feature = "eventbridge", feature = "discovery"))]
#[tokio::test]
async fn independent_delivery_retries_original_ids_and_preserves_order_after_restart() {
    use aws_mock::discovery::Discovery;
    use axum::response::IntoResponse;
    use std::sync::Arc;
    let dir = Directory::new();
    let database = dir.0.join("ssm.sqlite");
    let store = Store::open(&database).unwrap();
    let ctx = context();
    // The real-process SDK check uses a source-only binary; exercise its persisted ownership here.
    store
        .lock()
        .unwrap()
        .execute(
            "INSERT INTO ssm_event_owners VALUES(?1,?2,'remote')",
            [&ctx.account, &ctx.region],
        )
        .unwrap();
    put(
        &store,
        &ctx,
        json!({"Name":"/ordered","Type":"String","Value":"one"}),
    );
    put(
        &store,
        &ctx,
        json!({"Name":"/ordered","Value":"two","Overwrite":true}),
    );
    ssm::handle(&store, &ctx, "DeleteParameter", &json!({"Name":"/ordered"})).unwrap();
    let original = pending(&store);
    let publication = dir.0.join("endpoints.json");
    std::fs::write(&publication, "{\"services\":{}}").unwrap();
    let discovery = Discovery::new(&publication).unwrap();
    assert_eq!(
        ssm::events::deliver_discovered(&store, Some(&discovery))
            .await
            .unwrap(),
        0
    );
    assert_eq!(pending(&store), original);
    drop(store);
    let store = Store::open(&database).unwrap();
    let target = Arc::new(Store::open(&dir.0.join("events.sqlite")).unwrap());
    let peer = target.clone();
    let received = Arc::new(std::sync::Mutex::new(Vec::<Value>::new()));
    let capture = received.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    std::fs::write(
        &publication,
        json!({"services":{"events":format!("http://{}",listener.local_addr().unwrap())}})
            .to_string(),
    )
    .unwrap();
    let router = axum::Router::new().fallback(
        move |headers: axum::http::HeaderMap, uri: axum::http::Uri, body: axum::body::Bytes| {
            let peer = peer.clone();
            let capture = capture.clone();
            async move {
                assert_eq!(headers["x-amz-target"], "AwsEmulatedEvents.PutSsmEvent");
                let event: Value = serde_json::from_slice(&body).unwrap();
                capture.lock().unwrap().push(event.clone());
                let ctx = Context::from_request(&headers, &uri, "");
                match aws_mock::eventbridge::put_ssm_event(&peer, &ctx, &event) {
                    Ok(v) => axum::Json(v).into_response(),
                    Err(e) => e.json_response(),
                }
            }
        },
    );
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    store.lock().unwrap().execute_batch("UPDATE ssm_events SET available=0; CREATE TRIGGER reject_ack BEFORE DELETE ON ssm_events BEGIN SELECT RAISE(ABORT,'lost ack'); END").unwrap();
    assert_eq!(
        ssm::events::deliver_discovered(&store, Some(&discovery))
            .await
            .unwrap(),
        0
    );
    store
        .lock()
        .unwrap()
        .execute_batch("DROP TRIGGER reject_ack; UPDATE ssm_events SET available=0")
        .unwrap();
    for _ in 0..3 {
        assert_eq!(
            ssm::events::deliver_discovered(&store, Some(&discovery))
                .await
                .unwrap(),
            1
        );
    }
    assert!(pending(&store).is_empty());
    assert_eq!(
        *received.lock().unwrap(),
        vec![
            original[0].clone(),
            original[0].clone(),
            original[1].clone(),
            original[2].clone()
        ]
    );
    assert_eq!(
        store
            .lock()
            .unwrap()
            .query_row("SELECT owner FROM ssm_event_owners", [], |r| r
                .get::<_, String>(0))
            .unwrap(),
        "remote"
    );
    let mut invalid = original[0].clone();
    invalid["detail"]["value"] = json!("must not publish");
    assert!(aws_mock::eventbridge::put_ssm_event(&target, &ctx, &invalid).is_err());
    invalid = original[0].clone();
    invalid["account"] = json!("222222222222");
    assert!(aws_mock::eventbridge::put_ssm_event(&target, &ctx, &invalid).is_err());
    task.abort();
    let _ = task.await;
}

#[cfg(feature = "discovery")]
#[tokio::test]
async fn a_slow_event_peer_does_not_hold_the_parameter_database_and_cancellation_retains_work() {
    use std::sync::Arc;
    let dir = Directory::new();
    let store = Arc::new(Store::open(&dir.0.join("ssm.sqlite")).unwrap());
    let ctx = context();
    store
        .lock()
        .unwrap()
        .execute(
            "INSERT INTO ssm_event_owners VALUES(?1,?2,'remote')",
            [&ctx.account, &ctx.region],
        )
        .unwrap();
    put(
        &store,
        &ctx,
        json!({"Name":"/slow","Type":"String","Value":"before"}),
    );
    let entered = Arc::new(tokio::sync::Semaphore::new(0));
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let ready = entered.clone();
    let gate = release.clone();
    let router = axum::Router::new().fallback(move || {
        let ready = ready.clone();
        let gate = gate.clone();
        async move {
            ready.add_permits(1);
            gate.acquire().await.unwrap().forget();
            axum::Json(json!({}))
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let publication = dir.0.join("endpoints.json");
    std::fs::write(
        &publication,
        json!({"services":{"events":format!("http://{}",listener.local_addr().unwrap())}})
            .to_string(),
    )
    .unwrap();
    let discovery = aws_mock::discovery::Discovery::new(&publication).unwrap();
    let peer = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let sender = store.clone();
    let delivery =
        tokio::spawn(
            async move { ssm::events::deliver_discovered(&sender, Some(&discovery)).await },
        );
    tokio::time::timeout(std::time::Duration::from_secs(2), entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let writer = store.clone();
    let mutation = tokio::task::spawn_blocking(move || {
        put(
            &writer,
            &context(),
            json!({"Name":"/slow","Value":"after","Overwrite":true}),
        )
    });
    let updated = tokio::time::timeout(std::time::Duration::from_secs(2), mutation).await;
    delivery.abort();
    let _ = delivery.await;
    release.add_permits(1);
    assert_eq!(updated.unwrap().unwrap()["Version"], 2);
    assert_eq!(pending(&store).len(), 2);
    peer.abort();
    let _ = peer.await;
}

#[test]
fn label_events_preserve_attachment_and_removal_order_without_duplicates() {
    let dir = Directory::new();
    let store = Store::open(&dir.0.join("ssm.sqlite")).unwrap();
    let ctx = context();
    put(
        &store,
        &ctx,
        json!({"Name":"/labels","Type":"String","Value":"private"}),
    );
    ssm::handle(
        &store,
        &ctx,
        "LabelParameterVersion",
        &json!({"Name":"/labels","Labels":["z","a","z","m"]}),
    )
    .unwrap();
    let rows = pending(&store);
    assert_eq!(
        rows[1..]
            .iter()
            .map(|v| v["detail"]["label"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec!["z", "a", "m"]
    );
    let response = ssm::handle(
        &store,
        &ctx,
        "UnlabelParameterVersion",
        &json!({"Name":"/labels","Labels":["m","absent","z","m"]}),
    )
    .unwrap();
    assert_eq!(response["RemovedLabels"], json!(["z", "m"]));
    assert_eq!(response["InvalidLabels"], json!(["absent"]));
    assert_eq!(
        pending(&store).last().unwrap()["detail"]["labels"],
        json!(["z", "m"])
    );
    assert_eq!(
        ssm::handle(
            &store,
            &ctx,
            "GetParameterHistory",
            &json!({"Name":"/labels"})
        )
        .unwrap()["Parameters"][0]["Labels"],
        json!(["a"])
    );
}

#[cfg(feature = "kms")]
#[test]
fn secure_parameter_events_exclude_plaintext_ciphertext_and_key_material() {
    let dir = Directory::new();
    let store = Store::open(&dir.0.join("ssm.sqlite")).unwrap();
    let ctx = context();
    put(
        &store,
        &ctx,
        json!({"Name":"/secure","Type":"SecureString","Value":"never-publish-this-password","Description":"credentials"}),
    );
    let encrypted = ssm::handle(&store, &ctx, "GetParameter", &json!({"Name":"/secure"})).unwrap()
        ["Parameter"]["Value"]
        .as_str()
        .unwrap()
        .to_owned();
    ssm::handle(&store, &ctx, "DeleteParameter", &json!({"Name":"/secure"})).unwrap();
    let rows = pending(&store);
    assert_eq!(rows.len(), 2);
    for (row, operation) in rows.iter().zip(["Create", "Delete"]) {
        assert_eq!(
            row["detail"],
            json!({"operation":operation,"name":"/secure","type":"SecureString","description":"credentials"})
        );
        assert!(!row.to_string().contains("never-publish-this-password"));
        assert!(!row.to_string().contains(&encrypted));
    }
}
