#![cfg(all(feature = "stepfunctions", not(feature = "eventbridge")))]
use aws_mock::{Context, Store, stepfunctions};
use serde_json::{Value, json};

fn execute(store: &Store) -> Value {
    let ctx = Context::from_request(&axum::http::HeaderMap::new(), &"/".parse().unwrap(), "");
    let call = |action, input| stepfunctions::handle(store, &ctx, action, &input).unwrap();
    let definition = json!({"StartAt":"Done","States":{"Done":{"Type":"Pass","End":true}}});
    let arn = call("CreateStateMachine",json!({"name":"embedded","roleArn":"arn:aws:iam::000000000000:role/workflows","definition":definition.to_string()}))["stateMachineArn"].clone();
    let execution = call(
        "StartExecution",
        json!({"stateMachineArn":arn,"input":"{\"value\":7}"}),
    )["executionArn"]
        .clone();
    stepfunctions::tick(store).unwrap();
    assert_eq!(
        call("DescribeExecution", json!({"executionArn":execution}))["status"],
        "SUCCEEDED"
    );
    execution
}

#[test]
fn embedded_workflow_keeps_status_events_without_eventbridge_or_runtime() {
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("status-embedded-{}", uuid::Uuid::new_v4()));
    let database = directory.join("state.sqlite");
    let store = Store::open(&database).unwrap();
    execute(&store);
    assert_eq!(stepfunctions::deliver(&store).unwrap(), 0);
    drop(store);
    let store = Store::open(&database).unwrap();
    let db = rusqlite::Connection::open(&database).unwrap();
    assert_eq!(
        db.query_row("SELECT count(*) FROM stepfunctions_events", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        2
    );
    drop(db);
    drop(store);
    std::fs::remove_dir_all(directory).unwrap();
}

#[cfg(feature = "discovery")]
#[tokio::test]
async fn embedded_workflow_delivers_status_with_separate_discovery_worker() {
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("status-discovered-{}", uuid::Uuid::new_v4()));
    let store = Store::open(&directory.join("state.sqlite")).unwrap();
    let execution = execute(&store);
    let (sender, mut received) = tokio::sync::mpsc::unbounded_channel::<Value>();
    let router = axum::Router::new().route(
        "/",
        axum::routing::post(move |body: axum::body::Bytes| {
            let sender = sender.clone();
            async move {
                sender.send(serde_json::from_slice(&body).unwrap()).unwrap();
                axum::Json(json!({}))
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let publication = directory.join("endpoints.json");
    std::fs::write(
        &publication,
        json!({"services":{"events":format!("http://{address}")}}).to_string(),
    )
    .unwrap();
    let services = aws_mock::discovery::Discovery::new(publication).unwrap();
    for status in ["RUNNING", "SUCCEEDED"] {
        assert_eq!(
            stepfunctions::deliver_discovered(&store, &services)
                .await
                .unwrap(),
            1
        );
        let event = received.recv().await.unwrap();
        assert_eq!(event["detail"]["status"], status);
        assert_eq!(event["resources"], json!([execution]));
    }
    assert_eq!(
        stepfunctions::deliver_discovered(&store, &services)
            .await
            .unwrap(),
        0
    );
    server.abort();
    assert!(server.await.unwrap_err().is_cancelled());
    drop(store);
    std::fs::remove_dir_all(directory).unwrap();
}
