#![cfg(feature = "ecs")]
use aws_mock::{Context, Store, ecs};
use axum::{
    body::to_bytes,
    http::{Method, Uri},
};
use serde_json::{Value, json};
use std::sync::Arc;

async fn request(tasks: &ecs::Tasks, method: Method, token: &str, body: Value) -> (u16, Value) {
    let uri: Uri = format!("/api/{token}/task-protection/v1/state")
        .parse()
        .unwrap();
    let response = tasks
        .agent_request(&method, &uri, body.to_string().as_bytes())
        .unwrap();
    assert_eq!(response.headers()["cache-control"], "no-store");
    (
        response.status().as_u16(),
        serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap(),
    )
}

#[tokio::test]
async fn task_agent_protection_is_scoped_persistent_and_shared_with_the_ecs_api() {
    let root = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("ecs-agent-{}", uuid::Uuid::new_v4()));
    let file = root.join("state.sqlite");
    let store = Arc::new(Store::open(&file).unwrap());
    let ctx = Context {
        account: "123456789012".into(),
        region: "us-east-1".into(),
        endpoint: "http://127.0.0.1:4566".into(),
        identity: None,
        access_key: String::new(),
    };
    let cluster = ecs::handle(&store, &ctx, "CreateCluster", &json!({"clusterName":"app"}))
        .unwrap()["cluster"]["clusterArn"]
        .as_str()
        .unwrap()
        .to_owned();
    let arn = format!(
        "arn:aws:ecs:us-east-1:123456789012:task/app/{}",
        uuid::Uuid::new_v4().simple()
    );
    let token = "a".repeat(64);
    store.lock().unwrap().execute("INSERT INTO ecs_tasks(account,region,cluster,arn,document,internal) VALUES(?1,?2,?3,?4,?5,?6)",
        rusqlite::params![ctx.account,ctx.region,cluster,arn,
            json!({"taskArn":arn,"clusterArn":cluster,"lastStatus":"RUNNING","desiredStatus":"RUNNING"}).to_string(),
            json!({"serviceArn":"arn:aws:ecs:us-east-1:123456789012:service/app/worker","agentToken":token}).to_string()]).unwrap();
    let tasks = ecs::Tasks::new(store.clone(), "/nonexistent/docker".into(), &file).unwrap();
    let (status, value) = request(
        &tasks,
        Method::PUT,
        &token,
        json!({"ProtectionEnabled":true,"ExpiresInMinutes":10}),
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(value["protection"]["TaskArn"], arn);
    assert_eq!(value["protection"]["ProtectionEnabled"], true);
    assert!(
        chrono::DateTime::parse_from_rfc3339(
            value["protection"]["ExpirationDate"].as_str().unwrap()
        )
        .is_ok()
    );
    let read = || {
        ecs::handle(
            &store,
            &ctx,
            "GetTaskProtection",
            &json!({"cluster":"app","tasks":[arn]}),
        )
        .unwrap()
    };
    assert_eq!(read()["protectedTasks"][0]["protectionEnabled"], true);
    let before = read();
    for input in [
        json!({"ProtectionEnabled":"true"}),
        json!({"ProtectionEnabled":true,"ExpiresInMinutes":0}),
        json!({"ProtectionEnabled":true,"ExpiresInMinutes":2881}),
        json!({"ProtectionEnabled":false,"TaskArn":"another-task"}),
    ] {
        assert_eq!(request(&tasks, Method::PUT, &token, input).await.0, 400);
        assert_eq!(read(), before);
    }
    assert_eq!(
        request(
            &tasks,
            Method::PUT,
            &"b".repeat(64),
            json!({"ProtectionEnabled":false})
        )
        .await
        .0,
        403
    );
    assert_eq!(
        request(&tasks, Method::DELETE, &token, json!({})).await.0,
        405
    );
    drop(tasks);
    drop(store);
    let store = Arc::new(Store::open(&file).unwrap());
    let tasks = ecs::Tasks::new(store.clone(), "/nonexistent/docker".into(), &file).unwrap();
    assert_eq!(
        request(&tasks, Method::GET, &token, json!({})).await.1,
        value
    );
    ecs::handle(
        &store,
        &ctx,
        "UpdateTaskProtection",
        &json!({"cluster":"app","tasks":[arn],"protectionEnabled":false}),
    )
    .unwrap();
    let disabled = request(&tasks, Method::GET, &token, json!({})).await.1;
    assert_eq!(disabled["protection"]["ProtectionEnabled"], false);
    assert!(disabled["protection"].get("ExpirationDate").is_none());
    store
        .lock()
        .unwrap()
        .execute(
            "UPDATE ecs_tasks SET internal=json_set(internal,'$.protectionUntil',1)",
            [],
        )
        .unwrap();
    assert_eq!(
        request(&tasks, Method::GET, &token, json!({})).await.1,
        disabled
    );
    store
        .lock()
        .unwrap()
        .execute(
            "UPDATE ecs_tasks SET internal=json_remove(internal,'$.serviceArn')",
            [],
        )
        .unwrap();
    assert_eq!(
        request(
            &tasks,
            Method::PUT,
            &token,
            json!({"ProtectionEnabled":true})
        )
        .await
        .1["error"]["Code"],
        "TASK_NOT_VALID"
    );
    store
        .lock()
        .unwrap()
        .execute(
            "UPDATE ecs_tasks SET document=json_set(document,'$.lastStatus','STOPPED')",
            [],
        )
        .unwrap();
    assert_eq!(request(&tasks, Method::GET, &token, json!({})).await.0, 403);
    drop(tasks);
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}
