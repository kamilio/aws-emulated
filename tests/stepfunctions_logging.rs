#![cfg(feature = "stepfunctions")]
use aws_mock::{Context, Store, stepfunctions};
use serde_json::{Value, json};

#[test]
fn embedded_workflow_captures_logs_without_runtime_and_preserves_them_on_restart() {
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("workflow-logs-{}", uuid::Uuid::new_v4()));
    let database = directory.join("state.sqlite");
    let store = Store::open(&database).unwrap();
    let ctx = Context::from_request(&axum::http::HeaderMap::new(), &"/".parse().unwrap(), "");
    for kind in ["STANDARD", "EXPRESS"] {
        let machine = stepfunctions::handle(&store, &ctx, "CreateStateMachine", &json!({
            "name":kind,"type":kind,"roleArn":"arn:aws:iam::000000000000:role/workflows",
            "definition":json!({"StartAt":"Done","States":{"Done":{"Type":"Pass","End":true}}}).to_string()
        })).unwrap();
        stepfunctions::handle(
            &store,
            &ctx,
            "StartExecution",
            &json!({"stateMachineArn":machine["stateMachineArn"],"input":"{\"secret\":7}"}),
        )
        .unwrap();
    }
    stepfunctions::tick(&store).unwrap();
    drop(store);
    let store = Store::open(&database).unwrap();
    let db = rusqlite::Connection::open(&database).unwrap();
    let count = || {
        db.query_row("SELECT count(*) FROM stepfunctions_log_events", [], |r| {
            r.get::<_, i64>(0)
        })
        .unwrap()
    };
    assert_eq!(count(), 8);
    #[cfg(feature = "logs")]
    {
        db.execute_batch("CREATE TRIGGER reject_log_ack BEFORE DELETE ON stepfunctions_log_events BEGIN SELECT RAISE(ABORT,'ack failure'); END").unwrap();
        assert_eq!(stepfunctions::deliver_logs(&store).unwrap(), 0);
        assert_eq!(count(), 8);
        assert_eq!(
            aws_mock::logs::handle(&store, &ctx, "DescribeLogGroups", &json!({})).unwrap()["logGroups"],
            json!([])
        );
        db.execute_batch(
            "DROP TRIGGER reject_log_ack; UPDATE stepfunctions_execution_logs SET available=0",
        )
        .unwrap();
        assert_eq!(stepfunctions::deliver_logs(&store).unwrap(), 8);
        assert_eq!(count(), 0);
        assert_eq!(stepfunctions::deliver_logs(&store).unwrap(), 0);
        for kind in ["STANDARD", "EXPRESS"] {
            let result = aws_mock::logs::handle(
                &store,
                &ctx,
                "FilterLogEvents",
                &json!({"logGroupName":format!("/aws/vendedlogs/states/{kind}")}),
            )
            .unwrap();
            let events: Vec<Value> = result["events"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| serde_json::from_str(v["message"].as_str().unwrap()).unwrap())
                .collect();
            assert_eq!(events.len(), 4);
            assert_eq!(events[0]["type"], "ExecutionStarted");
            assert_eq!(events[3]["type"], "ExecutionSucceeded");
            assert!(!result.to_string().contains("secret"));
        }
    }
    #[cfg(not(feature = "logs"))]
    {
        assert_eq!(stepfunctions::deliver_logs(&store).unwrap(), 0);
        assert_eq!(count(), 8);
        let message: String = db
            .query_row(
                "SELECT message FROM stepfunctions_log_events ORDER BY id LIMIT 1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let event: Value = serde_json::from_str(&message).unwrap();
        assert_eq!(event["type"], "ExecutionStarted");
        assert!(!message.contains("secret"));
    }
    drop(db);
    drop(store);
    std::fs::remove_dir_all(directory).unwrap();
}
