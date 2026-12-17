#![cfg(all(feature = "stepfunctions", feature = "sqs"))]
use aws_mock::{Context, Store, sqs, stepfunctions};
use serde_json::{Value, json};
use std::path::PathBuf;
struct Fixture {
    root: PathBuf,
    store: Store,
    ctx: Context,
}
impl Fixture {
    fn new() -> Self {
        let root = std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("redrive-{}", uuid::Uuid::new_v4()));
        let store = Store::open(&root.join("state.sqlite")).unwrap();
        let ctx = Context::from_request(
            &Default::default(),
            &"/".parse().unwrap(),
            "http://127.0.0.1:4566",
        );
        Self { root, store, ctx }
    }
    fn call(&self, action: &str, input: Value) -> Value {
        stepfunctions::handle(&self.store, &self.ctx, action, &input).unwrap()
    }
    fn machine(&self, definition: Value) -> String {
        self.call("CreateStateMachine",json!({"name":uuid::Uuid::new_v4().to_string(),"roleArn":"arn:aws:iam::000000000000:role/workflow","definition":definition.to_string()}))["stateMachineArn"].as_str().unwrap().into()
    }
    fn start(&self, machine: &str) -> String {
        self.call(
            "StartExecution",
            json!({"stateMachineArn":machine,"input":"{\"kept\":7}"}),
        )["executionArn"]
            .as_str()
            .unwrap()
            .into()
    }
    fn describe(&self, execution: &str) -> Value {
        self.call("DescribeExecution", json!({"executionArn":execution}))
    }
    fn finish(&self, execution: &str) -> Value {
        for _ in 0..20 {
            stepfunctions::tick(&self.store).unwrap();
            let doc = self.describe(execution);
            if doc["status"] != "RUNNING" {
                return doc;
            }
        }
        panic!("execution did not finish")
    }
    fn history(&self, execution: &str) -> Vec<Value> {
        self.call(
            "GetExecutionHistory",
            json!({"executionArn":execution,"maxResults":1000}),
        )["events"]
            .as_array()
            .unwrap()
            .clone()
    }
    fn mutate(&self, execution: &str, field: &str, value: Value) {
        let db = self.store.lock().unwrap();
        let raw: String = db
            .query_row(
                &format!("SELECT {field} FROM stepfunctions_executions WHERE arn=?1"),
                [execution],
                |r| r.get(0),
            )
            .unwrap();
        let mut doc: Value = serde_json::from_str(&raw).unwrap();
        for (k, v) in value.as_object().unwrap() {
            doc[k] = v.clone();
        }
        db.execute(
            &format!("UPDATE stepfunctions_executions SET {field}=?2 WHERE arn=?1"),
            rusqlite::params![execution, doc.to_string()],
        )
        .unwrap();
    }
    async fn queue(&self, name: &str) -> String {
        sqs::handle(
            &self.store,
            &tokio::sync::Notify::new(),
            &self.ctx,
            "CreateQueue",
            json!({"QueueName":name}),
        )
        .await
        .unwrap()["QueueUrl"]
            .as_str()
            .unwrap()
            .into()
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}
fn fail() -> Value {
    json!({"StartAt":"Failed","States":{"Failed":{"Type":"Fail","Error":"Temporary","Cause":"retry me"}}})
}

#[tokio::test]
async fn redrive_resumes_failed_task_preserves_snapshot_history_and_successful_effects() {
    let mut f = Fixture::new();
    let done = f.queue("done").await;
    let missing = done.replace("done", "missing");
    let definition = json!({"StartAt":"Completed","States":{
 "Completed":{"Type":"Task","Resource":"arn:aws:states:::sqs:sendMessage","Parameters":{"QueueUrl":done,"MessageBody":"once"},"ResultPath":null,"Assign":{"saved":42},"Next":"Failed"},
 "Failed":{"Type":"Task","Resource":"arn:aws:states:::sqs:sendMessage","Parameters":{"QueueUrl":missing,"MessageBody.$":"States.JsonToString($$.Execution)"},"ResultPath":null,"Next":"Done"},
 "Done":{"Type":"Pass","Parameters":{"kept.$":"$.kept","saved.$":"$saved","count.$":"$$.Execution.RedriveCount","redrive.$":"$$.Execution.RedriveTime","retry.$":"$$.State.RetryCount"},"End":true}}});
    let machine = f.machine(definition.clone());
    let execution = f.start(&machine);
    let failed = f.finish(&execution);
    assert_eq!(failed["status"], "FAILED");
    assert_eq!(failed["redriveStatus"], "REDRIVABLE");
    let before = f.history(&execution);
    assert_eq!(
        before
            .iter()
            .filter(|e| e["type"] == "TaskStateEntered")
            .count(),
        2
    );
    f.call(
        "UpdateStateMachine",
        json!({"stateMachineArn":machine,"definition":fail().to_string()}),
    );
    f.queue("missing").await;
    let first = f.call(
        "RedriveExecution",
        json!({"executionArn":execution,"clientToken":"recover"}),
    );
    assert_eq!(
        first,
        f.call(
            "RedriveExecution",
            json!({"executionArn":execution,"clientToken":"recover"})
        )
    );
    let running = f.describe(&execution);
    assert_eq!(running["redriveCount"], 1);
    assert_eq!(running["startDate"], failed["startDate"]);
    assert!(running.get("error").is_none());
    assert!(running.get("stopDate").is_none());
    // Reopen persistent state while the redrive is running.
    let old = std::mem::replace(
        &mut f.store,
        Store::open(&f.root.join("placeholder.sqlite")).unwrap(),
    );
    drop(old);
    f.store = Store::open(&f.root.join("state.sqlite")).unwrap();
    let complete = f.finish(&execution);
    assert_eq!(complete["status"], "SUCCEEDED");
    assert_eq!(complete["redriveStatus"], "NOT_REDRIVABLE");
    let output: Value = serde_json::from_str(complete["output"].as_str().unwrap()).unwrap();
    assert_eq!(output["kept"], 7);
    assert_eq!(output["saved"], 42);
    assert_eq!(output["count"], 1);
    assert_eq!(output["retry"], 0);
    assert!(output["redrive"].is_string());
    assert_eq!(
        f.call(
            "DescribeStateMachineForExecution",
            json!({"executionArn":execution})
        )["definition"],
        definition.to_string()
    );
    assert_eq!(
        first,
        f.call(
            "RedriveExecution",
            json!({"executionArn":execution,"clientToken":"recover"})
        )
    );
    let after = f.history(&execution);
    assert_eq!(&after[..before.len()], before.as_slice());
    assert_eq!(
        after
            .iter()
            .filter(|e| e["type"] == "TaskStateEntered"
                && e["stateEnteredEventDetails"]["name"] == "Completed")
            .count(),
        1
    );
    assert_eq!(
        after
            .iter()
            .filter(|e| e["type"] == "ExecutionRedriven")
            .count(),
        1
    );
    assert_eq!(
        after[before.len()]["executionRedrivenEventDetails"]["redriveCount"],
        1
    );
    assert_eq!(
        f.store
            .lock()
            .unwrap()
            .query_row("SELECT count(*) FROM messages", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        2
    );
    let rows: Vec<String> = {
        let db = f.store.lock().unwrap();
        let mut stmt = db
            .prepare("SELECT document FROM service_metric_pending")
            .unwrap();
        stmt.query_map([], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    };
    let metrics = rows
        .iter()
        .flat_map(|s| {
            serde_json::from_str::<Value>(s).unwrap()["MetricData"]
                .as_array()
                .unwrap()
                .clone()
        })
        .collect::<Vec<_>>();
    for (name, wanted) in [
        ("ExecutionsStarted", 1.0),
        ("ExecutionsRedriven", 1.0),
        ("ExecutionsSucceeded", 1.0),
        ("RedrivenExecutionsSucceeded", 1.0),
        ("ExecutionsFailed", 1.0),
    ] {
        let sum: f64 = metrics
            .iter()
            .filter(|m| m["MetricName"] == name)
            .map(|m| m["Value"].as_f64().unwrap())
            .sum();
        assert_eq!(sum, wanted, "{name}");
    }
    let logs: Vec<String> = {
        let db = f.store.lock().unwrap();
        let mut stmt = db
            .prepare("SELECT message FROM stepfunctions_log_events")
            .unwrap();
        stmt.query_map([], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    };
    assert!(
        logs.iter()
            .map(|raw| serde_json::from_str::<Value>(raw).unwrap())
            .any(|v| v["type"] == "ExecutionRedriven" && v["redrive_count"] == "1")
    );
}

#[test]
fn redrive_eligibility_idempotency_window_and_history_limit() {
    let f = Fixture::new();
    let machine = f.machine(fail());
    let execution = f.start(&machine);
    assert_eq!(
        stepfunctions::handle(
            &f.store,
            &f.ctx,
            "RedriveExecution",
            &json!({"executionArn":execution})
        )
        .unwrap_err()
        .code,
        "ExecutionNotRedrivable"
    );
    f.finish(&execution);
    for token in ["", "has space", &"x".repeat(65), "λ"] {
        assert_eq!(
            stepfunctions::handle(
                &f.store,
                &f.ctx,
                "RedriveExecution",
                &json!({"executionArn":execution,"clientToken":token})
            )
            .unwrap_err()
            .code,
            "ValidationException"
        );
    }
    let mut dates = Vec::new();
    for n in 0..11 {
        dates.push(f.call(
            "RedriveExecution",
            json!({"executionArn":execution,"clientToken":format!("token-{n}")}),
        ));
        f.finish(&execution);
    }
    assert_eq!(
        dates[1],
        f.call(
            "RedriveExecution",
            json!({"executionArn":execution,"clientToken":"token-1"})
        )
    );
    f.call(
        "RedriveExecution",
        json!({"executionArn":execution,"clientToken":"token-0"}),
    );
    f.finish(&execution);
    assert_eq!(f.describe(&execution)["redriveCount"], 12);
    f.mutate(
        &execution,
        "runtime",
        json!({"redriveTokens":[{"token":"expired","date":1}]}),
    );
    f.call(
        "RedriveExecution",
        json!({"executionArn":execution,"clientToken":"expired"}),
    );
    f.finish(&execution);
    assert_eq!(f.describe(&execution)["redriveCount"], 13);
    for change in [
        json!({"stopDate":1}),
        json!({"startDate":1}),
        json!({"redriveCount":1000}),
    ] {
        let current = f.describe(&execution);
        f.mutate(&execution, "document", change);
        assert_eq!(f.describe(&execution)["redriveStatus"], "NOT_REDRIVABLE");
        assert_eq!(
            stepfunctions::handle(
                &f.store,
                &f.ctx,
                "RedriveExecution",
                &json!({"executionArn":execution})
            )
            .unwrap_err()
            .code,
            "ExecutionNotRedrivable"
        );
        f.mutate(&execution, "document", current);
    }
    f.store
        .lock()
        .unwrap()
        .execute(
            "WITH RECURSIVE events(id) AS (SELECT COALESCE(MAX(id),0)+1 FROM stepfunctions_history WHERE execution=?1 UNION ALL SELECT id+1 FROM events WHERE id<24999) INSERT INTO stepfunctions_history(execution,id,document) SELECT ?1,id,'{}' FROM events",
            [&execution],
        )
        .unwrap();
    assert_eq!(
        stepfunctions::handle(
            &f.store,
            &f.ctx,
            "RedriveExecution",
            &json!({"executionArn":execution})
        )
        .unwrap_err()
        .code,
        "ExecutionNotRedrivable"
    );
    assert!(
        f.describe(&execution)["redriveStatusReason"]
            .as_str()
            .unwrap()
            .contains("history")
    );
    f.store
        .lock()
        .unwrap()
        .execute(
            "DELETE FROM stepfunctions_history WHERE execution=?1 AND id=24999",
            [&execution],
        )
        .unwrap();
    f.call("RedriveExecution", json!({"executionArn":execution}));
    assert_eq!(f.describe(&execution)["status"], "RUNNING");
    assert_eq!(f.finish(&execution)["status"], "FAILED");
    assert_eq!(
        f.describe(&execution)["error"],
        "States.HistoryLimitExceeded"
    );
}

#[test]
fn redrive_restarts_task_retry_budget_and_activity_timeout() {
    let f = Fixture::new();
    let activity = f.call("CreateActivity", json!({"name":"worker"}))["activityArn"].clone();
    let machine=f.machine(json!({"TimeoutSeconds":5,"StartAt":"Work","States":{"Work":{"Type":"Task","Resource":activity,"TimeoutSeconds":4,
 "Parameters":{"retry.$":"$$.State.RetryCount","redrive.$":"$$.Execution.RedriveCount"},"Retry":[{"ErrorEquals":["Temporary"],"MaxAttempts":1,"IntervalSeconds":1}],"End":true}}}));
    let execution = f.start(&machine);
    for retry in [0, 1] {
        f.store
            .lock()
            .unwrap()
            .execute(
                "UPDATE stepfunctions_executions SET available=0 WHERE arn=?1",
                [&execution],
            )
            .unwrap();
        stepfunctions::tick(&f.store).unwrap();
        let task = f.call("GetActivityTask", json!({"activityArn":activity}));
        assert!(!task["taskToken"].as_str().unwrap().is_empty());
        assert_eq!(
            serde_json::from_str::<Value>(task["input"].as_str().unwrap()).unwrap()["retry"],
            retry
        );
        f.call(
            "SendTaskFailure",
            json!({"taskToken":task["taskToken"],"error":"Temporary"}),
        );
        stepfunctions::tick(&f.store).unwrap();
    }
    assert_eq!(f.describe(&execution)["status"], "FAILED");
    let old = f.describe(&execution)["startDate"].as_f64().unwrap() - 60.0;
    f.mutate(&execution, "document", json!({"startDate":old}));
    f.store
        .lock()
        .unwrap()
        .execute(
            "UPDATE stepfunctions_executions SET created=?2 WHERE arn=?1",
            rusqlite::params![execution, old],
        )
        .unwrap();
    f.call("RedriveExecution", json!({"executionArn":execution}));
    stepfunctions::tick(&f.store).unwrap();
    let task = f.call("GetActivityTask", json!({"activityArn":activity}));
    assert!(!task["taskToken"].as_str().unwrap().is_empty());
    let input: Value = serde_json::from_str(task["input"].as_str().unwrap()).unwrap();
    assert_eq!(input, json!({"retry":0,"redrive":1}));
    f.call(
        "SendTaskFailure",
        json!({"taskToken":task["taskToken"],"error":"Temporary"}),
    );
    stepfunctions::tick(&f.store).unwrap();
    assert_eq!(f.describe(&execution)["status"], "RUNNING");
    f.store
        .lock()
        .unwrap()
        .execute(
            "UPDATE stepfunctions_executions SET available=0 WHERE arn=?1",
            [&execution],
        )
        .unwrap();
    stepfunctions::tick(&f.store).unwrap();
    let task = f.call("GetActivityTask", json!({"activityArn":activity}));
    assert_eq!(
        serde_json::from_str::<Value>(task["input"].as_str().unwrap()).unwrap()["retry"],
        1
    );
    f.call(
        "SendTaskSuccess",
        json!({"taskToken":task["taskToken"],"output":"{\"done\":true}"}),
    );
    assert_eq!(f.finish(&execution)["status"], "SUCCEEDED");
    assert_eq!(
        f.call(
            "ListExecutions",
            json!({"stateMachineArn":machine,"redriveFilter":"REDRIVEN"})
        )["executions"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        f.call(
            "ListExecutions",
            json!({"stateMachineArn":machine,"redriveFilter":"NOT_REDRIVEN"})
        )["executions"],
        json!([])
    );
}

#[test]
fn redrive_aborted_and_timed_out_activities_discards_old_task_handles() {
    for status in ["ABORTED", "TIMED_OUT"] {
        let f = Fixture::new();
        let activity = f.call("CreateActivity", json!({"name":"worker"}))["activityArn"].clone();
        let machine=f.machine(json!({"TimeoutSeconds":10,"StartAt":"Work","States":{"Work":{"Type":"Task","Resource":activity,"End":true}}}));
        let execution = f.start(&machine);
        stepfunctions::tick(&f.store).unwrap();
        let first = f.call("GetActivityTask", json!({"activityArn":activity}));
        if status == "ABORTED" {
            f.call("StopExecution", json!({"executionArn":execution}));
        } else {
            let old = f.describe(&execution)["startDate"].as_f64().unwrap() - 60.0;
            f.mutate(&execution, "document", json!({"startDate":old}));
            f.store
                .lock()
                .unwrap()
                .execute(
                    "UPDATE stepfunctions_executions SET created=?2,available=0 WHERE arn=?1",
                    rusqlite::params![execution, old],
                )
                .unwrap();
            stepfunctions::tick(&f.store).unwrap();
        }
        assert_eq!(f.describe(&execution)["status"], status);
        f.call("RedriveExecution", json!({"executionArn":execution}));
        stepfunctions::tick(&f.store).unwrap();
        let second = f.call("GetActivityTask", json!({"activityArn":activity}));
        assert_ne!(first["taskToken"], second["taskToken"]);
        assert!(!second["taskToken"].as_str().unwrap().is_empty());
        assert_eq!(
            stepfunctions::handle(
                &f.store,
                &f.ctx,
                "SendTaskSuccess",
                &json!({"taskToken":first["taskToken"],"output":"{}"})
            )
            .unwrap_err()
            .code,
            "TaskTimedOut"
        );
        f.call(
            "SendTaskSuccess",
            json!({"taskToken":second["taskToken"],"output":"{}"}),
        );
        assert_eq!(f.finish(&execution)["status"], "SUCCEEDED");
    }
}

#[test]
fn redrive_rejects_unsuccessful_branch_states_and_express_executions() {
    let f = Fixture::new();
    for state in [
        json!({"Type":"Parallel","Branches":[fail()],"End":true}),
        json!({"Type":"Map","ItemsPath":"$.items","Iterator":fail(),"End":true}),
    ] {
        let machine = f.machine(json!({"StartAt":"Branches","States":{"Branches":state}}));
        let execution = f.call(
            "StartExecution",
            json!({"stateMachineArn":machine,"input":"{\"items\":[1]}"}),
        )["executionArn"]
            .as_str()
            .unwrap()
            .to_owned();
        f.finish(&execution);
        assert!(
            f.describe(&execution)["redriveStatusReason"]
                .as_str()
                .unwrap()
                .contains("Map and Parallel")
        );
        let error = stepfunctions::handle(
            &f.store,
            &f.ctx,
            "RedriveExecution",
            &json!({"executionArn":execution}),
        )
        .unwrap_err();
        assert_eq!(error.code, "ExecutionNotRedrivable");
    }
    let machine=f.call("CreateStateMachine",json!({"name":"express","type":"EXPRESS","roleArn":"arn:aws:iam::000000000000:role/workflow","definition":fail().to_string()}))["stateMachineArn"].as_str().unwrap().to_owned();
    let execution = f.start(&machine);
    assert_eq!(
        stepfunctions::handle(
            &f.store,
            &f.ctx,
            "RedriveExecution",
            &json!({"executionArn":execution})
        )
        .unwrap_err()
        .code,
        "InvalidArn"
    );
}
