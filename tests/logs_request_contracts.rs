#![cfg(feature = "logs")]
use aws_mock::{Context, Store, logs};
use serde_json::{Value, json};
struct Directory(std::path::PathBuf);
impl Directory {
    fn new() -> Self {
        Self(
            std::env::current_dir()
                .unwrap()
                .join(".work")
                .join(format!("log-contracts-{}", uuid::Uuid::new_v4())),
        )
    }
    fn open(&self) -> Store {
        Store::open(&self.0.join("state.sqlite")).unwrap()
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn ctx() -> Context {
    Context {
        account: "111111111111".into(),
        region: "us-east-1".into(),
        endpoint: "http://localhost".into(),
        access_key: "111111111111".into(),
        identity: None,
    }
}
fn call(store: &Store, action: &str, input: Value) -> Value {
    logs::handle(store, &ctx(), action, &input).unwrap()
}
fn error(store: &Store, action: &str, input: Value, code: &str, message: &str) {
    let error = logs::handle(store, &ctx(), action, &input).unwrap_err();
    assert_eq!(error.code, code);
    assert_eq!(error.message, message);
    assert_eq!(error.status, axum::http::StatusCode::BAD_REQUEST);
}
#[test]
fn pagination_validation_keeps_scoped_cursors_and_restart_behavior() {
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
    let directory = Directory::new();
    let store = directory.open();
    for i in (0..52).rev() {
        call(
            &store,
            "CreateLogGroup",
            json!({"logGroupName":format!("group-{i:03}")}),
        );
    }
    for limit in [
        json!(1.5),
        json!(true),
        json!("one"),
        json!([]),
        json!({}),
        json!(2147483648i64),
        json!(-2147483649i64),
        serde_json::from_str("999999999999999999999").unwrap(),
    ] {
        error(
            &store,
            "DescribeLogGroups",
            json!({"limit":limit}),
            "InvalidParameterException",
            "limit must be an integer.",
        );
    }
    for (limit, constraint) in [
        (0, "greater than or equal to 1"),
        (-1, "greater than or equal to 1"),
        (51, "less than or equal to 50"),
    ] {
        error(
            &store,
            "DescribeLogGroups",
            json!({"limit":limit}),
            "InvalidParameterException",
            &format!(
                "1 validation error detected: Value '{limit}' at 'limit' failed to satisfy constraint: Member must have value {constraint}"
            ),
        );
    }
    let invalid = "The specified nextToken is invalid.";
    for value in [
        json!("bad!"),
        json!("d3Jvbmctb3BlcmF0aW9u"),
        json!(""),
        json!(123),
        json!({}),
        json!([]),
    ] {
        error(
            &store,
            "DescribeLogGroups",
            json!({"nextToken":value}),
            "InvalidParameterException",
            invalid,
        );
    }
    let first = call(
        &store,
        "DescribeLogGroups",
        json!({"logGroupNamePrefix":"group-","limit":null,"nextToken":null}),
    );
    assert_eq!(first["logGroups"].as_array().unwrap().len(), 50);
    assert_eq!(first["logGroups"][0]["logGroupName"], "group-000");
    let token = first["nextToken"].as_str().unwrap().to_owned();
    error(
        &store,
        "DescribeLogGroups",
        json!({"logGroupNamePrefix":"other","nextToken":token}),
        "InvalidParameterException",
        invalid,
    );
    let mut expired: Value =
        serde_json::from_slice(&URL_SAFE_NO_PAD.decode(&token).unwrap()).unwrap();
    expired["expires"] = json!(0);
    error(
        &store,
        "DescribeLogGroups",
        json!({"logGroupNamePrefix":"group-","nextToken":URL_SAFE_NO_PAD.encode(expired.to_string())}),
        "InvalidParameterException",
        invalid,
    );
    let mut other = ctx();
    other.region = "eu-west-1".into();
    assert_eq!(
        logs::handle(
            &store,
            &other,
            "DescribeLogGroups",
            &json!({"logGroupNamePrefix":"group-","nextToken":token})
        )
        .unwrap_err()
        .message,
        invalid
    );
    call(
        &store,
        "DeleteLogGroup",
        json!({"logGroupName":"group-049"}),
    );
    drop(store);
    let store = directory.open();
    let last = call(
        &store,
        "DescribeLogGroups",
        json!({"logGroupNamePrefix":"group-","nextToken":token}),
    );
    assert_eq!(
        last["logGroups"]
            .as_array()
            .unwrap()
            .iter()
            .map(|g| g["logGroupName"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec!["group-050", "group-051"]
    );
    assert!(last.get("nextToken").is_none());
    call(
        &store,
        "CreateLogStream",
        json!({"logGroupName":"group-000","logStreamName":"output"}),
    );
    error(
        &store,
        "DescribeLogStreams",
        json!({"logGroupName":"group-000","nextToken":"bad!"}),
        "InvalidParameterException",
        invalid,
    );
}
#[test]
fn missing_resources_are_distinct_and_precede_filter_or_event_validation() {
    let directory = Directory::new();
    let store = directory.open();
    let group = "The specified log group does not exist.";
    let stream = "The specified log stream does not exist.";
    let event = json!({"logGroupName":"app","logStreamName":"output","logEvents":[{"timestamp":chrono::Utc::now().timestamp_millis(),"message":"one"}]});
    error(
        &store,
        "PutLogEvents",
        event.clone(),
        "ResourceNotFoundException",
        group,
    );
    error(
        &store,
        "DescribeLogStreams",
        json!({"logGroupName":"app"}),
        "ResourceNotFoundException",
        group,
    );
    error(
        &store,
        "FilterLogEvents",
        json!({"logGroupName":"app","filterPattern":"["}),
        "ResourceNotFoundException",
        group,
    );
    call(&store, "CreateLogGroup", json!({"logGroupName":"app"}));
    error(
        &store,
        "PutLogEvents",
        event.clone(),
        "ResourceNotFoundException",
        stream,
    );
    error(
        &store,
        "GetLogEvents",
        json!({"logGroupName":"app","logStreamName":"output"}),
        "ResourceNotFoundException",
        stream,
    );
    call(
        &store,
        "CreateLogStream",
        json!({"logGroupName":"app","logStreamName":"output"}),
    );
    call(&store, "PutLogEvents", event);
    assert_eq!(
        call(&store, "FilterLogEvents", json!({"logGroupName":"app"}))["events"][0]["message"],
        "one"
    );
    for named_null in [false, true] {
        if named_null {
            call(&store, "CreateLogGroup", json!({"logGroupName":"null"}));
        }
        error(
            &store,
            "FilterLogEvents",
            json!({"filterPattern":"["}),
            "InvalidParameterException",
            "logGroupName or logGroupIdentifier is required.",
        );
    }
    call(
        &store,
        "DeleteLogStream",
        json!({"logGroupName":"app","logStreamName":"output"}),
    );
    error(
        &store,
        "GetLogEvents",
        json!({"logGroupName":"app","logStreamName":"output"}),
        "ResourceNotFoundException",
        stream,
    );
    call(&store, "DeleteLogGroup", json!({"logGroupName":"app"}));
    error(
        &store,
        "FilterLogEvents",
        json!({"logGroupName":"app"}),
        "ResourceNotFoundException",
        group,
    );
}
fn query(selector: &str, value: Value) -> Value {
    let now = chrono::Utc::now().timestamp();
    let mut input = json!({"startTime":now-60,"endTime":now+60,"queryString":"fields @message"});
    input[selector] = value;
    input
}
#[tokio::test]
async fn query_aliases_are_selector_specific_and_never_duplicate_events() {
    let directory = Directory::new();
    let store = std::sync::Arc::new(directory.open());
    call(&store, "CreateLogGroup", json!({"logGroupName":"app"}));
    call(
        &store,
        "CreateLogStream",
        json!({"logGroupName":"app","logStreamName":"output"}),
    );
    call(
        &store,
        "PutLogEvents",
        json!({"logGroupName":"app","logStreamName":"output","logEvents":[{"timestamp":chrono::Utc::now().timestamp_millis(),"message":"one"}]}),
    );
    let arn = "arn:aws:logs:us-east-1:111111111111:log-group:app";
    let id = call(
        &store,
        "StartQuery",
        query(
            "logGroupIdentifiers",
            json!(["app", arn, format!("{arn}:*"), format!("{arn}:")]),
        ),
    )["queryId"]
        .clone();
    let worker = logs::start_query_worker(&store);
    let response = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let response = call(&store, "GetQueryResults", json!({"queryId":id}));
            if response["status"] == "Complete" {
                break response;
            }
            assert!(
                response["status"] == "Scheduled" || response["status"] == "Running",
                "{response}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(response["statistics"]["recordsScanned"], 1);
    assert_eq!(response["results"].as_array().unwrap().len(), 1);
    let fields = response["results"][0].as_array().unwrap();
    assert_eq!(
        fields
            .iter()
            .find(|field| field["field"] == "@message")
            .unwrap()["value"],
        "one"
    );
    let pointer = &fields
        .iter()
        .find(|field| field["field"] == "@ptr")
        .unwrap()["value"];
    assert_eq!(
        call(&store, "GetLogRecord", json!({"logRecordPointer":pointer}))["logRecord"]["@message"],
        "one"
    );
    worker.abort();
    let _ = worker.await;
    for selector in ["logGroupName", "logGroupNames", "logGroupIdentifiers"] {
        for name in [
            "app:".to_owned(),
            format!("{arn}:*:"),
            format!("{arn}::"),
            "not-an-arn:log-group:app:".into(),
            arn.replace(":logs:", ":s3:"),
            arn.replace("111111111111", "222222222222"),
        ] {
            let value = if selector == "logGroupName" {
                json!(name)
            } else {
                json!([name])
            };
            error(
                &store,
                "StartQuery",
                query(selector, value),
                "ResourceNotFoundException",
                "The specified log group does not exist.",
            );
        }
        if selector != "logGroupIdentifiers" {
            let value = if selector == "logGroupName" {
                json!(format!("{arn}:"))
            } else {
                json!([format!("{arn}:")])
            };
            error(
                &store,
                "StartQuery",
                query(selector, value),
                "ResourceNotFoundException",
                "The specified log group does not exist.",
            );
        }
    }
    assert_eq!(
        store
            .lock()
            .unwrap()
            .query_row("SELECT count(*) FROM logs_queries", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        1
    );
}
#[test]
#[cfg(feature = "iam")]
fn query_authorization_uses_the_same_alias_rules_as_execution() {
    use aws_mock::iam;
    let directory = Directory::new();
    let store = directory.open();
    let admin = ctx();
    for name in ["app", "other"] {
        call(&store, "CreateLogGroup", json!({"logGroupName":name}));
    }
    let user =
        iam::handle(&store, &admin, "CreateUser", &json!({"UserName":"reader"})).unwrap()["User"]
            .clone();
    let mut caller = admin.clone();
    caller.identity =
        Some(json!({"Account":admin.account,"Arn":user["Arn"],"UserId":user["UserId"]}));
    let arn = "arn:aws:logs:us-east-1:111111111111:log-group:app";
    iam::handle(&store,&admin,"PutUserPolicy",&json!({"UserName":"reader","PolicyName":"queries","PolicyDocument":json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"logs:StartQuery","Resource":format!("{arn}:*")}]}).to_string()})).unwrap();
    for selector in ["logGroupName", "logGroupNames", "logGroupIdentifiers"] {
        for name in ["app".to_owned(), arn.to_owned(), format!("{arn}:*")] {
            let value = if selector == "logGroupName" {
                json!(name)
            } else {
                json!([name])
            };
            logs::handle(&store, &caller, "StartQuery", &query(selector, value)).unwrap();
        }
        for name in ["app:".to_owned(), format!("{arn}:*:"), format!("{arn}::")] {
            let value = if selector == "logGroupName" {
                json!(name)
            } else {
                json!([name])
            };
            assert_eq!(
                logs::handle(&store, &caller, "StartQuery", &query(selector, value))
                    .unwrap_err()
                    .code,
                "ResourceNotFoundException"
            );
        }
    }
    logs::handle(
        &store,
        &caller,
        "StartQuery",
        &query("logGroupIdentifiers", json!([format!("{arn}:")])),
    )
    .unwrap();
    assert_eq!(
        logs::handle(
            &store,
            &caller,
            "StartQuery",
            &query("logGroupNames", json!([format!("{arn}:")]))
        )
        .unwrap_err()
        .code,
        "ResourceNotFoundException"
    );
    assert_eq!(
        logs::handle(
            &store,
            &caller,
            "StartQuery",
            &query("logGroupIdentifiers", json!([format!("{arn}:"), "other"]))
        )
        .unwrap_err()
        .code,
        "AccessDeniedException"
    );
    iam::handle(
        &store,
        &admin,
        "DeleteUserPolicy",
        &json!({"UserName":"reader","PolicyName":"queries"}),
    )
    .unwrap();
    assert_eq!(
        logs::handle(
            &store,
            &caller,
            "StartQuery",
            &query("logGroupIdentifiers", json!([format!("{arn}:")]))
        )
        .unwrap_err()
        .code,
        "AccessDeniedException"
    );
}
