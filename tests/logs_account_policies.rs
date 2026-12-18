#![cfg(feature = "logs")]
use aws_mock::{Context, Store, logs};
use serde_json::{Value, json};
use std::{
    path::PathBuf,
    sync::{Arc, Barrier},
};
struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        Self(
            std::env::current_dir()
                .unwrap()
                .join(".work")
                .join(format!("account-policies-{}", uuid::Uuid::new_v4())),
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
        identity: None,
        access_key: "111111111111".into(),
    }
}
fn call(store: &Store, action: &str, input: Value) -> Value {
    logs::handle(store, &ctx(), action, &input).unwrap()
}
fn request(kind: &str, name: &str, selection: Option<&str>) -> Value {
    let mut v = json!({"policyName":name,"policyType":kind,"policyDocument":"{}"});
    if kind == "FIELD_INDEX_POLICY" {
        v["policyDocument"] = json!(r#"{"Fields":["requestId"]}"#);
    }
    if let Some(selection) = selection {
        v["selectionCriteria"] = json!(selection);
    }
    v
}
fn put(store: &Store, kind: &str, name: &str, selection: Option<&str>) -> Value {
    call(store, "PutAccountPolicy", request(kind, name, selection))["accountPolicy"].clone()
}
fn describe(store: &Store, kind: &str) -> Value {
    call(store, "DescribeAccountPolicies", json!({"policyType":kind}))["accountPolicies"].clone()
}
fn error(store: &Store, action: &str, input: Value, code: &str) -> String {
    let e = logs::handle(store, &ctx(), action, &input).unwrap_err();
    assert_eq!(e.code, code);
    e.message
}
const TYPES: [&str; 5] = [
    "DATA_PROTECTION_POLICY",
    "SUBSCRIPTION_FILTER_POLICY",
    "TRANSFORMER_POLICY",
    "FIELD_INDEX_POLICY",
    "METRIC_EXTRACTION_POLICY",
];
#[test]
fn lifecycle_preserves_documents_and_scope_across_restart_and_deletion() {
    let dir = Directory::new();
    let store = dir.open();
    for kind in TYPES {
        let raw = if kind == "FIELD_INDEX_POLICY" {
            r#"{ "Fields": ["requestId"] }"#
        } else if kind == "TRANSFORMER_POLICY" {
            "[ {\"parseJSON\": {}} ]"
        } else {
            "{ \"marker\": \"雪 🦀\" }"
        };
        let mut input = request(kind, "same-name", None);
        input["policyDocument"] = json!(raw);
        input["scope"] = Value::Null;
        let policy = call(&store, "PutAccountPolicy", input)["accountPolicy"].clone();
        assert_eq!(policy["accountId"], ctx().account);
        assert_eq!(policy["scope"], "ALL");
        assert_eq!(policy["policyDocument"], raw);
        assert!(policy["lastUpdatedTime"].as_i64().unwrap() > 0);
        assert!(policy.get("selectionCriteria").is_none());
        assert_eq!(describe(&store, kind), json!([policy]));
        for (account, region) in [
            ("222222222222", "us-east-1"),
            ("111111111111", "us-west-2"),
            ("111111111111", "cn-north-1"),
        ] {
            let mut other = ctx();
            other.account = account.into();
            other.region = region.into();
            assert_eq!(
                logs::handle(
                    &store,
                    &other,
                    "DescribeAccountPolicies",
                    &json!({"policyType":kind})
                )
                .unwrap()["accountPolicies"],
                json!([])
            );
        }
    }
    put(
        &store,
        "SUBSCRIPTION_FILTER_POLICY",
        "same-name",
        Some("LogGroupName NOT IN [\"excluded\"]"),
    );
    assert_eq!(
        put(&store, "SUBSCRIPTION_FILTER_POLICY", "same-name", None)["selectionCriteria"],
        Value::Null
    );
    drop(store);
    let store = dir.open();
    for kind in TYPES {
        assert_eq!(describe(&store, kind).as_array().unwrap().len(), 1);
        call(
            &store,
            "DeleteAccountPolicy",
            json!({"policyName":"same-name","policyType":kind}),
        );
        assert_eq!(describe(&store, kind), json!([]));
        error(
            &store,
            "DeleteAccountPolicy",
            json!({"policyName":"same-name","policyType":kind}),
            "ResourceNotFoundException",
        );
        error(
            &store,
            "DescribeAccountPolicies",
            json!({"policyName":"same-name","policyType":kind}),
            "ResourceNotFoundException",
        );
    }
    drop(store);
    assert_eq!(
        describe(&dir.open(), "SUBSCRIPTION_FILTER_POLICY"),
        json!([])
    );
}
#[test]
fn quotas_recheck_updates_and_separate_field_index_scope_classes() {
    let dir = Directory::new();
    let store = dir.open();
    for kind in TYPES {
        put(&store, kind, "global", None);
        error(
            &store,
            "PutAccountPolicy",
            request(kind, "another", None),
            "LimitExceededException",
        );
        put(&store, kind, "global", None);
        call(
            &store,
            "DeleteAccountPolicy",
            json!({"policyType":kind,"policyName":"global"}),
        );
    }
    for (kind, limit, selection) in [
        ("TRANSFORMER_POLICY", 20, "LogGroupNamePrefix = '/apps/'"),
        (
            "METRIC_EXTRACTION_POLICY",
            5,
            "LogGroupNamePrefix IN [\"/apps/\"]",
        ),
    ] {
        for i in (0..limit).rev() {
            put(&store, kind, &format!("p-{i:02}"), Some(selection));
        }
        let rows = describe(&store, kind);
        assert_eq!(rows[0]["policyName"], "p-00");
        assert_eq!(rows.as_array().unwrap().len(), limit);
        error(
            &store,
            "PutAccountPolicy",
            request(kind, "overflow", Some(selection)),
            "LimitExceededException",
        );
        error(
            &store,
            "PutAccountPolicy",
            request(kind, "p-00", None),
            "LimitExceededException",
        );
        assert_eq!(describe(&store, kind), rows);
        put(&store, kind, "p-00", Some(selection));
    }
    let prefix = r#"LogGroupNamePrefix = '/DataSourceName/DataSourceType/'"#;
    let source = r#"DataSourceName = "LogGroupNamePrefix" AND DataSourceType = "events""#;
    for i in 0..20 {
        put(
            &store,
            "FIELD_INDEX_POLICY",
            &format!("prefix-{i}"),
            Some(prefix),
        );
        put(
            &store,
            "FIELD_INDEX_POLICY",
            &format!("source-{i}"),
            Some(source),
        );
    }
    assert_eq!(
        describe(&store, "FIELD_INDEX_POLICY")
            .as_array()
            .unwrap()
            .len(),
        40
    );
    for selection in [None, Some(prefix), Some(source)] {
        error(
            &store,
            "PutAccountPolicy",
            request("FIELD_INDEX_POLICY", "overflow", selection),
            "LimitExceededException",
        );
    }
    error(
        &store,
        "PutAccountPolicy",
        request("FIELD_INDEX_POLICY", "source-0", Some(prefix)),
        "LimitExceededException",
    );
    for i in 0..20 {
        call(
            &store,
            "DeleteAccountPolicy",
            json!({"policyType":"FIELD_INDEX_POLICY","policyName":format!("prefix-{i}")}),
        );
    }
    put(&store, "FIELD_INDEX_POLICY", "global", None);
    error(
        &store,
        "PutAccountPolicy",
        request("FIELD_INDEX_POLICY", "prefix", Some(prefix)),
        "LimitExceededException",
    );
}
#[test]
fn validation_matches_floci_selection_grammar_and_unicode_limits() {
    let dir = Directory::new();
    let store = dir.open();
    let base = request("SUBSCRIPTION_FILTER_POLICY", "valid", None);
    for change in [
        json!({"policyName":"aws/reserved"}),
        json!({"policyName":"\u{2003}"}),
        json!({"policyName":"🦀".repeat(129)}),
        json!({"policyType":"RETENTION_POLICY"}),
        json!({"policyDocument":"[]"}),
        json!({"policyDocument":"null"}),
        json!({"policyDocument":"invalid"}),
        json!({"policyDocument":" "}),
        json!({"policyDocument":json!({"x":"🦀".repeat(15357)}).to_string()}),
        json!({"scope":""}),
        json!({"scope":"GROUP"}),
    ] {
        let mut input = base.clone();
        input
            .as_object_mut()
            .unwrap()
            .extend(change.as_object().unwrap().clone());
        error(
            &store,
            "PutAccountPolicy",
            input,
            "InvalidParameterException",
        );
    }
    assert_eq!(describe(&store, "SUBSCRIPTION_FILTER_POLICY"), json!([]));
    let mut unicode = base.clone();
    unicode["policyName"] = json!("🦀".repeat(128));
    unicode["policyDocument"] = json!(format!("{{\"x\":\"{}\"}}", "🦀".repeat(15356)));
    assert_eq!(
        unicode["policyDocument"]
            .as_str()
            .unwrap()
            .encode_utf16()
            .count(),
        30720
    );
    call(&store, "PutAccountPolicy", unicode.clone());
    call(&store, "DeleteAccountPolicy", unicode);
    for (kind, selection) in [
        ("DATA_PROTECTION_POLICY", "LogGroupName NOT IN []"),
        ("SUBSCRIPTION_FILTER_POLICY", "LogGroupName IN []"),
        (
            "SUBSCRIPTION_FILTER_POLICY",
            "LogGroupName NOT IN [\n\"x\"]",
        ),
        ("TRANSFORMER_POLICY", "LogGroupName = '/apps/'"),
        ("FIELD_INDEX_POLICY", "DataSourceName = 'x'"),
        (
            "FIELD_INDEX_POLICY",
            "LogGroupNamePrefix = 'x' AND DataSourceName = 'x' AND DataSourceType = 'y'",
        ),
        ("METRIC_EXTRACTION_POLICY", "LogGroupName = 'x'"),
        ("METRIC_EXTRACTION_POLICY", "LogGroupName IN []"),
        ("METRIC_EXTRACTION_POLICY", "LogGroupName IN [1]"),
        ("METRIC_EXTRACTION_POLICY", r#"LogGroupName IN [" "]"#),
        ("METRIC_EXTRACTION_POLICY", "LogGroupName IN ['x']"),
    ] {
        error(
            &store,
            "PutAccountPolicy",
            request(kind, "invalid", Some(selection)),
            "InvalidParameterException",
        );
    }
    let too_many = format!("LogGroupName IN {}", json!(vec!["x"; 51]));
    error(
        &store,
        "PutAccountPolicy",
        request("METRIC_EXTRACTION_POLICY", "invalid", Some(&too_many)),
        "InvalidParameterException",
    );
    let multibyte = format!("LogGroupNamePrefix = '{}'", "雪".repeat(8534));
    assert!(multibyte.len() > 25600);
    error(
        &store,
        "PutAccountPolicy",
        request("TRANSFORMER_POLICY", "invalid", Some(&multibyte)),
        "InvalidParameterException",
    );
    put(
        &store,
        "SUBSCRIPTION_FILTER_POLICY",
        "empty",
        Some("LogGroupName NOT IN [unparsed]"),
    );
    put(
        &store,
        "METRIC_EXTRACTION_POLICY",
        "metrics",
        Some("LogGroupNamePrefix NOT IN [\n\"/apps/\"\n]"),
    );
    put(
        &store,
        "FIELD_INDEX_POLICY",
        "index",
        Some(r#"LogGroupNamePrefix = 'x\'DataSourceName DataSourceType'"#),
    );
    error(
        &store,
        "DescribeAccountPolicies",
        json!({"policyType":"SUBSCRIPTION_FILTER_POLICY","nextToken":"unissued"}),
        "InvalidParameterException",
    );
    assert_eq!(
        call(
            &store,
            "DescribeAccountPolicies",
            json!({"policyType":"SUBSCRIPTION_FILTER_POLICY","accountIdentifiers":[ctx().account]})
        )["accountPolicies"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert!(logs::handle(&store,&ctx(),"DescribeAccountPolicies",&json!({"policyType":"SUBSCRIPTION_FILTER_POLICY","accountIdentifiers":["222222222222"]})).is_err());
}
#[test]
fn concurrent_creates_respect_quota_and_failed_writes_preserve_policy() {
    let dir = Directory::new();
    let store = Arc::new(dir.open());
    let barrier = Arc::new(Barrier::new(8));
    let handles = (0..8)
        .map(|i| {
            let store = store.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                logs::handle(
                    &store,
                    &ctx(),
                    "PutAccountPolicy",
                    &request("SUBSCRIPTION_FILTER_POLICY", &format!("p-{i}"), None),
                )
            })
        })
        .collect::<Vec<_>>();
    let mut created = 0;
    for handle in handles {
        match handle.join().unwrap() {
            Ok(_) => created += 1,
            Err(e) => assert_eq!(e.code, "LimitExceededException"),
        }
    }
    assert_eq!(created, 1);
    let before = describe(&store, "SUBSCRIPTION_FILTER_POLICY");
    let name = before[0]["policyName"].as_str().unwrap();
    store.lock().unwrap().execute_batch("CREATE TRIGGER refuse_update BEFORE UPDATE ON logs_account_policies BEGIN SELECT RAISE(ABORT,'failed checkpoint'); END; CREATE TRIGGER refuse_delete BEFORE DELETE ON logs_account_policies BEGIN SELECT RAISE(ABORT,'failed checkpoint'); END;").unwrap();
    assert!(
        logs::handle(
            &store,
            &ctx(),
            "PutAccountPolicy",
            &request(
                "SUBSCRIPTION_FILTER_POLICY",
                name,
                Some("LogGroupName NOT IN []")
            )
        )
        .is_err()
    );
    assert!(
        logs::handle(
            &store,
            &ctx(),
            "DeleteAccountPolicy",
            &json!({"policyType":"SUBSCRIPTION_FILTER_POLICY","policyName":name})
        )
        .is_err()
    );
    assert_eq!(describe(&store, "SUBSCRIPTION_FILTER_POLICY"), before);
    store
        .lock()
        .unwrap()
        .execute_batch("DROP TRIGGER refuse_update; DROP TRIGGER refuse_delete;")
        .unwrap();
    drop(store);
    assert_eq!(describe(&dir.open(), "SUBSCRIPTION_FILTER_POLICY"), before);
}
#[cfg(feature = "iam")]
#[test]
fn account_administration_needs_current_global_and_type_permissions() {
    use aws_mock::iam;
    let dir = Directory::new();
    let store = dir.open();
    let root = ctx();
    let user =
        iam::handle(&store, &root, "CreateUser", &json!({"UserName":"admin"})).unwrap()["User"]
            .clone();
    let mut principal = root.clone();
    principal.identity =
        Some(json!({"Arn":user["Arn"],"UserId":user["UserId"],"Account":root.account}));
    let grant = |statements: Value| {
        iam::handle(&store,&root,"PutUserPolicy",&json!({"UserName":"admin","PolicyName":"access","PolicyDocument":json!({"Version":"2012-10-17","Statement":statements}).to_string()})).unwrap();
    };
    for (kind, put, read, delete) in [
        (
            "SUBSCRIPTION_FILTER_POLICY",
            "PutSubscriptionFilter",
            "DescribeSubscriptionFilters",
            "DeleteSubscriptionFilter",
        ),
        (
            "DATA_PROTECTION_POLICY",
            "PutDataProtectionPolicy",
            "GetDataProtectionPolicy",
            "DeleteDataProtectionPolicy",
        ),
        (
            "TRANSFORMER_POLICY",
            "PutTransformer",
            "GetTransformer",
            "DeleteTransformer",
        ),
        (
            "FIELD_INDEX_POLICY",
            "PutIndexPolicy",
            "DescribeIndexPolicies",
            "DeleteIndexPolicy",
        ),
    ] {
        for (operation, dependency) in [
            ("PutAccountPolicy", put),
            ("DescribeAccountPolicies", read),
            ("DeleteAccountPolicy", delete),
        ] {
            let input = request(kind, "policy", None);
            for actions in [
                json!([format!("logs:{operation}")]),
                json!([format!("logs:{dependency}")]),
            ] {
                grant(json!({"Effect":"Allow","Action":actions,"Resource":"*"}));
                assert_eq!(
                    logs::handle(&store, &principal, operation, &input)
                        .unwrap_err()
                        .code,
                    "AccessDeniedException"
                );
            }
            let allowed = json!({"Effect":"Allow","Action":[format!("logs:{operation}"),format!("logs:{dependency}")],"Resource":"*"});
            grant(
                json!([allowed,{"Effect":"Deny","Action":format!("logs:{dependency}"),"Resource":"*"}]),
            );
            assert_eq!(
                logs::handle(&store, &principal, operation, &input)
                    .unwrap_err()
                    .code,
                "AccessDeniedException"
            );
            grant(allowed);
            logs::handle(&store, &principal, operation, &input).unwrap();
        }
    }
}

#[test]
fn adding_account_policies_preserves_existing_log_events() {
    let dir = Directory::new();
    let store = dir.open();
    call(
        &store,
        "CreateLogGroup",
        json!({"logGroupName":"application"}),
    );
    call(
        &store,
        "CreateLogStream",
        json!({"logGroupName":"application","logStreamName":"worker"}),
    );
    let timestamp = chrono::Utc::now().timestamp_millis();
    call(
        &store,
        "PutLogEvents",
        json!({"logGroupName":"application","logStreamName":"worker","logEvents":[{"timestamp":timestamp,"message":"before upgrade"}]}),
    );
    // A database from before this feature has no account-policy table.
    store
        .lock()
        .unwrap()
        .execute_batch("DROP TABLE logs_account_policies")
        .unwrap();
    drop(store);
    let store = dir.open();
    put(&store, "DATA_PROTECTION_POLICY", "global", None);
    let input = json!({"logGroupName":"application","logStreamName":"worker","startFromHead":true});
    assert_eq!(
        call(&store, "GetLogEvents", input.clone())["events"][0]["message"],
        "before upgrade"
    );
    drop(store);
    let store = dir.open();
    assert_eq!(
        describe(&store, "DATA_PROTECTION_POLICY")[0]["policyName"],
        "global"
    );
    assert_eq!(
        call(&store, "GetLogEvents", input)["events"][0]["message"],
        "before upgrade"
    );
}

#[cfg(all(feature = "discovery", not(feature = "kinesis")))]
#[tokio::test]
async fn account_admission_rechecks_destination_and_concurrent_policy_changes() {
    fn scoped_call(store: &Store, ctx: &Context, action: &str, input: Value) -> Value {
        logs::handle(store, ctx, action, &input).unwrap()
    }
    use std::sync::Arc;
    use tokio::sync::Notify;
    for change in [
        "target",
        "recreate",
        "policy",
        "account",
        "account-recreate",
    ] {
        let dir = Directory::new();
        let store = Arc::new(dir.open());
        let sender = ctx();
        let mut owner = ctx();
        owner.account = "222222222222".into();
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let router = axum::Router::new().route(
            "/",
            axum::routing::post({
                let entered = entered.clone();
                let release = release.clone();
                move |headers: axum::http::HeaderMap| {
                    let entered = entered.clone();
                    let release = release.clone();
                    async move {
                        assert!(
                            headers["authorization"]
                                .to_str()
                                .unwrap()
                                .contains("Credential=222222222222/")
                        );
                        entered.notify_one();
                        release.notified().await;
                        axum::Json(json!({"StreamDescriptionSummary":{"StreamStatus":"ACTIVE"}}))
                    }
                }
            }),
        );
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let file = dir.0.join("endpoints.json");
        std::fs::write(
            &file,
            json!({"services":{"kinesis":format!("http://{address}")}}).to_string(),
        )
        .unwrap();
        let discovery = aws_mock::discovery::Discovery::new(file).unwrap();
        scoped_call(
            &store,
            &sender,
            "CreateLogGroup",
            json!({"logGroupName":"application"}),
        );
        let mut destination_request = json!({"destinationName":"central","targetArn":"arn:aws:kinesis:us-east-1:222222222222:stream/original","roleArn":"arn:aws:iam::222222222222:role/delivery"});
        let destination = logs::handle_discovered(
            &store,
            Some(&discovery),
            &owner,
            "PutDestination",
            &destination_request,
        )
        .await
        .unwrap()["destination"]
            .clone();
        let allow = json!({"destinationName":"central","accessPolicy":json!({"Statement":[{"Effect":"Allow","Principal":{"AWS":sender.account},"Action":"logs:PutSubscriptionFilter","Resource":destination["arn"]}]}).to_string()});
        scoped_call(&store, &owner, "PutDestinationPolicy", allow.clone());
        let original = json!({"policyName":"central","policyType":"SUBSCRIPTION_FILTER_POLICY","policyDocument":"{}"});
        scoped_call(&store, &sender, "PutAccountPolicy", original.clone());
        let pending = tokio::spawn({
            let store = store.clone();
            let discovery = discovery.clone();
            let sender = sender.clone();
            let request = json!({"policyName":"central","policyType":"SUBSCRIPTION_FILTER_POLICY","policyDocument":json!({"DestinationArn":destination["arn"],"FilterPattern":""}).to_string()});
            async move {
                logs::handle_discovered(
                    &store,
                    Some(&discovery),
                    &sender,
                    "PutAccountPolicy",
                    &request,
                )
                .await
            }
        });
        tokio::time::timeout(std::time::Duration::from_secs(5), entered.notified())
            .await
            .unwrap();
        match change {
            "target" => {
                destination_request["targetArn"] =
                    json!("arn:aws:kinesis:us-east-1:222222222222:stream/changed");
                logs::handle_discovered(
                    &store,
                    Some(&discovery),
                    &owner,
                    "PutDestination",
                    &destination_request,
                )
                .await
                .unwrap();
            }
            "recreate" => {
                scoped_call(
                    &store,
                    &owner,
                    "DeleteDestination",
                    json!({"destinationName":"central"}),
                );
                logs::handle_discovered(
                    &store,
                    Some(&discovery),
                    &owner,
                    "PutDestination",
                    &destination_request,
                )
                .await
                .unwrap();
                scoped_call(&store, &owner, "PutDestinationPolicy", allow);
            }
            "account" | "account-recreate" => {
                if change == "account-recreate" {
                    scoped_call(&store, &sender, "DeleteAccountPolicy", original.clone());
                }
                scoped_call(
                    &store,
                    &sender,
                    "PutAccountPolicy",
                    json!({"policyName":"central","policyType":"SUBSCRIPTION_FILTER_POLICY","policyDocument":"{\"marker\":\"concurrent\"}"}),
                );
            }
            _ => {
                scoped_call(
                    &store,
                    &owner,
                    "PutDestinationPolicy",
                    json!({"destinationName":"central","accessPolicy":"{}"}),
                );
            }
        }
        release.notify_one();
        let error = pending.await.unwrap().unwrap_err();
        assert_eq!(
            error.code,
            if change == "policy" {
                "AccessDeniedException"
            } else {
                "OperationAbortedException"
            },
            "{change}: {error}"
        );
        let policies = scoped_call(
            &store,
            &sender,
            "DescribeAccountPolicies",
            json!({"policyType":"SUBSCRIPTION_FILTER_POLICY"}),
        );
        assert_eq!(
            policies["accountPolicies"][0]["policyDocument"],
            if change.starts_with("account") {
                json!({"marker":"concurrent"}).to_string()
            } else {
                "{}".into()
            }
        );
        let bindings: i64 = store
            .lock()
            .unwrap()
            .query_row("SELECT count(*) FROM logs_subscription_filters", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(bindings, 0);
        server.abort();
        let _ = server.await;
    }
}
