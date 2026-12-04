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
                .join(format!("log-classes-{}", uuid::Uuid::new_v4())),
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
#[test]
fn classes_preserve_events_and_configuration_through_restart_and_legacy_reads() {
    let directory = Directory::new();
    let store = directory.open();
    let cases = [
        ("omitted", None),
        ("null", Some(Value::Null)),
        ("standard", Some(json!("STANDARD"))),
        ("infrequent", Some(json!("INFREQUENT_ACCESS"))),
        ("delivery", Some(json!("DELIVERY"))),
        ("legacy", None),
    ];
    let timestamp = chrono::Utc::now().timestamp_millis();
    for (name, class) in &cases {
        let mut input = json!({"logGroupName":name,"tags":{"purpose":"development"}});
        if let Some(class) = class {
            input["logGroupClass"] = class.clone();
        }
        call(&store, "CreateLogGroup", input);
        call(
            &store,
            "CreateLogStream",
            json!({"logGroupName":name,"logStreamName":"output"}),
        );
        call(
            &store,
            "PutLogEvents",
            json!({"logGroupName":name,"logStreamName":"output","logEvents":[{"timestamp":timestamp,"message":"persistent output"}]}),
        );
        call(
            &store,
            "PutRetentionPolicy",
            json!({"logGroupName":name,"retentionInDays":7}),
        );
    }
    store.lock().unwrap().execute("UPDATE logs_groups SET document=json_remove(document,'$.logGroupClass') WHERE name='legacy'", []).unwrap();
    drop(store);
    let store = directory.open();
    for (name, class) in &cases {
        let expected = class.as_ref().and_then(Value::as_str).unwrap_or("STANDARD");
        let groups = call(
            &store,
            "DescribeLogGroups",
            json!({"logGroupNamePrefix":name,"logGroupClass":expected}),
        );
        assert_eq!(groups["logGroups"].as_array().unwrap().len(), 1);
        assert_eq!(groups["logGroups"][0]["logGroupClass"], expected);
        assert_eq!(groups["logGroups"][0]["retentionInDays"], 7);
        assert_eq!(groups["logGroups"][0]["storedBytes"], 17);
        assert_eq!(
            call(
                &store,
                "GetLogEvents",
                json!({"logGroupName":name,"logStreamName":"output"})
            )["events"][0]["message"],
            "persistent output"
        );
        assert_eq!(
            call(
                &store,
                "GetDataProtectionPolicy",
                json!({"logGroupIdentifier":name})
            ),
            json!({"logGroupIdentifier":name})
        );
    }
    assert_eq!(
        call(&store, "DescribeLogGroups", json!({"logGroupClass":null}))["logGroups"]
            .as_array()
            .unwrap()
            .len(),
        cases.len()
    );
    for (account, region) in [("222222222222", "us-east-1"), ("111111111111", "us-west-2")] {
        let mut other = ctx();
        other.account = account.into();
        other.region = region.into();
        assert_eq!(
            logs::handle(
                &store,
                &other,
                "DescribeLogGroups",
                &json!({"logGroupClass":"DELIVERY"})
            )
            .unwrap()["logGroups"],
            json!([])
        );
    }
    for (name, _) in cases {
        call(&store, "DeleteLogGroup", json!({"logGroupName":name}));
    }
    assert_eq!(
        call(&store, "DescribeLogGroups", json!({}))["logGroups"],
        json!([])
    );
}
#[test]
fn class_validation_is_atomic_and_pagination_filters_before_limiting() {
    let directory = Directory::new();
    let store = directory.open();
    for action in ["CreateLogGroup", "DescribeLogGroups"] {
        for value in [
            json!(7),
            json!(true),
            json!([]),
            json!({}),
            json!("FOO"),
            json!("COLD"),
            json!(""),
            json!("standard"),
        ] {
            let error = logs::handle(
                &store,
                &ctx(),
                action,
                &json!({"logGroupName":"invalid","logGroupClass":value}),
            )
            .unwrap_err();
            assert_eq!(error.code, "InvalidParameterException");
            if let Some(value) = value.as_str() {
                assert_eq!(
                    error.message,
                    format!(
                        "1 validation error detected: Value '{value}' at 'logGroupClass' failed to satisfy constraint: Member must satisfy enum value set: [STANDARD, INFREQUENT_ACCESS, DELIVERY]"
                    )
                );
            } else {
                assert_eq!(error.message, "logGroupClass must be a string.");
            }
        }
    }
    assert_eq!(
        call(&store, "DescribeLogGroups", json!({}))["logGroups"],
        json!([])
    );
    for name in ["a", "b", "c", "d", "e"] {
        call(
            &store,
            "CreateLogGroup",
            json!({"logGroupName":name,"logGroupClass":if name=="b" || name=="d" {"INFREQUENT_ACCESS"} else {"STANDARD"}}),
        );
    }
    let first = call(
        &store,
        "DescribeLogGroups",
        json!({"logGroupClass":"INFREQUENT_ACCESS","limit":1}),
    );
    assert_eq!(first["logGroups"][0]["logGroupName"], "b");
    let second = call(
        &store,
        "DescribeLogGroups",
        json!({"logGroupClass":"INFREQUENT_ACCESS","limit":1,"nextToken":first["nextToken"]}),
    );
    assert_eq!(second["logGroups"][0]["logGroupName"], "d");
    assert!(second.get("nextToken").is_none());
    for class in [None, Some(json!("STANDARD")), Some(Value::Null)] {
        let mut input = json!({"nextToken":first["nextToken"]});
        if let Some(class) = class {
            input["logGroupClass"] = class;
        }
        assert_eq!(
            logs::handle(&store, &ctx(), "DescribeLogGroups", &input)
                .unwrap_err()
                .code,
            "InvalidParameterException"
        );
    }
    let all = call(&store, "DescribeLogGroups", json!({"limit":1}));
    assert_eq!(
        call(
            &store,
            "DescribeLogGroups",
            json!({"limit":1,"logGroupClass":null,"nextToken":all["nextToken"]})
        )["logGroups"][0]["logGroupName"],
        "b"
    );
    let all = call(
        &store,
        "DescribeLogGroups",
        json!({"limit":1,"logGroupClass":null}),
    );
    assert_eq!(
        call(
            &store,
            "DescribeLogGroups",
            json!({"limit":1,"nextToken":all["nextToken"]})
        )["logGroups"][0]["logGroupName"],
        "b"
    );
}
#[test]
fn empty_data_protection_read_matches_floci_aliases_and_missing_resources() {
    let directory = Directory::new();
    let store = directory.open();
    for (input, expected) in [
        (json!({}), json!({})),
        (
            json!({"logGroupName":null,"logGroupIdentifier":null}),
            json!({}),
        ),
        (
            json!({"logGroupIdentifier":"missing"}),
            json!({"logGroupIdentifier":"missing"}),
        ),
        (
            json!({"logGroupName":"preferred","logGroupIdentifier":"ignored"}),
            json!({"logGroupIdentifier":"preferred"}),
        ),
        (
            json!({"logGroupName":"  ","logGroupIdentifier":"fallback"}),
            json!({"logGroupIdentifier":"fallback"}),
        ),
        (
            json!({"logGroupIdentifier":"arn:aws:logs:us-east-1:111111111111:log-group:/app:*"}),
            json!({"logGroupIdentifier":"/app"}),
        ),
        (
            json!({"logGroupIdentifier":"arn:aws:logs:us-east-1:111111111111:log-group:/app"}),
            json!({"logGroupIdentifier":"/app"}),
        ),
        (json!({"logGroupName":7}), json!({"logGroupIdentifier":"7"})),
        (
            json!({"logGroupIdentifier":false}),
            json!({"logGroupIdentifier":"false"}),
        ),
        (
            json!({"logGroupIdentifier":{}}),
            json!({"logGroupIdentifier":""}),
        ),
    ] {
        assert_eq!(call(&store, "GetDataProtectionPolicy", input), expected);
    }
    call(
        &store,
        "PutAccountPolicy",
        json!({"policyType":"DATA_PROTECTION_POLICY","policyName":"mask","policyDocument":"{}"}),
    );
    assert_eq!(
        call(
            &store,
            "GetDataProtectionPolicy",
            json!({"logGroupName":"missing"})
        ),
        json!({"logGroupIdentifier":"missing"})
    );
    assert_eq!(
        call(&store, "DescribeLogGroups", json!({}))["logGroups"],
        json!([])
    );
}
#[test]
#[cfg(feature = "iam")]
fn data_protection_read_requires_current_group_grants() {
    use aws_mock::iam;
    let directory = Directory::new();
    let store = directory.open();
    let admin = ctx();
    let user =
        iam::handle(&store, &admin, "CreateUser", &json!({"UserName":"reader"})).unwrap()["User"]
            .clone();
    let mut caller = admin.clone();
    caller.identity =
        Some(json!({"Account":admin.account,"Arn":user["Arn"],"UserId":user["UserId"]}));
    let input = json!({"logGroupName":" ","logGroupIdentifier":"arn:aws:logs:us-east-1:111111111111:log-group:allowed:*"});
    assert_eq!(
        logs::handle(&store, &caller, "GetDataProtectionPolicy", &input)
            .unwrap_err()
            .code,
        "AccessDeniedException"
    );
    iam::handle(&store,&admin,"PutUserPolicy",&json!({"UserName":"reader","PolicyName":"access","PolicyDocument":json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"logs:GetDataProtectionPolicy","Resource":"arn:aws:logs:us-east-1:111111111111:log-group:allowed:*"}]}).to_string()})).unwrap();
    assert_eq!(
        logs::handle(&store, &caller, "GetDataProtectionPolicy", &input).unwrap(),
        json!({"logGroupIdentifier":"allowed"})
    );
    for input in [
        json!({}),
        json!({"logGroupName":"denied"}),
        json!({"logGroupName":"denied","logGroupIdentifier":"allowed"}),
    ] {
        assert_eq!(
            logs::handle(&store, &caller, "GetDataProtectionPolicy", &input)
                .unwrap_err()
                .code,
            "AccessDeniedException"
        );
    }
    assert_eq!(
        logs::handle(
            &store,
            &caller,
            "GetDataProtectionPolicy",
            &json!({"logGroupIdentifier":"arn:aws:logs:us-east-1:222222222222:log-group:allowed:*"})
        )
        .unwrap_err()
        .code,
        "ResourceNotFoundException"
    );
    iam::handle(
        &store,
        &admin,
        "DeleteUserPolicy",
        &json!({"UserName":"reader","PolicyName":"access"}),
    )
    .unwrap();
    assert_eq!(
        logs::handle(&store, &caller, "GetDataProtectionPolicy", &input)
            .unwrap_err()
            .code,
        "AccessDeniedException"
    );
}
