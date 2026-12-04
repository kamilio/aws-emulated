#![cfg(all(feature = "logs", feature = "kinesis"))]
use aws_mock::{Context, Store, kinesis, logs};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use std::path::PathBuf;
struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        Self(
            std::env::current_dir()
                .unwrap()
                .join(".work")
                .join(format!("account-subs-{}", uuid::Uuid::new_v4())),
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
fn ctx(account: &str) -> Context {
    Context {
        account: account.into(),
        region: "us-east-1".into(),
        endpoint: "http://localhost".into(),
        identity: None,
        access_key: account.into(),
    }
}
fn call(store: &Store, ctx: &Context, action: &str, input: Value) -> Value {
    logs::handle(store, ctx, action, &input).unwrap()
}
fn stream(store: &Store, ctx: &Context, name: &str) -> String {
    kinesis::handle(
        store,
        ctx,
        "CreateStream",
        &json!({"StreamName":name,"ShardCount":1}),
    )
    .unwrap();
    format!(
        "arn:aws:kinesis:{}:{}:stream/{name}",
        ctx.region, ctx.account
    )
}
fn group(store: &Store, ctx: &Context, name: &str) {
    call(store, ctx, "CreateLogGroup", json!({"logGroupName":name}));
    call(
        store,
        ctx,
        "CreateLogStream",
        json!({"logGroupName":name,"logStreamName":"app"}),
    );
}
fn events(group: &str, message: &str) -> Value {
    json!({"logGroupName":group,"logStreamName":"app","logEvents":[{"timestamp":chrono::Utc::now().timestamp_millis(),"message":message}]})
}
fn put(store: &Store, ctx: &Context, name: &str, message: &str) {
    call(store, ctx, "PutLogEvents", events(name, message));
}
fn policy(ctx: &Context, target: &str, excluded: &[&str]) -> Value {
    json!({"policyName":"central","policyType":"SUBSCRIPTION_FILTER_POLICY","policyDocument":json!({"DestinationArn":target,"FilterPattern":"ERROR","RoleArn":format!("arn:aws:iam::{}:role/logs",ctx.account)}).to_string(),"selectionCriteria":format!("LogGroupName NOT IN {}",json!(excluded))})
}
fn records(store: &Store, ctx: &Context, name: &str) -> Vec<Value> {
    let token=kinesis::handle(store,ctx,"GetShardIterator",&json!({"StreamName":name,"ShardId":"shardId-000000000000","ShardIteratorType":"TRIM_HORIZON"})).unwrap()["ShardIterator"].clone();
    kinesis::handle(store, ctx, "GetRecords", &json!({"ShardIterator":token})).unwrap()["Records"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| {
            let bytes = STANDARD.decode(v["Data"].as_str().unwrap()).unwrap();
            serde_json::from_reader(flate2::read::GzDecoder::new(bytes.as_slice())).unwrap()
        })
        .collect()
}
fn pending(store: &Store) -> i64 {
    store
        .lock()
        .unwrap()
        .query_row("SELECT count(*) FROM logs_subscription_pending", [], |r| {
            r.get(0)
        })
        .unwrap()
}
#[test]
fn existing_and_future_groups_forward_additively_without_consuming_group_quota() {
    let dir = Directory::new();
    let store = dir.open();
    let ctx = ctx("111111111111");
    let target = stream(&store, &ctx, "target");
    group(&store, &ctx, "application");
    group(&store, &ctx, "excluded");
    put(&store, &ctx, "application", "ERROR before policy");
    call(
        &store,
        &ctx,
        "PutAccountPolicy",
        policy(&ctx, &target, &["excluded"]),
    );
    put(&store, &ctx, "application", "ERROR first");
    assert_eq!(
        call(
            &store,
            &ctx,
            "DescribeSubscriptionFilters",
            json!({"logGroupName":"application"})
        )["subscriptionFilters"],
        json!([])
    );
    for i in 0..5 {
        call(
            &store,
            &ctx,
            "PutSubscriptionFilter",
            json!({"logGroupName":"application","filterName":if i==0{"central".to_owned()}else{format!("group-{i}")},"filterPattern":if i==0{"ERROR"}else{"DEBUG"},"destinationArn":target,"roleArn":"arn:aws:iam::111111111111:role/logs"}),
        );
    }
    assert_eq!(
        call(
            &store,
            &ctx,
            "DescribeSubscriptionFilters",
            json!({"logGroupName":"application"})
        )["subscriptionFilters"]
            .as_array()
            .unwrap()
            .len(),
        5
    );
    group(&store, &ctx, "future");
    put(&store, &ctx, "application", "WARN ignored");
    put(&store, &ctx, "application", "ERROR additive");
    put(&store, &ctx, "future", "ERROR future");
    put(&store, &ctx, "excluded", "ERROR excluded");
    let foreign = super_context(&ctx, "222222222222", "us-east-1");
    group(&store, &foreign, "application");
    put(&store, &foreign, "application", "ERROR foreign");
    let regional = super_context(&ctx, "111111111111", "us-west-2");
    group(&store, &regional, "application");
    put(&store, &regional, "application", "ERROR other region");
    assert_eq!(pending(&store), 4);
    assert_eq!(logs::deliver_subscriptions(&store).unwrap(), 3);
    assert_eq!(logs::deliver_subscriptions(&store).unwrap(), 1);
    let rows = records(&store, &ctx, "target");
    assert_eq!(rows.len(), 4);
    for row in &rows {
        assert_eq!(row["owner"], ctx.account);
        assert_eq!(row["subscriptionFilters"], json!(["central"]));
    }
    assert_eq!(
        rows.iter()
            .filter(|v| v["logEvents"][0]["message"] == "ERROR additive")
            .count(),
        2
    );
    assert!(rows.iter().any(|v| v["logGroup"] == "future"));
}
fn super_context(ctx: &Context, account: &str, region: &str) -> Context {
    let mut v = ctx.clone();
    v.account = account.into();
    v.region = region.into();
    v
}
#[test]
fn updates_keep_queued_targets_exclusions_take_effect_and_deletion_cancels() {
    let dir = Directory::new();
    let store = dir.open();
    let ctx = ctx("111111111111");
    let old = stream(&store, &ctx, "old");
    let new = stream(&store, &ctx, "new");
    group(&store, &ctx, "app");
    call(&store, &ctx, "PutAccountPolicy", policy(&ctx, &old, &[]));
    put(&store, &ctx, "app", "ERROR old");
    call(
        &store,
        &ctx,
        "PutAccountPolicy",
        policy(&ctx, &new, &["app"]),
    );
    put(&store, &ctx, "app", "ERROR excluded");
    assert_eq!(pending(&store), 1);
    call(&store, &ctx, "PutAccountPolicy", policy(&ctx, &new, &[]));
    put(&store, &ctx, "app", "ERROR new");
    drop(store);
    let store = dir.open();
    assert_eq!(logs::deliver_subscriptions(&store).unwrap(), 2);
    assert_eq!(
        records(&store, &ctx, "old")[0]["logEvents"][0]["message"],
        "ERROR old"
    );
    assert_eq!(
        records(&store, &ctx, "new")[0]["logEvents"][0]["message"],
        "ERROR new"
    );
    put(&store, &ctx, "app", "ERROR queued");
    call(
        &store,
        &ctx,
        "PutAccountPolicy",
        json!({"policyName":"central","policyType":"SUBSCRIPTION_FILTER_POLICY","policyDocument":"{}"}),
    );
    put(&store, &ctx, "app", "ERROR disabled");
    assert_eq!(pending(&store), 1);
    assert_eq!(logs::deliver_subscriptions(&store).unwrap(), 1);
    call(&store, &ctx, "PutAccountPolicy", policy(&ctx, &new, &[]));
    put(&store, &ctx, "app", "ERROR cancelled");
    call(
        &store,
        &ctx,
        "DeleteAccountPolicy",
        json!({"policyName":"central","policyType":"SUBSCRIPTION_FILTER_POLICY"}),
    );
    assert_eq!(pending(&store), 0);
    assert_eq!(
        store
            .lock()
            .unwrap()
            .query_row(
                "SELECT count(*) FROM logs_subscription_filters WHERE name LIKE ':account:%'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        0
    );
    call(&store, &ctx, "PutAccountPolicy", policy(&ctx, &new, &[]));
    put(&store, &ctx, "app", "ERROR recreated");
    assert_eq!(logs::deliver_subscriptions(&store).unwrap(), 1);
    assert_eq!(records(&store, &ctx, "new").len(), 3);
}
#[test]
fn logical_destinations_keep_incarnation_and_cross_account_admission() {
    let dir = Directory::new();
    let store = dir.open();
    let sender = ctx("111111111111");
    let owner = ctx("222222222222");
    let first = stream(&store, &owner, "first");
    let second = stream(&store, &owner, "second");
    let destination = |target: &str| {
        call(&store,&owner,"PutDestination",json!({"destinationName":"receiver","targetArn":target,"roleArn":"arn:aws:iam::222222222222:role/logs"}))["destination"]["arn"].as_str().unwrap().to_owned()
    };
    let arn = destination(&first);
    let grant = |source: &str| {
        call(
            &store,
            &owner,
            "PutDestinationPolicy",
            json!({"destinationName":"receiver","accessPolicy":json!({"Version":"2012-10-17","Statement":{"Effect":"Allow","Principal":{"AWS":sender.account},"Action":"logs:PutSubscriptionFilter","Resource":arn,"Condition":{"ArnLike":{"aws:SourceArn":source}}}}).to_string()}),
        );
    };
    group(&store, &sender, "app");
    let mut request = policy(&sender, &arn, &[]);
    let mut document: Value =
        serde_json::from_str(request["policyDocument"].as_str().unwrap()).unwrap();
    document.as_object_mut().unwrap().remove("RoleArn");
    request["policyDocument"] = json!(document.to_string());
    grant("arn:aws:logs:us-east-1:111111111111:log-group:app");
    assert_eq!(
        logs::handle(&store, &sender, "PutAccountPolicy", &request)
            .unwrap_err()
            .code,
        "AccessDeniedException"
    );
    grant("arn:aws:logs:us-east-1:111111111111:log-group:*");
    call(&store, &sender, "PutAccountPolicy", request.clone());
    put(&store, &sender, "app", "ERROR first");
    destination(&second);
    put(&store, &sender, "app", "ERROR retarget");
    group(&store, &sender, "future");
    put(&store, &sender, "future", "ERROR future target");
    assert_eq!(logs::deliver_subscriptions(&store).unwrap(), 3);
    assert_eq!(records(&store, &owner, "first").len(), 1);
    assert_eq!(records(&store, &owner, "second").len(), 2);
    put(
        &store,
        &sender,
        "app",
        "ERROR cancelled by destination deletion",
    );
    call(
        &store,
        &owner,
        "DeleteDestination",
        json!({"destinationName":"receiver"}),
    );
    assert_eq!(pending(&store), 0);
    destination(&first);
    grant("arn:aws:logs:us-east-1:111111111111:log-group:*");
    put(&store, &sender, "app", "ERROR must not redirect");
    group(&store, &sender, "after");
    put(&store, &sender, "after", "ERROR no new binding");
    assert_eq!(pending(&store), 0);
    call(&store, &sender, "PutAccountPolicy", request);
    put(&store, &sender, "app", "ERROR rebound");
    assert_eq!(logs::deliver_subscriptions(&store).unwrap(), 1);
    assert_eq!(records(&store, &owner, "first")[1]["owner"], sender.account);
}
#[test]
fn failed_policy_or_ingestion_writes_roll_back_filters_events_and_batches() {
    let dir = Directory::new();
    let store = dir.open();
    let ctx = ctx("111111111111");
    let target = stream(&store, &ctx, "target");
    let new = stream(&store, &ctx, "new");
    group(&store, &ctx, "app");
    call(&store, &ctx, "PutAccountPolicy", policy(&ctx, &target, &[]));
    put(&store, &ctx, "app", "ERROR original");
    store.lock().unwrap().execute_batch("CREATE TRIGGER reject_policy BEFORE UPDATE ON logs_account_policies BEGIN SELECT RAISE(ABORT,'checkpoint'); END;").unwrap();
    assert!(logs::handle(&store, &ctx, "PutAccountPolicy", &policy(&ctx, &new, &[])).is_err());
    store.lock().unwrap().execute_batch("DROP TRIGGER reject_policy; CREATE TRIGGER reject_batch BEFORE INSERT ON logs_subscription_pending BEGIN SELECT RAISE(ABORT,'checkpoint'); END;").unwrap();
    assert!(
        logs::handle(
            &store,
            &ctx,
            "PutLogEvents",
            &events("app", "ERROR uncommitted")
        )
        .is_err()
    );
    assert_eq!(
        call(
            &store,
            &ctx,
            "GetLogEvents",
            json!({"logGroupName":"app","logStreamName":"app","startFromHead":true})
        )["events"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    store.lock().unwrap().execute_batch("DROP TRIGGER reject_batch; CREATE TRIGGER reject_delete BEFORE DELETE ON logs_account_policies BEGIN SELECT RAISE(ABORT,'checkpoint'); END;").unwrap();
    assert!(
        logs::handle(
            &store,
            &ctx,
            "DeleteAccountPolicy",
            &json!({"policyName":"central","policyType":"SUBSCRIPTION_FILTER_POLICY"})
        )
        .is_err()
    );
    assert_eq!(pending(&store), 1);
    store
        .lock()
        .unwrap()
        .execute_batch("DROP TRIGGER reject_delete")
        .unwrap();
    put(&store, &ctx, "app", "ERROR after rollback");
    assert_eq!(logs::deliver_subscriptions(&store).unwrap(), 1);
    assert_eq!(logs::deliver_subscriptions(&store).unwrap(), 1);
    assert_eq!(records(&store, &ctx, "target").len(), 2);
    assert!(records(&store, &ctx, "new").is_empty());
}
#[cfg(feature = "iam")]
#[test]
fn configured_subscription_requires_pass_role_and_destination_condition() {
    use aws_mock::iam;
    let dir = Directory::new();
    let store = dir.open();
    let root = ctx("111111111111");
    let target = stream(&store, &root, "target");
    let user =
        iam::handle(&store, &root, "CreateUser", &json!({"UserName":"admin"})).unwrap()["User"]
            .clone();
    let mut caller = root.clone();
    caller.identity =
        Some(json!({"Arn":user["Arn"],"UserId":user["UserId"],"Account":root.account}));
    let grant = |statements: Value| {
        iam::handle(&store,&root,"PutUserPolicy",&json!({"UserName":"admin","PolicyName":"access","PolicyDocument":json!({"Version":"2012-10-17","Statement":statements}).to_string()})).unwrap();
    };
    let allowed = json!({"Effect":"Allow","Action":["logs:PutAccountPolicy","logs:PutSubscriptionFilter"],"Resource":"*","Condition":{"ArnEquals":{"logs:DestinationArn":target}}});
    grant(json!([allowed]));
    let input = policy(&root, &target, &[]);
    assert_eq!(
        logs::handle(&store, &caller, "PutAccountPolicy", &input)
            .unwrap_err()
            .code,
        "AccessDeniedException"
    );
    grant(
        json!([allowed,{"Effect":"Allow","Action":"iam:PassRole","Resource":"arn:aws:iam::111111111111:role/logs","Condition":{"StringEquals":{"iam:PassedToService":"logs.amazonaws.com"}}}]),
    );
    logs::handle(&store, &caller, "PutAccountPolicy", &input).unwrap();
    let receiver = ctx("222222222222");
    let target = stream(&store, &receiver, "cross-account");
    let destination = call(&store, &receiver, "PutDestination", json!({"destinationName":"cross","targetArn":target,"roleArn":"arn:aws:iam::222222222222:role/logs","tags":{"blocked":"yes"}}))["destination"]["arn"].clone();
    call(
        &store,
        &receiver,
        "PutDestinationPolicy",
        json!({"destinationName":"cross","accessPolicy":json!({"Statement":{"Effect":"Allow","Principal":{"AWS":root.account},"Action":"logs:PutSubscriptionFilter","Resource":destination}}).to_string()}),
    );
    grant(json!([
        {"Effect":"Allow","Action":["logs:PutAccountPolicy","logs:PutSubscriptionFilter"],"Resource":"*"},
        {"Effect":"Deny","Action":"logs:PutSubscriptionFilter","Resource":destination,"Condition":{"StringEquals":{"aws:ResourceTag/blocked":"yes"}}}
    ]));
    let input = json!({"policyName":"central","policyType":"SUBSCRIPTION_FILTER_POLICY","policyDocument":json!({"DestinationArn":destination}).to_string()});
    assert_eq!(
        logs::handle(&store, &caller, "PutAccountPolicy", &input)
            .unwrap_err()
            .code,
        "AccessDeniedException"
    );
    call(
        &store,
        &receiver,
        "UntagResource",
        json!({"resourceArn":destination,"tagKeys":["blocked"]}),
    );
    logs::handle(&store, &caller, "PutAccountPolicy", &input).unwrap();
}

#[test]
fn upgrading_metadata_requires_explicit_binding_and_bad_updates_preserve_it() {
    let dir = Directory::new();
    let store = dir.open();
    let owner = ctx("111111111111");
    let target = stream(&store, &owner, "target");
    group(&store, &owner, "app");
    let input = policy(&owner, &target, &[]);
    call(&store, &owner, "PutAccountPolicy", input.clone());
    // Prior metadata-only policies must not acquire new forwarding side effects on startup.
    store
        .lock()
        .unwrap()
        .execute_batch("ALTER TABLE logs_account_policies DROP COLUMN subscription")
        .unwrap();
    drop(store);
    let store = dir.open();
    put(&store, &owner, "app", "ERROR before explicit rebind");
    assert_eq!(pending(&store), 0);
    call(&store, &owner, "PutAccountPolicy", input.clone());
    for change in [
        json!({"DestinationArn":"arn:aws:kinesis:us-east-1:111111111111:stream/missing"}),
        json!({"DestinationArn":false}),
        json!({"FilterPattern":"{ invalid"}),
        json!({"RoleArn":"arn:aws:iam::222222222222:role/foreign"}),
        json!({"Distribution":"Invalid"}),
    ] {
        let mut document: Value =
            serde_json::from_str(input["policyDocument"].as_str().unwrap()).unwrap();
        document
            .as_object_mut()
            .unwrap()
            .extend(change.as_object().unwrap().clone());
        let mut changed = input.clone();
        changed["policyDocument"] = json!(document.to_string());
        assert!(logs::handle(&store, &owner, "PutAccountPolicy", &changed).is_err());
    }
    let mut changed = input.clone();
    changed["selectionCriteria"] = json!("LogGroupName NOT IN [unparsed]");
    assert!(logs::handle(&store, &owner, "PutAccountPolicy", &changed).is_err());
    let mut whitespace = input.clone();
    whitespace["selectionCriteria"] = json!("\u{001c}");
    call(&store, &owner, "PutAccountPolicy", whitespace);
    put(&store, &owner, "app", "ERROR after invalid updates");
    assert_eq!(logs::deliver_subscriptions(&store).unwrap(), 1);
    assert_eq!(
        records(&store, &owner, "target")[0]["logEvents"][0]["message"],
        "ERROR after invalid updates"
    );
}

#[test]
fn terminal_old_target_failure_does_not_suspend_replacement_policy() {
    let dir = Directory::new();
    let store = dir.open();
    let owner = ctx("111111111111");
    let old = stream(&store, &owner, "old");
    let new = stream(&store, &owner, "new");
    group(&store, &owner, "app");
    call(
        &store,
        &owner,
        "PutAccountPolicy",
        policy(&owner, &old, &[]),
    );
    put(&store, &owner, "app", "ERROR old");
    call(
        &store,
        &owner,
        "PutAccountPolicy",
        policy(&owner, &new, &[]),
    );
    put(&store, &owner, "app", "ERROR new");
    kinesis::handle(&store, &owner, "DeleteStream", &json!({"StreamName":"old"})).unwrap();
    assert_eq!(logs::deliver_subscriptions(&store).unwrap(), 1);
    put(&store, &owner, "app", "ERROR still enabled");
    assert_eq!(logs::deliver_subscriptions(&store).unwrap(), 1);
    assert_eq!(records(&store, &owner, "new").len(), 2);
}
