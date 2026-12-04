#![cfg(feature = "logs")]
use aws_mock::{Context, Store, logs};
use serde_json::{Value, json};
use std::path::PathBuf;
struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        Self(
            std::env::current_dir()
                .unwrap()
                .join(".work")
                .join(format!("log-dest-{}", uuid::Uuid::new_v4())),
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
fn put(store: &Store, ctx: &Context, name: &str, target: &str) -> Value {
    call(store,ctx,"PutDestination",json!({"destinationName":name,"targetArn":target,"roleArn":format!("arn:aws:iam::{}:role/delivery",ctx.account),"tags":{"owner":"original"}}))["destination"].clone()
}
#[test]
fn destination_metadata_policy_tags_isolation_pagination_and_restart() {
    let dir = Directory::new();
    let store = dir.open();
    let owner = ctx("222222222222");
    let target = "arn:aws:kinesis:us-east-1:222222222222:stream/logs";
    let first = put(&store, &owner, "first", target);
    assert!(first.get("tags").is_none());
    let policy=json!({"Version":"2012-10-17","Statement":{"Effect":"Allow","Principal":{"AWS":"111111111111"},"Action":"logs:PutSubscriptionFilter","Resource":first["arn"]}}).to_string();
    call(
        &store,
        &owner,
        "PutDestinationPolicy",
        json!({"destinationName":"first","accessPolicy":policy}),
    );
    let replaced=call(&store,&owner,"PutDestination",json!({"destinationName":"first","targetArn":"arn:aws:firehose:us-west-2:222222222222:deliverystream/other","roleArn":"arn:aws:iam::222222222222:role/new","tags":{"ignored":"update"}}))["destination"].clone();
    assert_eq!(replaced["creationTime"], first["creationTime"]);
    assert_eq!(replaced["arn"], first["arn"]);
    assert_eq!(replaced["accessPolicy"], policy);
    assert_eq!(
        call(
            &store,
            &owner,
            "ListTagsForResource",
            json!({"resourceArn":first["arn"]})
        )["tags"],
        json!({"owner":"original"})
    );
    call(
        &store,
        &owner,
        "TagResource",
        json!({"resourceArn":first["arn"],"tags":{"owner":"changed","extra":"tag"}}),
    );
    call(
        &store,
        &owner,
        "UntagResource",
        json!({"resourceArn":first["arn"],"tagKeys":["extra"]}),
    );
    put(&store, &owner, "second", target);
    put(&store, &owner, "third", target);
    let page = call(&store, &owner, "DescribeDestinations", json!({"limit":1}));
    assert_eq!(page["destinations"][0], replaced);
    assert_eq!(
        call(
            &store,
            &owner,
            "DescribeDestinations",
            json!({"DestinationNamePrefix":"sec"})
        )["destinations"][0]["destinationName"],
        "second"
    );
    for foreign in [
        first["arn"]
            .as_str()
            .unwrap()
            .replace("222222222222", "111111111111"),
        first["arn"]
            .as_str()
            .unwrap()
            .replace("us-east-1", "us-west-1"),
        first["arn"]
            .as_str()
            .unwrap()
            .replace("arn:aws:", "arn:aws-cn:"),
    ] {
        for action in ["ListTagsForResource", "TagResource", "UntagResource"] {
            assert_eq!(
                logs::handle(
                    &store,
                    &owner,
                    action,
                    &json!({"resourceArn":foreign,"tags":{"owner":"bad"},"tagKeys":["owner"]})
                )
                .unwrap_err()
                .code,
                "ResourceNotFoundException"
            );
        }
    }
    assert_eq!(
        call(
            &store,
            &ctx("111111111111"),
            "DescribeDestinations",
            json!({})
        )["destinations"],
        json!([])
    );
    assert!(
        logs::handle(
            &store,
            &ctx("111111111111"),
            "DescribeDestinations",
            &json!({"nextToken":page["nextToken"]})
        )
        .is_err()
    );
    assert!(
        logs::handle(
            &store,
            &owner,
            "DescribeDestinations",
            &json!({"nextToken":page["nextToken"],"DestinationNamePrefix":"s"})
        )
        .is_err()
    );
    drop(store);
    let store = dir.open();
    assert_eq!(
        call(
            &store,
            &owner,
            "DescribeDestinations",
            json!({"limit":2,"nextToken":page["nextToken"]})
        )["destinations"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        call(
            &store,
            &owner,
            "ListTagsForResource",
            json!({"resourceArn":first["arn"]})
        )["tags"],
        json!({"owner":"changed"})
    );
    for name in ["first", "second", "third"] {
        call(
            &store,
            &owner,
            "DeleteDestination",
            json!({"destinationName":name}),
        );
    }
    assert_eq!(
        logs::handle(
            &store,
            &owner,
            "PutDestinationPolicy",
            &json!({"destinationName":"missing","accessPolicy":"{}"})
        )
        .unwrap_err()
        .code,
        "InvalidParameterException"
    );
}

#[cfg(feature = "kinesis")]
fn stream(store: &Store, ctx: &Context, name: &str) -> String {
    aws_mock::kinesis::handle(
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
#[cfg(feature = "kinesis")]
fn records(store: &Store, ctx: &Context, name: &str) -> Vec<Value> {
    use base64::Engine;
    let iterator=aws_mock::kinesis::handle(store,ctx,"GetShardIterator",&json!({"StreamName":name,"ShardId":"shardId-000000000000","ShardIteratorType":"TRIM_HORIZON"})).unwrap()["ShardIterator"].clone();
    let page =
        aws_mock::kinesis::handle(store, ctx, "GetRecords", &json!({"ShardIterator":iterator}))
            .unwrap();
    page["Records"]
        .as_array()
        .unwrap()
        .iter()
        .map(|record| {
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(record["Data"].as_str().unwrap())
                .unwrap();
            serde_json::from_reader(flate2::read::GzDecoder::new(bytes.as_slice())).unwrap()
        })
        .collect()
}
#[cfg(feature = "kinesis")]
fn setup(store: &Store, sender: &Context, owner: &Context) -> (Value, Value) {
    call(
        store,
        sender,
        "CreateLogGroup",
        json!({"logGroupName":"application"}),
    );
    call(
        store,
        sender,
        "CreateLogStream",
        json!({"logGroupName":"application","logStreamName":"app"}),
    );
    let stream = stream(store, owner, "receiver");
    let dest = put(store, owner, "central", &stream);
    let subscription = json!({"logGroupName":"application","filterName":"central","filterPattern":"ERROR","destinationArn":dest["arn"]});
    (dest, subscription)
}
#[cfg(feature = "kinesis")]
fn allow(store: &Store, owner: &Context, destination: &Value, sender: &Context) {
    call(
        store,
        owner,
        "PutDestinationPolicy",
        json!({"destinationName":"central","accessPolicy":json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":format!("arn:aws:iam::{}:root",sender.account)},"Action":"logs:PutSubscriptionFilter","Resource":destination["arn"],"Condition":{"ArnLike":{"aws:SourceArn":format!("arn:aws:logs:us-east-1:{}:log-group:application",sender.account)}}}]}).to_string()}),
    );
}
#[cfg(feature = "kinesis")]
fn event(store: &Store, sender: &Context, message: &str) {
    call(
        store,
        sender,
        "PutLogEvents",
        json!({"logGroupName":"application","logStreamName":"app","logEvents":[{"timestamp":chrono::Utc::now().timestamp_millis(),"message":message}]}),
    );
}
#[cfg(feature = "kinesis")]
#[test]
fn cross_account_stream_delivery_requires_destination_policy_and_keeps_sender_envelope() {
    let dir = Directory::new();
    let store = dir.open();
    let sender = ctx("111111111111");
    let owner = ctx("222222222222");
    let (dest, subscription) = setup(&store, &sender, &owner);
    assert_eq!(
        logs::handle(&store, &sender, "PutSubscriptionFilter", &subscription)
            .unwrap_err()
            .code,
        "AccessDeniedException"
    );
    allow(&store, &owner, &dest, &sender);
    call(
        &store,
        &sender,
        "PutSubscriptionFilter",
        subscription.clone(),
    );
    event(&store, &sender, "INFO ignored");
    event(&store, &sender, "ERROR delivered");
    assert_eq!(logs::deliver_subscriptions(&store).unwrap(), 1);
    let delivered = records(&store, &owner, "receiver");
    assert_eq!(delivered.len(), 1);
    assert_eq!(delivered[0]["owner"], sender.account);
    assert_eq!(delivered[0]["logEvents"][0]["message"], "ERROR delivered");
    let mut direct = subscription.clone();
    direct["destinationArn"] = dest["targetArn"].clone();
    direct["roleArn"] = json!("arn:aws:iam::111111111111:role/direct");
    assert_eq!(
        logs::handle(&store, &sender, "PutSubscriptionFilter", &direct)
            .unwrap_err()
            .code,
        "InvalidParameterException"
    );
    call(
        &store,
        &owner,
        "PutDestinationPolicy",
        json!({"destinationName":"central","accessPolicy":json!({"Statement":[{"Effect":"Allow","Principal":"*","Action":"logs:*","Resource":"*"},{"Effect":"Deny","Principal":{"AWS":sender.account},"Action":"logs:PutSubscriptionFilter","Resource":dest["arn"]}]}).to_string()}),
    );
    assert_eq!(
        logs::handle(&store, &sender, "PutSubscriptionFilter", &subscription)
            .unwrap_err()
            .code,
        "AccessDeniedException"
    );
    // Destination policies govern subscription admission, not already accepted subscriptions.
    event(&store, &sender, "ERROR existing subscription");
    assert_eq!(logs::deliver_subscriptions(&store).unwrap(), 1);
}
#[cfg(feature = "kinesis")]
#[test]
fn batches_retain_target_on_update_and_destination_recreation_requires_explicit_rebinding() {
    let dir = Directory::new();
    let store = dir.open();
    let sender = ctx("111111111111");
    let owner = ctx("222222222222");
    let (dest, subscription) = setup(&store, &sender, &owner);
    allow(&store, &owner, &dest, &sender);
    call(
        &store,
        &sender,
        "PutSubscriptionFilter",
        subscription.clone(),
    );
    event(&store, &sender, "ERROR old target");
    let new_stream = stream(&store, &owner, "new");
    put(&store, &owner, "central", &new_stream);
    event(&store, &sender, "ERROR new target");
    drop(store);
    let store = dir.open();
    assert_eq!(logs::deliver_subscriptions(&store).unwrap(), 2);
    assert_eq!(
        records(&store, &owner, "receiver")[0]["logEvents"][0]["message"],
        "ERROR old target"
    );
    assert_eq!(
        records(&store, &owner, "new")[0]["logEvents"][0]["message"],
        "ERROR new target"
    );
    event(&store, &sender, "ERROR discard when deleted");
    call(
        &store,
        &owner,
        "DeleteDestination",
        json!({"destinationName":"central"}),
    );
    assert_eq!(logs::deliver_subscriptions(&store).unwrap(), 0);
    put(&store, &owner, "central", &new_stream);
    allow(&store, &owner, &dest, &sender);
    event(&store, &sender, "ERROR not silently rebound");
    assert_eq!(logs::deliver_subscriptions(&store).unwrap(), 0);
    call(&store, &sender, "PutSubscriptionFilter", subscription);
    event(&store, &sender, "ERROR explicit rebinding");
    assert_eq!(logs::deliver_subscriptions(&store).unwrap(), 1);
    assert_eq!(records(&store, &owner, "new").len(), 2);
}
#[cfg(feature = "kinesis")]
#[test]
fn failed_destination_change_and_acknowledgement_roll_back_configuration_and_records() {
    let dir = Directory::new();
    let store = dir.open();
    let sender = ctx("111111111111");
    let owner = ctx("222222222222");
    let (dest, subscription) = setup(&store, &sender, &owner);
    allow(&store, &owner, &dest, &sender);
    call(&store, &sender, "PutSubscriptionFilter", subscription);
    let new_stream = stream(&store, &owner, "new");
    store.lock().unwrap().execute_batch("CREATE TRIGGER refuse_rebind BEFORE UPDATE ON logs_subscription_filters BEGIN SELECT RAISE(ABORT,'injected rebind failure'); END;").unwrap();
    assert!(logs::handle(&store,&owner,"PutDestination",&json!({"destinationName":"central","targetArn":new_stream,"roleArn":"arn:aws:iam::222222222222:role/delivery"})).is_err());
    assert_eq!(
        call(&store, &owner, "DescribeDestinations", json!({}))["destinations"][0]["targetArn"],
        dest["targetArn"]
    );
    store.lock().unwrap().execute_batch("DROP TRIGGER refuse_rebind; CREATE TRIGGER refuse_ack BEFORE DELETE ON logs_subscription_pending BEGIN SELECT RAISE(ABORT,'injected ack failure'); END;").unwrap();
    event(&store, &sender, "ERROR transactional");
    let _ = logs::deliver_subscriptions(&store);
    assert!(records(&store, &owner, "receiver").is_empty());
    store
        .lock()
        .unwrap()
        .execute_batch("DROP TRIGGER refuse_ack; UPDATE logs_subscription_pending SET available=0;")
        .unwrap();
    assert_eq!(logs::deliver_subscriptions(&store).unwrap(), 1);
    assert_eq!(records(&store, &owner, "receiver").len(), 1);
}

#[cfg(all(feature = "kinesis", feature = "iam"))]
#[test]
fn identity_policies_require_both_group_and_destination_grants_and_pass_role() {
    use aws_mock::iam;
    let dir = Directory::new();
    let store = dir.open();
    let sender = ctx("111111111111");
    let owner = ctx("222222222222");
    let (dest, subscription) = setup(&store, &sender, &owner);
    allow(&store, &owner, &dest, &sender);
    let user = iam::handle(
        &store,
        &sender,
        "CreateUser",
        &json!({"UserName":"subscriber"}),
    )
    .unwrap()["User"]
        .clone();
    let mut principal = sender.clone();
    principal.identity =
        Some(json!({"Arn":user["Arn"],"UserId":user["UserId"],"Account":sender.account}));
    let policy = |statements: Value| {
        iam::handle(&store,&sender,"PutUserPolicy",&json!({"UserName":"subscriber","PolicyName":"access","PolicyDocument":json!({"Version":"2012-10-17","Statement":statements}).to_string()})).unwrap();
    };
    let group_allow = json!({"Effect":"Allow","Action":"logs:PutSubscriptionFilter","Resource":"arn:aws:logs:us-east-1:111111111111:log-group:application:*","Condition":{"ArnEquals":{"logs:DestinationArn":dest["arn"]}}});
    policy(json!([group_allow]));
    assert_eq!(
        logs::handle(&store, &principal, "PutSubscriptionFilter", &subscription)
            .unwrap_err()
            .code,
        "AccessDeniedException"
    );
    policy(
        json!([group_allow,{"Effect":"Allow","Action":"logs:PutSubscriptionFilter","Resource":dest["arn"],"Condition":{"StringEquals":{"aws:ResourceAccount":owner.account}}}]),
    );
    call(&store, &principal, "PutSubscriptionFilter", subscription);
    let request = json!({"destinationName":"owned","targetArn":"arn:aws:kinesis:us-east-1:111111111111:stream/self","roleArn":"arn:aws:iam::111111111111:role/logs"});
    policy(json!([{"Effect":"Allow","Action":"logs:PutDestination","Resource":"*"}]));
    assert_eq!(
        logs::handle(&store, &principal, "PutDestination", &request)
            .unwrap_err()
            .code,
        "AccessDeniedException"
    );
    policy(
        json!([{"Effect":"Allow","Action":"logs:PutDestination","Resource":"*"},{"Effect":"Allow","Action":"iam:PassRole","Resource":request["roleArn"],"Condition":{"StringEquals":{"iam:PassedToService":"logs.amazonaws.com"}}}]),
    );
    call(&store, &principal, "PutDestination", request);
}

#[cfg(all(feature = "discovery", not(feature = "kinesis")))]
#[tokio::test]
async fn remote_admission_rechecks_destination_identity_target_and_policy() {
    use std::sync::Arc;
    use tokio::sync::Notify;
    for change in ["target", "recreate", "policy"] {
        let dir = Directory::new();
        let store = Arc::new(dir.open());
        let sender = ctx("111111111111");
        let owner = ctx("222222222222");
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
        call(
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
        call(&store, &owner, "PutDestinationPolicy", allow.clone());
        let pending = tokio::spawn({
            let store = store.clone();
            let discovery = discovery.clone();
            let sender = sender.clone();
            let request = json!({"logGroupName":"application","filterName":"central","filterPattern":"","destinationArn":destination["arn"]});
            async move {
                logs::handle_discovered(
                    &store,
                    Some(&discovery),
                    &sender,
                    "PutSubscriptionFilter",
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
                call(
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
                call(&store, &owner, "PutDestinationPolicy", allow);
            }
            _ => {
                call(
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
        assert_eq!(
            call(
                &store,
                &sender,
                "DescribeSubscriptionFilters",
                json!({"logGroupName":"application"})
            )["subscriptionFilters"],
            json!([])
        );
        server.abort();
        let _ = server.await;
    }
}
