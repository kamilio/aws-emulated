#![cfg(feature = "logs")]
use aws_mock::{Context, Store, logs};
use serde_json::{Value, json};
use std::{path::PathBuf, sync::Arc};

struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        Self(
            std::env::current_dir()
                .unwrap()
                .join(".work")
                .join(format!("logs-delivery-{}", uuid::Uuid::new_v4())),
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
fn context() -> Context {
    Context {
        account: "000000000000".into(),
        region: "us-east-1".into(),
        endpoint: "http://localhost".into(),
        identity: None,
        access_key: "test".into(),
    }
}
fn call(store: &Store, action: &str, input: Value) -> Value {
    logs::handle(store, &context(), action, &input).unwrap()
}
fn error(store: &Store, action: &str, input: Value, code: &str) -> String {
    let error = logs::handle(store, &context(), action, &input).unwrap_err();
    assert_eq!(error.code, code, "{action}: {}", error.message);
    assert_eq!(error.status, axum::http::StatusCode::BAD_REQUEST);
    error.message
}
fn pair(store: &Store, name: &str) -> Value {
    call(
        store,
        "PutDeliverySource",
        json!({"name":name,"resourceArn":format!("arn:aws:events:us-east-1:000000000000:event-bus/{name}"),"logType":"ERROR_LOGS","tags":{"owner":"team"},"deliverySourceConfiguration":{"detail":"all"}}),
    );
    let dest = call(
        store,
        "PutDeliveryDestination",
        json!({"name":name,"outputFormat":"json","deliveryDestinationConfiguration":{"destinationResourceArn":"arn:aws:logs:us-east-1:000000000000:log-group:target"}}),
    );
    json!({"deliverySourceName":name,"deliveryDestinationArn":dest["deliveryDestination"]["arn"]})
}
#[test]
fn delivery_lifecycle_replacement_tags_and_restart() {
    let dir = Directory::new();
    let store = dir.open();
    let request = pair(&store, "orders");
    let mut request_with_tags = request.clone();
    request_with_tags["tags"] = json!({"owner":"delivery"});
    let delivery = call(&store, "CreateDelivery", request_with_tags)["delivery"].clone();
    assert_eq!(delivery["id"].as_str().unwrap().len(), 16);
    assert!(
        delivery["id"]
            .as_str()
            .unwrap()
            .bytes()
            .all(|v| v.is_ascii_alphanumeric())
    );
    assert_eq!(
        delivery["recordFields"],
        json!([
            "resource_arn",
            "message_timestamp_ms",
            "event_bus_name",
            "request_id",
            "event_id",
            "invocation_id",
            "message_type",
            "log_level",
            "details",
            "error"
        ])
    );
    assert_eq!(
        delivery["s3DeliveryConfiguration"],
        json!({"enableHiveCompatiblePath":false,"suffixPath":"{region}/{yyyy}/{MM}/{dd}/{HH}/"})
    );
    assert!(delivery.get("tags").is_none());
    error(&store, "CreateDelivery", request, "ConflictException");
    for action in ["DeleteDeliverySource", "DeleteDeliveryDestination"] {
        error(
            &store,
            action,
            json!({"name":"orders"}),
            "ConflictException",
        );
    }
    call(
        &store,
        "UpdateDeliveryConfiguration",
        json!({"id":delivery["id"],"recordFields":["message"],"fieldDelimiter":"|","s3DeliveryConfiguration":{"enableHiveCompatiblePath":true}}),
    );
    let updated = call(&store, "GetDelivery", json!({"id":delivery["id"]}))["delivery"].clone();
    assert_eq!(updated["recordFields"], json!(["message"]));
    assert_eq!(updated["fieldDelimiter"], "|");
    assert_eq!(
        updated["s3DeliveryConfiguration"]["suffixPath"],
        delivery["s3DeliveryConfiguration"]["suffixPath"]
    );
    let summary = call(&store, "DescribeDeliveries", json!({}))["deliveries"][0].clone();
    assert_eq!(summary.as_object().unwrap().len(), 5);
    call(
        &store,
        "TagResource",
        json!({"resourceArn":delivery["arn"],"tags":{"extra":"yes"}}),
    );
    call(
        &store,
        "UntagResource",
        json!({"resourceArn":delivery["arn"],"tagKeys":["owner","missing"]}),
    );
    let replaced = call(
        &store,
        "PutDeliverySource",
        json!({"name":"orders","resourceArn":"arn:aws:s3:::source","logType":"ACCESS_LOGS"}),
    )["deliverySource"]
        .clone();
    assert!(replaced.get("deliverySourceConfiguration").is_none());
    assert_eq!(replaced["service"], "s3");
    assert_eq!(
        call(
            &store,
            "ListTagsForResource",
            json!({"resourceArn":replaced["arn"]})
        )["tags"],
        json!({"owner":"team"})
    );
    call(
        &store,
        "PutDeliverySource",
        json!({"name":"orders","resourceArn":"arn:aws:s3:::source","logType":"ACCESS_LOGS","tags":{"new":"tag"}}),
    );
    call(
        &store,
        "PutDeliveryDestination",
        json!({"name":"orders","deliveryDestinationType":"XRAY"}),
    );
    // A delivery keeps the destination type selected when it was created.
    assert_eq!(
        call(&store, "GetDelivery", json!({"id":delivery["id"]}))["delivery"]["deliveryDestinationType"],
        "CWL"
    );
    assert!(
        call(&store, "GetDeliveryDestination", json!({"name":"orders"}))["deliveryDestination"]
            .get("outputFormat")
            .is_none()
    );
    drop(store);
    let store = dir.open();
    assert_eq!(
        call(&store, "GetDelivery", json!({"id":delivery["id"]}))["delivery"],
        updated
    );
    assert_eq!(
        call(
            &store,
            "ListTagsForResource",
            json!({"resourceArn":delivery["arn"]})
        )["tags"],
        json!({"extra":"yes"})
    );
    assert_eq!(
        call(
            &store,
            "ListTagsForResource",
            json!({"resourceArn":replaced["arn"]})
        )["tags"],
        json!({"new":"tag"})
    );
    call(
        &store,
        "UpdateDeliveryConfiguration",
        json!({"id":delivery["id"],"recordFields":[],"fieldDelimiter":"","s3DeliveryConfiguration":{"suffixPath":"changed/"}}),
    );
    let cleared = call(&store, "GetDelivery", json!({"id":delivery["id"]}))["delivery"].clone();
    assert!(cleared.get("recordFields").is_none());
    assert!(cleared.get("fieldDelimiter").is_none());
    assert_eq!(
        cleared["s3DeliveryConfiguration"],
        json!({"enableHiveCompatiblePath":true,"suffixPath":"changed/"})
    );
    call(&store, "DeleteDelivery", json!({"id":delivery["id"]}));
    call(&store, "DeleteDeliverySource", json!({"name":"orders"}));
    call(
        &store,
        "DeleteDeliveryDestination",
        json!({"name":"orders"}),
    );
    error(
        &store,
        "GetDelivery",
        json!({"id":delivery["id"]}),
        "ResourceNotFoundException",
    );
}
#[test]
fn filtered_pagination_survives_restart_and_rejects_other_scopes() {
    let dir = Directory::new();
    let store = dir.open();
    for name in ["a", "b", "c"] {
        let request = pair(&store, name);
        call(&store, "CreateDelivery", request);
    }
    let first = call(&store, "DescribeDeliverySources", json!({"limit":1}));
    assert_eq!(first["deliverySources"][0]["name"], "a");
    let token = first["nextToken"].clone();
    drop(store);
    let store = dir.open();
    let next = call(
        &store,
        "DescribeDeliverySources",
        json!({"limit":2,"nextToken":token}),
    );
    assert_eq!(
        next["deliverySources"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v["name"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec!["b", "c"]
    );
    assert!(next.get("nextToken").is_none());
    for (action, input) in [
        ("DescribeDeliveryDestinations", json!({"nextToken":token})),
        (
            "DescribeDeliverySources",
            json!({"resourceArns":["arn:aws:s3:::x"],"nextToken":token}),
        ),
    ] {
        assert_eq!(
            error(&store, action, input, "ValidationException"),
            "Invalid Next Token."
        );
    }
    for changed in ["account", "region"] {
        let mut ctx = context();
        if changed == "account" {
            ctx.account = "111111111111".into()
        } else {
            ctx.region = "us-west-2".into()
        }
        assert_eq!(
            logs::handle(&store, &ctx, "DescribeDeliverySources", &json!({})).unwrap()["deliverySources"],
            json!([])
        );
        assert_eq!(
            logs::handle(
                &store,
                &ctx,
                "DescribeDeliverySources",
                &json!({"nextToken":token})
            )
            .unwrap_err()
            .code,
            "ValidationException"
        );
        assert_eq!(
            logs::handle(&store, &ctx, "GetDeliverySource", &json!({"name":"a"}))
                .unwrap_err()
                .code,
            "ResourceNotFoundException"
        );
    }
    assert_eq!(
        call(
            &store,
            "DescribeDeliverySources",
            json!({"resourceArns":["arn:aws:events:us-east-1:000000000000:event-bus/b"]})
        )["deliverySources"][0]["name"],
        "b"
    );
    assert_eq!(
        call(
            &store,
            "DescribeDeliveryDestinations",
            json!({"names":["c","missing"]})
        )["deliveryDestinations"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        call(
            &store,
            "DescribeDeliveries",
            json!({"deliverySourceNames":["c"]})
        )["deliveries"][0]["deliverySourceName"],
        "c"
    );
    for action in ["DescribeDeliveryDestinations", "DescribeDeliveries"] {
        let page = call(&store, action, json!({"limit":1}));
        let member = if action == "DescribeDeliveries" {
            "deliveries"
        } else {
            "deliveryDestinations"
        };
        let next = call(
            &store,
            action,
            json!({"limit":2,"nextToken":page["nextToken"]}),
        );
        assert_eq!(next[member].as_array().unwrap().len(), 2);
        assert!(!next[member].as_array().unwrap().contains(&page[member][0]));
    }
}
#[test]
fn validation_matches_upstream_and_rejects_mutations_atomically() {
    let dir = Directory::new();
    let store = dir.open();
    for (action, input, message) in [
        (
            "GetDeliverySource",
            json!({"name":"none"}),
            "Requested Delivery Source does not exist in this account.",
        ),
        (
            "GetDeliveryDestination",
            json!({"name":"none"}),
            "Requested Delivery Destination does not exist in this account.",
        ),
        (
            "GetDelivery",
            json!({"id":"AAAAAAAAAAAAAAAA"}),
            "Requested Delivery does not exist in this account.",
        ),
    ] {
        assert_eq!(
            error(&store, action, input, "ResourceNotFoundException"),
            message
        );
    }
    for (action, input, path, constraint) in [
        (
            "PutDeliverySource",
            json!({"name":"bad name","resourceArn":"x","logType":"ERROR_LOGS"}),
            "name",
            r"Member must satisfy regular expression pattern: [\w-]*",
        ),
        (
            "PutDeliverySource",
            json!({"name":"source","logType":"ERROR_LOGS"}),
            "resourceArn",
            "Member must not be null",
        ),
        (
            "GetDelivery",
            json!({"id":"a-b"}),
            "id",
            "Member must satisfy regular expression pattern: ^[0-9A-Za-z]+$",
        ),
        (
            "DescribeDeliverySources",
            json!({"limit":51}),
            "limit",
            "Member must have value less than or equal to 50",
        ),
        (
            "DescribeDeliveries",
            json!({"deliverySourceNames":["bad name"]}),
            "deliverySourceNames",
            r"Member must satisfy constraint: [Member must have length less than or equal to 60, Member must have length greater than or equal to 1, Member must satisfy regular expression pattern: [\w-]*]",
        ),
    ] {
        assert_eq!(
            error(&store, action, input, "ValidationException"),
            format!(
                "1 validation error detected: Value at '{path}' failed to satisfy constraint: {constraint}"
            )
        );
    }
    let request = pair(&store, "existing");
    let original = call(&store, "GetDeliverySource", json!({"name":"existing"}));
    for change in [
        json!({"tags":{}}),
        json!({"logType":"bad-name"}),
        json!({"deliverySourceConfiguration":{"k":false}}),
        json!({"tags":{"key":"\n"}}),
        json!({"resourceArn":"not-an-arn"}),
    ] {
        let mut input =
            json!({"name":"existing","resourceArn":"arn:aws:s3:::changed","logType":"ACCESS_LOGS"});
        input
            .as_object_mut()
            .unwrap()
            .extend(change.as_object().unwrap().clone());
        error(&store, "PutDeliverySource", input, "ValidationException");
        assert_eq!(
            call(&store, "GetDeliverySource", json!({"name":"existing"})),
            original
        );
    }
    for input in [
        json!({"name":"bad"}),
        json!({"name":"bad","deliveryDestinationConfiguration":{"destinationResourceArn":"arn:aws:sqs:us-east-1:000000000000:q"}}),
        json!({"name":"bad","deliveryDestinationType":"CWL","deliveryDestinationConfiguration":{"destinationResourceArn":"arn:aws:s3:::bucket"}}),
    ] {
        error(
            &store,
            "PutDeliveryDestination",
            input,
            "ValidationException",
        );
    }
    for replacement in ["arn:aws-cn:", "arn:aws-us-gov:"] {
        let foreign = request["deliveryDestinationArn"]
            .as_str()
            .unwrap()
            .replacen("arn:aws:", replacement, 1);
        error(
            &store,
            "CreateDelivery",
            json!({"deliverySourceName":"existing","deliveryDestinationArn":foreign}),
            "ResourceNotFoundException",
        );
        error(
            &store,
            "TagResource",
            json!({"resourceArn":foreign,"tags":{"x":"y"}}),
            "ValidationException",
        );
    }
    for (resource, kind) in [
        ("arn:aws:s3:::bucket", "S3"),
        (
            "arn:aws:firehose:us-east-1:000000000000:deliverystream/test",
            "FH",
        ),
    ] {
        assert_eq!(
            call(
                &store,
                "PutDeliveryDestination",
                json!({"name":kind,"deliveryDestinationConfiguration":{"destinationResourceArn":resource}})
            )["deliveryDestination"]["deliveryDestinationType"],
            kind
        );
    }
}
#[test]
fn concurrent_create_and_storage_failures_preserve_registry() {
    let dir = Directory::new();
    let store = Arc::new(dir.open());
    let request = pair(&store, "race");
    let barrier = Arc::new(std::sync::Barrier::new(8));
    let workers: Vec<_> = (0..8)
        .map(|_| {
            let store = store.clone();
            let barrier = barrier.clone();
            let request = request.clone();
            std::thread::spawn(move || {
                barrier.wait();
                logs::handle(&store, &context(), "CreateDelivery", &request)
            })
        })
        .collect();
    let results: Vec<_> = workers.into_iter().map(|v| v.join().unwrap()).collect();
    assert_eq!(results.iter().filter(|v| v.is_ok()).count(), 1);
    for result in results.iter().filter(|v| v.is_err()) {
        assert_eq!(result.as_ref().unwrap_err().code, "ConflictException");
    }
    let delivery = results.into_iter().find_map(Result::ok).unwrap()["delivery"].clone();
    store.lock().unwrap().execute_batch("CREATE TRIGGER reject_delivery_write BEFORE UPDATE ON logs_delivery_resources BEGIN SELECT RAISE(ABORT,'injected failure'); END;").unwrap();
    assert!(
        logs::handle(
            &store,
            &context(),
            "UpdateDeliveryConfiguration",
            &json!({"id":delivery["id"],"fieldDelimiter":"!"})
        )
        .is_err()
    );
    assert_eq!(
        call(&store, "GetDelivery", json!({"id":delivery["id"]}))["delivery"],
        delivery
    );
    store
        .lock()
        .unwrap()
        .execute_batch("DROP TRIGGER reject_delivery_write")
        .unwrap();
    let tags: serde_json::Map<String, Value> = (0..50)
        .map(|i| (format!("key{i}"), json!("value")))
        .collect();
    call(
        &store,
        "TagResource",
        json!({"resourceArn":delivery["arn"],"tags":tags}),
    );
    error(
        &store,
        "TagResource",
        json!({"resourceArn":delivery["arn"],"tags":{"overflow":"v"}}),
        "ValidationException",
    );
    assert_eq!(
        call(
            &store,
            "ListTagsForResource",
            json!({"resourceArn":delivery["arn"]})
        )["tags"],
        json!(tags)
    );
}

#[test]
fn deletion_racing_creation_cannot_leave_dangling_deliveries() {
    let dir = Directory::new();
    let store = Arc::new(dir.open());
    for index in 0..16 {
        let name = format!("race-{index}");
        let request = pair(&store, &name);
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let create = {
            let store = store.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                logs::handle(&store, &context(), "CreateDelivery", &request)
            })
        };
        barrier.wait();
        let deleted = logs::handle(
            &store,
            &context(),
            "DeleteDeliverySource",
            &json!({"name":name}),
        );
        match create.join().unwrap() {
            Ok(created) => {
                assert_eq!(deleted.unwrap_err().code, "ConflictException");
                call(&store, "GetDeliverySource", json!({"name":name}));
                call(
                    &store,
                    "DeleteDelivery",
                    json!({"id":created["delivery"]["id"]}),
                );
                call(&store, "DeleteDeliverySource", json!({"name":name}));
            }
            Err(error) => {
                deleted.unwrap();
                assert_eq!(error.code, "ResourceNotFoundException");
                assert_eq!(
                    call(
                        &store,
                        "DescribeDeliveries",
                        json!({"deliverySourceNames":[name]})
                    )["deliveries"],
                    json!([])
                );
            }
        }
        call(&store, "DeleteDeliveryDestination", json!({"name":name}));
    }
}

#[cfg(feature = "iam")]
#[test]
fn delivery_permissions_check_targets_tags_boundaries_and_current_grants() {
    use aws_mock::iam;
    let dir = Directory::new();
    let store = dir.open();
    let admin = context();
    let user = iam::handle(
        &store,
        &admin,
        "CreateUser",
        &json!({"UserName":"delivery"}),
    )
    .unwrap()["User"]
        .clone();
    let mut ctx = admin.clone();
    ctx.identity = Some(json!({"Arn":user["Arn"],"UserId":user["UserId"],"Account":admin.account}));
    let policy = |statements: Value| {
        iam::handle(&store,&admin,"PutUserPolicy",&json!({"UserName":"delivery","PolicyName":"access","PolicyDocument":json!({"Version":"2012-10-17","Statement":statements}).to_string()})).unwrap();
    };
    let source_arn = "arn:aws:logs:us-east-1:000000000000:delivery-source:scoped";
    let request = json!({"name":"scoped","resourceArn":"arn:aws:events:us-east-1:000000000000:event-bus/source","logType":"ERROR_LOGS","tags":{"owner":"team"}});
    let allow = json!({"Effect":"Allow","Action":"logs:PutDeliverySource","Resource":source_arn,"Condition":{"ForAllValues:ArnLike":{"logs:LogGeneratingResourceArns":"arn:aws:events:*:*:event-bus/*"},"StringEquals":{"aws:RequestTag/owner":"team"}}});
    policy(json!([allow]));
    assert_eq!(
        logs::handle(&store, &ctx, "PutDeliverySource", &request)
            .unwrap_err()
            .code,
        "AccessDeniedException"
    );
    assert_eq!(
        call(&store, "DescribeDeliverySources", json!({}))["deliverySources"],
        json!([])
    );
    policy(json!([allow,{"Effect":"Allow","Action":"logs:TagResource","Resource":source_arn}]));
    logs::handle(&store, &ctx, "PutDeliverySource", &request).unwrap();
    policy(
        json!([{"Effect":"Allow","Action":"logs:GetDeliverySource","Resource":source_arn,"Condition":{"StringEquals":{"aws:ResourceTag/owner":"team"}}}]),
    );
    logs::handle(&store, &ctx, "GetDeliverySource", &json!({"name":"scoped"})).unwrap();
    call(
        &store,
        "TagResource",
        json!({"resourceArn":source_arn,"tags":{"owner":"other"}}),
    );
    assert_eq!(
        logs::handle(&store, &ctx, "GetDeliverySource", &json!({"name":"scoped"}))
            .unwrap_err()
            .code,
        "AccessDeniedException"
    );
    let target_arn = "arn:aws:logs:us-east-1:000000000000:delivery-destination:conditional";
    policy(
        json!([{"Effect":"Allow","Action":"logs:PutDeliveryDestination","Resource":target_arn,"Condition":{"ArnEquals":{"logs:DeliveryDestinationResourceArn":"arn:aws:s3:::permitted"}}}]),
    );
    let permitted = json!({"name":"conditional","deliveryDestinationConfiguration":{"destinationResourceArn":"arn:aws:s3:::permitted"}});
    logs::handle(&store, &ctx, "PutDeliveryDestination", &permitted).unwrap();
    let refused = json!({"name":"conditional","deliveryDestinationConfiguration":{"destinationResourceArn":"arn:aws:s3:::refused"}});
    assert_eq!(
        logs::handle(&store, &ctx, "PutDeliveryDestination", &refused)
            .unwrap_err()
            .code,
        "AccessDeniedException"
    );
    assert_eq!(
        call(
            &store,
            "GetDeliveryDestination",
            json!({"name":"conditional"})
        )["deliveryDestination"]["deliveryDestinationConfiguration"],
        permitted["deliveryDestinationConfiguration"]
    );
    let request = pair(&store, "scoped");
    policy(
        json!([{"Effect":"Allow","Action":"logs:CreateDelivery","Resource":[source_arn,request["deliveryDestinationArn"]]}]),
    );
    assert_eq!(
        logs::handle(&store, &ctx, "CreateDelivery", &request)
            .unwrap_err()
            .code,
        "AccessDeniedException"
    );
    policy(
        json!([{"Effect":"Allow","Action":"logs:*","Resource":"*"},{"Effect":"Deny","Action":"logs:CreateDelivery","Resource":request["deliveryDestinationArn"]}]),
    );
    assert_eq!(
        logs::handle(&store, &ctx, "CreateDelivery", &request)
            .unwrap_err()
            .code,
        "AccessDeniedException"
    );
    policy(json!([{"Effect":"Allow","Action":"logs:*","Resource":"*"}]));
    let boundary=iam::handle(&store,&admin,"CreatePolicy",&json!({"PolicyName":"read-only","PolicyDocument":json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"logs:Get*","Resource":"*"}]}).to_string()})).unwrap()["Policy"]["Arn"].clone();
    iam::handle(
        &store,
        &admin,
        "PutUserPermissionsBoundary",
        &json!({"UserName":"delivery","PermissionsBoundary":boundary}),
    )
    .unwrap();
    assert_eq!(
        logs::handle(&store, &ctx, "CreateDelivery", &request)
            .unwrap_err()
            .code,
        "AccessDeniedException"
    );
    iam::handle(
        &store,
        &admin,
        "DeleteUserPermissionsBoundary",
        &json!({"UserName":"delivery"}),
    )
    .unwrap();
    let delivery =
        logs::handle(&store, &ctx, "CreateDelivery", &request).unwrap()["delivery"].clone();
    policy(json!([]));
    assert_eq!(
        logs::handle(
            &store,
            &ctx,
            "DeleteDelivery",
            &json!({"id":delivery["id"]})
        )
        .unwrap_err()
        .code,
        "AccessDeniedException"
    );
    assert_eq!(
        call(&store, "DescribeDeliveries", json!({}))["deliveries"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
}
