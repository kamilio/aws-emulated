use super::*;
fn context() -> aws_mock::Context {
    aws_mock::Context {
        account: "111111111111".into(),
        region: "us-east-1".into(),
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    }
}
fn with_key(mut request: Value, key: &str) -> Value {
    request["Configuration"]["WebhookEventsConfiguration"]["KmsKeyIdentifier"] = json!(key);
    request
}
async fn failure(endpoint: &str, request: Value, code: &str, message: &str) {
    let (status, value) = call(endpoint, "CreateEventSource", request).await;
    assert_eq!(value["__type"], code, "{value}");
    assert_eq!(value["message"], message, "{value}");
    assert_eq!(
        status,
        if code == "AccessDeniedException" {
            403
        } else if code.ends_with("MismatchException") || code == "ResourceAlreadyExistsException" {
            409
        } else {
            400
        }
    );
}
#[tokio::test]
async fn explicit_key_lookup_precedes_replay_and_name_clashes() {
    let dir = Directory::new();
    let (endpoint, server, store) = shared(&dir.0.join("state.sqlite"), None).await;
    let bus = ok(&endpoint, "CreateEventBus", json!({"Name":"keys"})).await["EventBusArn"].clone();
    let input = create(&bus, "original");
    let source = ok(&endpoint, "CreateEventSource", input.clone()).await;
    let missing = "KMS_KEY_NOT_FOUND: The event bus's KMS key does not exist.";
    failure(
        &endpoint,
        with_key(input.clone(), "alias/missing"),
        "AccessDeniedException",
        missing,
    )
    .await;
    let mut clash = input.clone();
    clash["ClientToken"] = json!("other-token");
    failure(
        &endpoint,
        with_key(clash.clone(), "alias/missing"),
        "AccessDeniedException",
        missing,
    )
    .await;
    failure(
        &endpoint,
        with_key(clash, "alias/aws/secretsmanager"),
        "ResourceAlreadyExistsException",
        "Resource already exists",
    )
    .await;
    failure(
        &endpoint,
        with_key(input.clone(), "alias/aws/secretsmanager"),
        "IdempotentParameterMismatchException",
        "ClientToken was used by a previous request with different parameters",
    )
    .await;
    assert_eq!(ok(&endpoint, "CreateEventSource", input).await, source);
    let managed = aws_mock::kms::handle(
        &store,
        &context(),
        "DescribeKey",
        &json!({"KeyId":"alias/aws/secretsmanager"}),
    )
    .unwrap()["KeyMetadata"]
        .clone();
    let alias_arn = "arn:aws:kms:us-east-1:111111111111:alias/aws/secretsmanager";
    for (identifier, shown) in [
        ("alias/aws/secretsmanager", alias_arn),
        (alias_arn, alias_arn),
        (
            managed["KeyId"].as_str().unwrap(),
            managed["Arn"].as_str().unwrap(),
        ),
        (
            managed["Arn"].as_str().unwrap(),
            managed["Arn"].as_str().unwrap(),
        ),
    ] {
        failure(&endpoint, with_key(create(&bus, "refused"), identifier), "InvalidInputException", &format!("The KMS key {shown} can't be used for a webhook EventSource because it is an AWS managed key. Supply a customer managed key, or omit KmsKeyIdentifier to use the AWS managed key aws/secretsmanager")).await;
    }
    assert_eq!(
        store
            .lock()
            .unwrap()
            .query_row("SELECT count(*) FROM eventbridgev2_sources", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        1
    );
    assert_eq!(
        store
            .lock()
            .unwrap()
            .query_row(
                "SELECT count(*) FROM eventbridgev2_source_changes",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        0
    );
    stop(server).await;
}

#[tokio::test]
async fn replay_checks_alias_existence_but_does_not_reencrypt_a_disabled_key() {
    let dir = Directory::new();
    let (endpoint, server, store) = shared(&dir.0.join("state.sqlite"), None).await;
    let ctx = context();
    let key = aws_mock::kms::handle(&store, &ctx, "CreateKey", &json!({})).unwrap()["KeyMetadata"]
        ["KeyId"]
        .clone();
    aws_mock::kms::handle(
        &store,
        &ctx,
        "CreateAlias",
        &json!({"AliasName":"alias/source","TargetKeyId":key}),
    )
    .unwrap();
    let bus = ok(&endpoint, "CreateEventBus", json!({"Name":"alias"})).await["EventBusArn"].clone();
    let input = with_key(create(&bus, "original"), "alias/source");
    let source = ok(&endpoint, "CreateEventSource", input.clone()).await;
    let arn = &source["EventSourceArn"];
    let before = store
        .lock()
        .unwrap()
        .query_row("SELECT document FROM secret_versions", [], |r| {
            r.get::<_, String>(0)
        })
        .unwrap();
    aws_mock::kms::handle(&store, &ctx, "DisableKey", &json!({"KeyId":key})).unwrap();
    assert_eq!(
        ok(&endpoint, "CreateEventSource", input.clone()).await,
        source
    );
    let mut configuration = input["Configuration"].clone();
    configuration["WebhookEventsConfiguration"]["AuthConfiguration"]["StaticTokenAuthConfiguration"].as_object_mut().unwrap().remove("SecretValue");
    ok(
        &endpoint,
        "UpdateEventSource",
        json!({"EventSourceArn":arn,"Description":"same key","Configuration":configuration}),
    )
    .await;
    assert_eq!(
        store
            .lock()
            .unwrap()
            .query_row("SELECT document FROM secret_versions", [], |r| r
                .get::<_, String>(0))
            .unwrap(),
        before
    );
    aws_mock::kms::handle(
        &store,
        &ctx,
        "DeleteAlias",
        &json!({"AliasName":"alias/source"}),
    )
    .unwrap();
    failure(
        &endpoint,
        input.clone(),
        "AccessDeniedException",
        "KMS_KEY_NOT_FOUND: The event bus's KMS key does not exist.",
    )
    .await;
    aws_mock::kms::handle(
        &store,
        &ctx,
        "CreateAlias",
        &json!({"AliasName":"alias/source","TargetKeyId":key}),
    )
    .unwrap();
    assert_eq!(ok(&endpoint, "CreateEventSource", input).await, source);
    stop(server).await;
}
