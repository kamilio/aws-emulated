use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use hmac::{Hmac, Mac};
use sha2::Sha256;

async fn error_message(
    endpoint: &str,
    operation: &str,
    request: Value,
    status: u16,
    code: &str,
    message: &str,
) {
    let (actual, body) = call(endpoint, operation, request).await;
    assert_eq!(actual, status, "{body}");
    assert_eq!(body["__type"], code, "{body}");
    assert_eq!(body["message"], message, "{body}");
}
fn context() -> aws_mock::Context {
    aws_mock::Context {
        account: "111111111111".into(),
        region: "us-east-1".into(),
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    }
}
#[tokio::test]
async fn scope_and_missing_resource_errors_follow_source_validation_order() {
    let dir = Directory::new();
    let (endpoint, server, store) = shared(&dir.0.join("state.sqlite"), None).await;
    let bus =
        ok(&endpoint, "CreateEventBus", json!({"Name":"errors"})).await["EventBusArn"].clone();
    let original = create(&bus, "source");
    let mut request = original.clone();
    request["EventBusArn"] = json!(bus.as_str().unwrap().replace("us-east-1", "eu-west-1"));
    request["Configuration"]["WebhookEventsConfiguration"]["RoleArn"] =
        json!("arn:aws:iam::222222222222:role/foreign");
    request["Tags"] = json!({"aws:reserved":"x"});
    request.as_object_mut().unwrap().remove("ClientToken");
    error_message(
        &endpoint,
        "CreateEventSource",
        request.clone(),
        400,
        "InvalidInputException",
        "The region or partition in EventBusArn does not match this endpoint",
    )
    .await;
    request["EventBusArn"] = bus.clone();
    error_message(
        &endpoint,
        "CreateEventSource",
        request.clone(),
        403,
        "AccessDeniedException",
        "Access denied.",
    )
    .await;
    request["Configuration"]["WebhookEventsConfiguration"]["RoleArn"] =
        original["Configuration"]["WebhookEventsConfiguration"]["RoleArn"].clone();
    request["EventBusArn"] = json!(
        bus.as_str()
            .unwrap()
            .replace("111111111111", "222222222222")
    );
    error_message(
        &endpoint,
        "CreateEventSource",
        request.clone(),
        403,
        "AccessDeniedException",
        "Not authorized to set or remove tag keys with the reserved 'aws:' prefix",
    )
    .await;
    request["Tags"] = json!({});
    request["Configuration"]["WebhookEventsConfiguration"]["KmsKeyIdentifier"] =
        json!("arn:aws:kms:eu-west-1:222222222222:key/foreign");
    error_message(
        &endpoint,
        "CreateEventSource",
        request.clone(),
        403,
        "AccessDeniedException",
        "Access denied.",
    )
    .await;
    request["EventBusArn"] = bus.clone();
    error_message(&endpoint,"CreateEventSource",request.clone(),400,"InvalidInputException","WebhookEventsConfiguration.KmsKeyIdentifier region 'eu-west-1' must match the caller's region 'us-east-1'").await;
    request["Configuration"]["WebhookEventsConfiguration"]["KmsKeyIdentifier"] =
        json!("arn:aws:kms:us-east-1:222222222222:key/foreign");
    error_message(&endpoint,"CreateEventSource",request.clone(),400,"InvalidInputException","WebhookEventsConfiguration.KmsKeyIdentifier account '222222222222' must match the caller's account '111111111111'").await;
    request["Configuration"]["WebhookEventsConfiguration"]
        .as_object_mut()
        .unwrap()
        .remove("KmsKeyIdentifier");
    request["Configuration"]["WebhookEventsConfiguration"]["AuthConfiguration"]["StaticTokenAuthConfiguration"]
        ["TokenHttpHeader"] = json!("Host");
    error_message(
        &endpoint,
        "CreateEventSource",
        request,
        400,
        "InvalidInputException",
        "ClientToken is required",
    )
    .await;
    assert_eq!(
        store
            .lock()
            .unwrap()
            .query_row("SELECT count(*) FROM eventbridgev2_sources", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );

    let source = ok(&endpoint, "CreateEventSource", original).await;
    let arn = source["EventSourceArn"].as_str().unwrap();
    for (replaced, value, status, code, message) in [
        (
            "us-east-1",
            "eu-west-1",
            400,
            "InvalidInputException",
            "The region or partition in EventSourceArn does not match this endpoint".to_owned(),
        ),
        (
            "111111111111",
            "222222222222",
            403,
            "AccessDeniedException",
            "Access denied.".to_owned(),
        ),
        (
            "/source/",
            "/missing/",
            404,
            "ResourceNotFoundException",
            format!(
                "EventSource not found: {}",
                arn.replace("/source/", "/missing/")
            ),
        ),
    ] {
        error_message(
            &endpoint,
            "DescribeEventSource",
            json!({"EventSourceArn":arn.replace(replaced,value)}),
            status,
            code,
            &message,
        )
        .await;
    }
    let missing_bus = bus.as_str().unwrap().replace("/errors/", "/absent/");
    error_message(
        &endpoint,
        "ListEventSources",
        json!({"EventBusArn":missing_bus,"NextToken":"invalid"}),
        400,
        "InvalidInputException",
        "Invalid nextToken",
    )
    .await;
    error_message(
        &endpoint,
        "ListEventSources",
        json!({"EventBusArn":missing_bus}),
        404,
        "ResourceNotFoundException",
        "Resource does not exist",
    )
    .await;
    let wrong_id = format!(
        "{}/{}",
        bus.as_str().unwrap().rsplit_once('/').unwrap().0,
        "z".repeat(25)
    );
    error_message(
        &endpoint,
        "ListEventSources",
        json!({"EventBusArn":wrong_id}),
        404,
        "ResourceNotFoundException",
        "Event bus not found: errors",
    )
    .await;
    let absent = arn.replace("/source/", "/absent/");
    error_message(
        &endpoint,
        "RotateWebhookCredentials",
        json!({"EventSourceArn":absent}),
        400,
        "InvalidInputException",
        "ClientToken is required",
    )
    .await;
    error_message(&endpoint,"RotateWebhookCredentials",json!({"EventSourceArn":absent,"ClientToken":"rotate","Credential":{}}),400,"InvalidInputException","Credential must set exactly one of StaticTokenSecretValue, BasicHttpPassword or HmacSecretValue").await;
    stop(server).await;
}

#[tokio::test]
async fn refused_updates_and_rotations_preserve_credentials_and_webhook_delivery() {
    let dir = Directory::new();
    let (endpoint, server, store) = shared(&dir.0.join("state.sqlite"), None).await;
    let bus =
        ok(&endpoint, "CreateEventBus", json!({"Name":"immutable"})).await["EventBusArn"].clone();
    let source = ok(&endpoint, "CreateEventSource", create(&bus, "source")).await;
    let arn = &source["EventSourceArn"];
    let before = ok(
        &endpoint,
        "DescribeEventSource",
        json!({"EventSourceArn":arn}),
    )
    .await;
    let secret_id = &source["EventSourceDetails"]["WebhookDetails"]["SecretArn"];
    let secret_before = aws_mock::secretsmanager::handle(
        &store,
        &context(),
        "GetSecretValue",
        &json!({"SecretId":secret_id}),
    )
    .unwrap();
    for (auth, message) in [
        (
            json!({"BasicHttpAuthConfiguration":{"Username":"alice","Password":"replacement"}}),
            "UpdateEventSource does not accept SecretValue, Username or Password; webhook credentials change only through RotateWebhookCredentials",
        ),
        (
            json!({"BasicHttpAuthConfiguration":{}}),
            "The webhook authentication type can't be changed after the EventSource is created",
        ),
        (
            json!({"StaticTokenAuthConfiguration":{"TokenHttpHeader":"Host"}}),
            "WebhookEventsConfiguration.AuthConfiguration.StaticTokenAuthConfiguration.TokenHttpHeader can't be the header Host: it is not allowed. Header names are case-insensitive.",
        ),
    ] {
        error_message(&endpoint,"UpdateEventSource",json!({"EventSourceArn":arn,"Description":"must not commit","Configuration":{"WebhookEventsConfiguration":{"RoleArn":"arn:aws:iam::111111111111:role/webhook","AuthConfiguration":auth}}}),400,"InvalidInputException",message).await;
    }
    error_message(&endpoint,"RotateWebhookCredentials",json!({"EventSourceArn":arn,"ClientToken":"wrong","Credential":{"HmacSecretValue":"replacement"}}),400,"InvalidInputException","Credential must set StaticTokenSecretValue, because the authentication type of this EventSource is StaticTokenAuthConfiguration").await;
    assert_eq!(
        ok(
            &endpoint,
            "DescribeEventSource",
            json!({"EventSourceArn":arn})
        )
        .await,
        before
    );
    assert_eq!(
        aws_mock::secretsmanager::handle(
            &store,
            &context(),
            "GetSecretValue",
            &json!({"SecretId":secret_id})
        )
        .unwrap(),
        secret_before
    );
    assert_eq!(
        store
            .lock()
            .unwrap()
            .query_row("SELECT count(*) FROM eventbridgev2_rotations", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
    let url = reqwest::Url::parse(
        source["EventSourceDetails"]["WebhookDetails"]["WebhookUrl"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    let response = reqwest::Client::new()
        .post(format!("{endpoint}{}", url.path()))
        .header("host", url.host_str().unwrap())
        .header("X-Token", "supplied-credential")
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    ok(&endpoint, "RevokeResource", json!({"Arn":arn})).await;
    let mut configuration = configuration();
    configuration["WebhookEventsConfiguration"]["AuthConfiguration"]["StaticTokenAuthConfiguration"]
        ["SecretValue"] = json!("replacement");
    error_message(&endpoint,"UpdateEventSource",json!({"EventSourceArn":arn,"Configuration":configuration}),400,"InvalidInputException","UpdateEventSource does not accept SecretValue, Username or Password; webhook credentials change only through RotateWebhookCredentials").await;
    error_message(
        &endpoint,
        "UpdateEventSource",
        json!({"EventSourceArn":arn,"Description":"revoked"}),
        409,
        "InvalidStateException",
        "EventSource is revoked and cannot be updated",
    )
    .await;
    stop(server).await;
}

#[tokio::test]
async fn hmac_creation_rotation_and_ingestion_accept_the_same_base64_keys() {
    let dir = Directory::new();
    let (endpoint, server, store) = shared(&dir.0.join("state.sqlite"), None).await;
    let bus = ok(&endpoint, "CreateEventBus", json!({"Name":"hmac"})).await["EventBusArn"].clone();
    let mut request = create(&bus, "signed");
    // Java accepts nonzero unused bits in the final Base64 character.
    let secret = "AAAAAAAAAAAAAAAAAAAAAB==";
    request["Configuration"]["WebhookEventsConfiguration"]["AuthConfiguration"] = json!({"HmacAuthConfiguration":{"Algorithm":"SHA256","Encoding":"BASE64","SignatureHttpHeader":"X-Sig","SignedMessageComposition":"BODY","SecretEncoding":"BASE64","SecretValue":format!("whsec_{secret}")}});
    let source = ok(&endpoint, "CreateEventSource", request).await;
    let arn = &source["EventSourceArn"];
    for (value, message) in [
        (
            "abc-_abc-_abc-_abc-_abc-_",
            "Credential.HmacSecretValue must be standard Base64 when the SecretEncoding of the EventSource is BASE64",
        ),
        (
            "c2hvcnQ=",
            "Credential.HmacSecretValue cannot be used with the authentication settings of this EventSource",
        ),
    ] {
        error_message(&endpoint,"RotateWebhookCredentials",json!({"EventSourceArn":arn,"ClientToken":"invalid","Credential":{"HmacSecretValue":value}}),400,"InvalidInputException",message).await;
    }
    let replacement = "AQEBAQEBAQEBAQEBAQEBAR==";
    for (token, secret, key) in [("initial", secret, 0u8), ("replacement", replacement, 1u8)] {
        if token == "replacement" {
            ok(&endpoint,"RotateWebhookCredentials",json!({"EventSourceArn":arn,"ClientToken":token,"Credential":{"HmacSecretValue":format!("whsec_{secret}")}})).await;
        }
        let saved = aws_mock::secretsmanager::handle(
            &store,
            &context(),
            "GetSecretValue",
            &json!({"SecretId":source["EventSourceDetails"]["WebhookDetails"]["SecretArn"]}),
        )
        .unwrap();
        assert_eq!(saved["SecretString"], secret);
        let mut signature = Hmac::<Sha256>::new_from_slice(&[key; 16]).unwrap();
        signature.update(b"{}");
        let url = reqwest::Url::parse(
            source["EventSourceDetails"]["WebhookDetails"]["WebhookUrl"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        let response = reqwest::Client::new()
            .post(format!("{endpoint}{}", url.path()))
            .header("host", url.host_str().unwrap())
            .header("X-Sig", STANDARD.encode(signature.finalize().into_bytes()))
            .body("{}")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
    }
    stop(server).await;
}
