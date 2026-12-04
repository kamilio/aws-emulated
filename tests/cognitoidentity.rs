#![cfg(feature = "cognitoidentity")]
use aws_mock::{Context, Store, cognitoidentity};
use serde_json::{Value, json};
use std::sync::{Arc, Barrier};
struct Directory(std::path::PathBuf);
impl Directory {
    fn new() -> Self {
        Self(
            std::env::current_dir()
                .unwrap()
                .join(".work")
                .join(format!("identity-{}", uuid::Uuid::new_v4())),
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
    cognitoidentity::handle(store, &ctx(), action, &input).unwrap()
}
fn create(store: &Store) -> Value {
    call(
        store,
        "CreateIdentityPool",
        json!({"IdentityPoolName":"app pool","AllowUnauthenticatedIdentities":false,"IdentityPoolTags":{"original":"value"},"DeveloperProviderName":"app.test","AllowClassicFlow":true,"CognitoIdentityProviders":[{"ProviderName":"provider","ClientId":"client","ServerSideTokenCheck":true}]}),
    )
}
fn arn(id: &Value) -> String {
    format!(
        "arn:aws:cognito-identity:us-east-1:111111111111:identitypool/{}",
        id.as_str().unwrap()
    )
}
#[test]
fn replacement_preserves_roles_and_principal_maps_across_restart_and_delete() {
    let dir = Directory::new();
    let store = dir.open();
    let pool = create(&store);
    let id = &pool["IdentityPoolId"];
    call(
        &store,
        "SetIdentityPoolRoles",
        json!({"IdentityPoolId":id,"Roles":{"authenticated":"arn:aws:iam::111111111111:role/app"},"RoleMappings":{"provider:client":{"Type":"Token","AmbiguousRoleResolution":"Deny"}}}),
    );
    call(
        &store,
        "SetPrincipalTagAttributeMap",
        json!({"IdentityPoolId":id,"IdentityProviderName":"provider","UseDefaults":true,"PrincipalTags":{"team":"custom:team"}}),
    );
    let roles = call(&store, "GetIdentityPoolRoles", json!({"IdentityPoolId":id}));
    let principal = call(
        &store,
        "GetPrincipalTagAttributeMap",
        json!({"IdentityPoolId":id,"IdentityProviderName":"provider"}),
    );
    let updated = call(
        &store,
        "UpdateIdentityPool",
        json!({"IdentityPoolId":id,"IdentityPoolName":"renamed","AllowUnauthenticatedIdentities":true}),
    );
    assert_eq!(
        updated,
        json!({"IdentityPoolId":id,"IdentityPoolName":"renamed","DeveloperProviderName":"app.test","AllowUnauthenticatedIdentities":true,"AllowClassicFlow":false,"SupportedLoginProviders":{},"OpenIdConnectProviderARNs":[],"SamlProviderARNs":[],"CognitoIdentityProviders":[],"IdentityPoolTags":{"original":"value"}})
    );
    drop(store);
    let store = dir.open();
    assert_eq!(
        call(&store, "DescribeIdentityPool", json!({"IdentityPoolId":id})),
        updated
    );
    assert_eq!(
        call(&store, "GetIdentityPoolRoles", json!({"IdentityPoolId":id})),
        roles
    );
    assert_eq!(
        call(
            &store,
            "GetPrincipalTagAttributeMap",
            json!({"IdentityPoolId":id,"IdentityProviderName":"provider"})
        ),
        principal
    );
    assert_eq!(
        call(
            &store,
            "GetPrincipalTagAttributeMap",
            json!({"IdentityPoolId":id,"IdentityProviderName":"other"})
        ),
        json!({"IdentityPoolId":id,"IdentityProviderName":"other","UseDefaults":false,"PrincipalTags":{}})
    );
    call(&store, "DeleteIdentityPool", json!({"IdentityPoolId":id}));
    for action in [
        "DescribeIdentityPool",
        "GetIdentityPoolRoles",
        "GetPrincipalTagAttributeMap",
        "DeleteIdentityPool",
    ] {
        let e = cognitoidentity::handle(
            &store,
            &ctx(),
            action,
            &json!({"IdentityPoolId":id,"IdentityProviderName":"provider"}),
        )
        .unwrap_err();
        assert_eq!(e.status, 404);
        assert_eq!(e.code, "ResourceNotFoundException");
    }
    assert_eq!(
        call(&store, "ListIdentityPools", json!({})),
        json!({"IdentityPools":[]})
    );
}
#[test]
fn scope_pagination_and_arn_directed_tags() {
    let dir = Directory::new();
    let store = dir.open();
    let first = create(&store);
    create(&store);
    create(&store);
    let id = &first["IdentityPoolId"];
    let mut other = ctx();
    other.account = "222222222222".into();
    assert!(
        cognitoidentity::handle(
            &store,
            &other,
            "DescribeIdentityPool",
            &json!({"IdentityPoolId":id})
        )
        .is_err()
    );
    assert!(
        cognitoidentity::handle(
            &store,
            &other,
            "TagResource",
            &json!({"ResourceArn":arn(id),"Tags":{"bad":"tag"}})
        )
        .is_err()
    );
    let mut region = ctx();
    region.region = "eu-west-1".into();
    cognitoidentity::handle(
        &store,
        &region,
        "TagResource",
        &json!({"ResourceArn":arn(id),"Tags":{"remote":"yes"}}),
    )
    .unwrap();
    assert_eq!(
        call(
            &store,
            "ListTagsForResource",
            json!({"ResourceArn":arn(id)})
        )["Tags"]["remote"],
        "yes"
    );
    assert_eq!(
        cognitoidentity::handle(&store, &region, "ListIdentityPools", &json!({})).unwrap(),
        json!({"IdentityPools":[]})
    );
    let mut china = ctx();
    china.region = "cn-north-1".into();
    let china_pool = cognitoidentity::handle(
        &store,
        &china,
        "CreateIdentityPool",
        &json!({"IdentityPoolName":"china","AllowUnauthenticatedIdentities":false}),
    )
    .unwrap();
    let china_arn = format!(
        "arn:aws-cn:cognito-identity:cn-north-1:111111111111:identitypool/{}",
        china_pool["IdentityPoolId"].as_str().unwrap()
    );
    call(
        &store,
        "TagResource",
        json!({"ResourceArn":china_arn,"Tags":{"partition":"china"}}),
    );
    assert_eq!(
        cognitoidentity::handle(
            &store,
            &china,
            "DescribeIdentityPool",
            &json!({"IdentityPoolId":china_pool["IdentityPoolId"]})
        )
        .unwrap()["IdentityPoolTags"]["partition"],
        "china"
    );
    assert!(
        cognitoidentity::handle(
            &store,
            &ctx(),
            "ListTagsForResource",
            &json!({"ResourceArn":china_arn.replace("aws-cn:","aws:")})
        )
        .is_err()
    );
    let mut ids = Vec::new();
    let mut input = json!({"MaxResults":1});
    loop {
        let page = call(&store, "ListIdentityPools", input.clone());
        for pool in page["IdentityPools"].as_array().unwrap() {
            assert_eq!(pool.as_object().unwrap().len(), 2);
            ids.push(pool["IdentityPoolId"].as_str().unwrap().to_string());
        }
        if let Some(next) = page.get("NextToken") {
            input["NextToken"] = next.clone();
        } else {
            break;
        }
    }
    assert_eq!(ids.len(), 3);
    assert!(ids.windows(2).all(|w| w[0] < w[1]));
    assert_eq!(
        call(
            &store,
            "ListIdentityPools",
            json!({"NextToken":"2147483647"})
        ),
        json!({"IdentityPools":[]})
    );
    for token in ["-1", "1.0", "bad", "2147483648", " 1"] {
        assert!(
            cognitoidentity::handle(
                &store,
                &ctx(),
                "ListIdentityPools",
                &json!({"NextToken":token})
            )
            .is_err()
        );
    }
    for max in [0, 61, -1] {
        assert!(
            cognitoidentity::handle(
                &store,
                &ctx(),
                "ListIdentityPools",
                &json!({"MaxResults":max})
            )
            .is_err()
        );
    }
    call(
        &store,
        "UntagResource",
        json!({"ResourceArn":arn(id),"TagKeys":["remote"]}),
    );
    assert!(
        call(
            &store,
            "ListTagsForResource",
            json!({"ResourceArn":arn(id)})
        )["Tags"]
            .get("remote")
            .is_none()
    );
}
#[test]
fn concurrent_changes_and_failed_writes_preserve_committed_state() {
    let dir = Directory::new();
    let store = Arc::new(dir.open());
    let pool = create(&store);
    let id = pool["IdentityPoolId"].clone();
    let barrier = Arc::new(Barrier::new(25));
    std::thread::scope(|scope| {
        for n in 0..25 {
            let store = store.clone();
            let barrier = barrier.clone();
            let id = id.clone();
            scope.spawn(move || {
            barrier.wait();
            if n<12 { call(&store,"TagResource",json!({"ResourceArn":arn(&id),"Tags":{format!("key{n}"):n}})); }
            else if n<23 { call(&store,"SetPrincipalTagAttributeMap",json!({"IdentityPoolId":id,"IdentityProviderName":format!("provider{n}"),"PrincipalTags":{"team":n}})); }
            else if n==23 { call(&store,"SetIdentityPoolRoles",json!({"IdentityPoolId":id,"Roles":{"authenticated":"app-role"}})); }
            else { call(&store,"UpdateIdentityPool",json!({"IdentityPoolId":id,"IdentityPoolName":"concurrent update","AllowUnauthenticatedIdentities":true})); }
        });
        }
    });
    assert_eq!(
        call(
            &store,
            "ListTagsForResource",
            json!({"ResourceArn":arn(&id)})
        )["Tags"]
            .as_object()
            .unwrap()
            .len(),
        13
    );
    for n in 12..23 {
        assert_eq!(
            call(
                &store,
                "GetPrincipalTagAttributeMap",
                json!({"IdentityPoolId":id,"IdentityProviderName":format!("provider{n}")})
            )["PrincipalTags"]["team"],
            n.to_string()
        );
    }
    assert_eq!(
        call(&store, "GetIdentityPoolRoles", json!({"IdentityPoolId":id}))["Roles"]["authenticated"],
        "app-role"
    );
    let original = call(&store, "DescribeIdentityPool", json!({"IdentityPoolId":id}));
    let db = rusqlite::Connection::open(dir.0.join("state.sqlite")).unwrap();
    db.execute_batch("CREATE TRIGGER fail_identity BEFORE UPDATE ON cognitoidentity_pools BEGIN SELECT RAISE(FAIL,'failed checkpoint'); END;").unwrap();
    for (action, input) in [
        (
            "TagResource",
            json!({"ResourceArn":arn(&id),"Tags":{"failed":"tag"}}),
        ),
        (
            "SetIdentityPoolRoles",
            json!({"IdentityPoolId":id,"Roles":{"unauthenticated":"changed"}}),
        ),
        (
            "SetPrincipalTagAttributeMap",
            json!({"IdentityPoolId":id,"IdentityProviderName":"provider12","UseDefaults":true}),
        ),
        (
            "UpdateIdentityPool",
            json!({"IdentityPoolId":id,"IdentityPoolName":"failed update","AllowUnauthenticatedIdentities":true}),
        ),
    ] {
        assert_eq!(
            cognitoidentity::handle(&store, &ctx(), action, &input)
                .unwrap_err()
                .code,
            "InternalError"
        );
    }
    assert_eq!(
        call(&store, "DescribeIdentityPool", json!({"IdentityPoolId":id})),
        original
    );
    assert_eq!(
        call(&store, "GetIdentityPoolRoles", json!({"IdentityPoolId":id}))["Roles"]["authenticated"],
        "app-role"
    );
    assert_eq!(
        call(
            &store,
            "GetPrincipalTagAttributeMap",
            json!({"IdentityPoolId":id,"IdentityProviderName":"provider12"})
        )["PrincipalTags"]["team"],
        "12"
    );
    db.execute_batch("DROP TRIGGER fail_identity").unwrap();
    call(
        &store,
        "TagResource",
        json!({"ResourceArn":arn(&id),"Tags":{"recovered":"yes"}}),
    );
}
#[test]
fn validation_order_and_coercions_match_upstream() {
    let dir = Directory::new();
    let store = dir.open();
    let pool = create(&store);
    let id = &pool["IdentityPoolId"];
    for action in ["CreateIdentityPool", "UpdateIdentityPool"] {
        let e = cognitoidentity::handle(&store, &ctx(), action, &json!({})).unwrap_err();
        assert_eq!(e.code, "ValidationException");
        for value in [json!("true"), json!(1), json!({})] {
            let e = cognitoidentity::handle(
                &store,
                &ctx(),
                action,
                &json!({"AllowUnauthenticatedIdentities":value}),
            )
            .unwrap_err();
            assert_eq!(e.code, "SerializationException");
        }
    }
    let e=cognitoidentity::handle(&store,&ctx(),"UpdateIdentityPool",&json!({"IdentityPoolId":"missing","AllowUnauthenticatedIdentities":false,"IdentityPoolName":"bad/name"})).unwrap_err();
    assert_eq!(e.status, 404);
    for name in ["", " ", "bad/name", "é", &"a".repeat(129)] {
        assert!(
            cognitoidentity::handle(
                &store,
                &ctx(),
                "CreateIdentityPool",
                &json!({"IdentityPoolName":name,"AllowUnauthenticatedIdentities":false})
            )
            .is_err()
        );
    }
    for name in ["", "with space", "é", &"a".repeat(129)] {
        assert!(cognitoidentity::handle(&store,&ctx(),"CreateIdentityPool",&json!({"IdentityPoolName":"valid","DeveloperProviderName":name,"AllowUnauthenticatedIdentities":false})).is_err());
    }
    for input in [
        json!({}),
        json!({"Roles":null}),
        json!({"Roles":{"admin":"role"}}),
        json!({"Roles":{"authenticated":" "}}),
        json!({"Roles":{"authenticated":"role"},"RoleMappings":{"provider":{"Type":"Bad"}}}),
        json!({"Roles":{"authenticated":"role"},"RoleMappings":{"provider":{"Type":"Rules","RulesConfiguration":{"Rules":[]}}}}),
    ] {
        let mut input = input;
        input["IdentityPoolId"] = id.clone();
        assert!(cognitoidentity::handle(&store, &ctx(), "SetIdentityPoolRoles", &input).is_err());
    }
    assert_eq!(
        call(&store, "GetIdentityPoolRoles", json!({"IdentityPoolId":id}))["Roles"],
        json!({})
    );
    let coerced = call(
        &store,
        "CreateIdentityPool",
        json!({"IdentityPoolName":123,"AllowUnauthenticatedIdentities":true,"AllowClassicFlow":"true","IdentityPoolTags":{"number":12,"nil":null,"obj":{}},"SamlProviderARNs":[false,null,{}],"CognitoIdentityProviders":[{"ServerSideTokenCheck":1}]}),
    );
    assert_eq!(coerced["IdentityPoolName"], "123");
    assert_eq!(coerced["AllowClassicFlow"], true);
    assert_eq!(
        coerced["IdentityPoolTags"],
        json!({"number":"12","nil":"null","obj":""})
    );
    assert_eq!(coerced["SamlProviderARNs"], json!(["false", "null", ""]));
    assert_eq!(
        coerced["CognitoIdentityProviders"][0],
        json!({"ProviderName":null,"ClientId":null,"ServerSideTokenCheck":true})
    );
    for action in [
        "GetId",
        "GetCredentialsForIdentity",
        "GetOpenIdToken",
        "Unknown",
    ] {
        assert_eq!(
            cognitoidentity::handle(&store, &ctx(), action, &json!({}))
                .unwrap_err()
                .code,
            "UnknownOperationException"
        );
    }
}
#[tokio::test]
async fn embedded_http_and_cli_parser_use_the_same_contract() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let dir = Directory::new();
    let router = cognitoidentity::router(dir.0.join("state.sqlite")).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    for (action, body, expected) in [
        (
            "CreateIdentityPool",
            r#"{"IdentityPoolName":"embedded","AllowUnauthenticatedIdentities":false}"#,
            200,
        ),
        ("ListIdentityPools", "", 200),
        ("ListIdentityPools", "[]", 400),
        ("ListIdentityPools", "{} trailing", 400),
        (
            "DescribeIdentityPool",
            r#"{"IdentityPoolId":"missing"}"#,
            404,
        ),
    ] {
        let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
        socket.write_all(format!("POST / HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nX-Amz-Target: AWSCognitoIdentityService.{action}\r\nContent-Type: application/x-amz-json-1.1\r\nContent-Length: {}\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
        let mut raw = String::new();
        socket.read_to_string(&mut raw).await.unwrap();
        let (headers, body_response) = raw.split_once("\r\n\r\n").unwrap();
        assert!(
            headers.starts_with(&format!("HTTP/1.1 {expected}")),
            "{raw}"
        );
        assert!(headers.contains("x-amzn-requestid"));
        let response: Value = serde_json::from_str(body_response).unwrap();
        if action == "ListIdentityPools" && expected == 200 {
            assert_eq!(response["IdentityPools"].as_array().unwrap().len(), 1);
        }
        if expected == 400 {
            assert_eq!(response["__type"], "SerializationException");
        }
        #[cfg(feature = "cli")]
        {
            let mut headers = axum::http::HeaderMap::new();
            headers.insert(
                "x-amz-target",
                format!("AWSCognitoIdentityService.{action}")
                    .parse()
                    .unwrap(),
            );
            let parsed = aws_mock::protocol::Request::parse(
                &axum::http::Method::POST,
                &"/".parse().unwrap(),
                &headers,
                body.as_bytes(),
            );
            if expected == 400 {
                assert_eq!(parsed.err().unwrap().code, "SerializationException");
            } else {
                assert_eq!(parsed.unwrap().service, "cognito-identity");
            }
        }
    }
    server.abort();
    let _ = server.await;
}

#[test]
fn empty_roles_detach_without_deleting_the_pool_or_principal_maps() {
    let dir = Directory::new();
    let store = dir.open();
    let pool = create(&store);
    let id = &pool["IdentityPoolId"];
    call(
        &store,
        "SetIdentityPoolRoles",
        json!({"IdentityPoolId":id,"Roles":{"authenticated":"role"},"RoleMappings":{"provider":{"Type":"Token"}}}),
    );
    let principal = call(
        &store,
        "SetPrincipalTagAttributeMap",
        json!({"IdentityPoolId":id,"IdentityProviderName":"provider","PrincipalTags":{"team":"custom:team"}}),
    );
    call(
        &store,
        "SetIdentityPoolRoles",
        json!({"IdentityPoolId":id,"Roles":{},"RoleMappings":{}}),
    );
    assert_eq!(
        call(&store, "GetIdentityPoolRoles", json!({"IdentityPoolId":id})),
        json!({"IdentityPoolId":id,"Roles":{},"RoleMappings":{}})
    );
    assert_eq!(
        call(&store, "DescribeIdentityPool", json!({"IdentityPoolId":id})),
        pool
    );
    assert_eq!(
        call(
            &store,
            "GetPrincipalTagAttributeMap",
            json!({"IdentityPoolId":id,"IdentityProviderName":"provider"})
        ),
        principal
    );
}

#[test]
fn pool_updates_preserve_omitted_tags_and_immutable_developer_provider() {
    let dir = Directory::new();
    let store = dir.open();
    let pool = create(&store);
    let id = &pool["IdentityPoolId"];
    for proposed in [json!(null), json!("new.domain")] {
        let updated = call(
            &store,
            "UpdateIdentityPool",
            json!({"IdentityPoolId":id,"IdentityPoolName":"updated","AllowUnauthenticatedIdentities":true,"DeveloperProviderName":proposed}),
        );
        assert_eq!(updated["DeveloperProviderName"], "app.test");
        assert_eq!(updated["IdentityPoolTags"], json!({"original":"value"}));
    }
    let updated = call(
        &store,
        "UpdateIdentityPool",
        json!({"IdentityPoolId":id,"IdentityPoolName":"updated","AllowUnauthenticatedIdentities":true,"IdentityPoolTags":{}}),
    );
    assert_eq!(updated["IdentityPoolTags"], json!({}));
    assert_eq!(updated["DeveloperProviderName"], "app.test");
    let fresh = call(
        &store,
        "CreateIdentityPool",
        json!({"IdentityPoolName":"fresh","AllowUnauthenticatedIdentities":false}),
    );
    let updated = call(
        &store,
        "UpdateIdentityPool",
        json!({"IdentityPoolId":fresh["IdentityPoolId"],"IdentityPoolName":"fresh","AllowUnauthenticatedIdentities":false,"DeveloperProviderName":"first.domain"}),
    );
    assert_eq!(updated["DeveloperProviderName"], "first.domain");
}
