#![cfg(all(feature = "iam", feature = "sts"))]
use aws_mock::{Context, Store, iam, sts};
use serde_json::json;

#[test]
fn embedded_sts_uses_current_policies_and_never_issues_after_a_deny() {
    let path = std::env::current_dir().unwrap().join(".work").join(format!("sts-auth-{}", uuid::Uuid::new_v4()));
    let store = Store::open(&path.join("state.sqlite")).unwrap();
    let root = Context { account: "000000000000".into(), region: "us-east-1".into(),
        endpoint: "http://localhost".into(), access_key: "test".into(), identity: None };
    let user = iam::handle(&store, &root, "CreateUser", &json!({"UserName":"issuer"})).unwrap()["User"].clone();
    let mut caller = root.clone();
    caller.identity = Some(json!({"Account":root.account,"Arn":user["Arn"],"UserId":user["UserId"]}));
    let input = json!({"Name":"developer"});
    assert_eq!(sts::handle(&store, &caller, "GetFederationToken", &input).unwrap_err().code, "AccessDenied");
    let grant = json!({"Statement":[{"Effect":"Allow","Action":"sts:*","Resource":"*"}]});
    iam::handle(&store, &root, "PutUserPolicy", &json!({"UserName":"issuer","PolicyName":"sessions","PolicyDocument":grant.to_string()})).unwrap();
    assert!(sts::handle(&store, &caller, "GetFederationToken", &input).unwrap()["Credentials"].is_object());
    let role = iam::handle(&store, &root, "CreateRole", &json!({"RoleName":"target","AssumeRolePolicyDocument":json!({
        "Statement":[{"Effect":"Allow","Principal":{"AWS":user["Arn"]},"Action":"sts:AssumeRole"}]
    }).to_string()})).unwrap()["Role"].clone();
    let assume = json!({"RoleArn":role["Arn"],"RoleSessionName":"session"});
    assert!(sts::handle(&store, &caller, "AssumeRole", &assume).unwrap()["Credentials"].is_object());
    // Request-local remote evidence cannot replace current policies in a local catalog.
    caller.identity.as_mut().unwrap()["_StsPolicySnapshot"] = json!({"Entity":user,"Policies":[grant],"Boundary":null});
    iam::handle(&store, &root, "PutUserPolicy", &json!({"UserName":"issuer","PolicyName":"sessions","PolicyDocument":json!({
        "Statement":[{"Effect":"Deny","Action":"sts:*","Resource":"*"}]
    }).to_string()})).unwrap();
    assert_eq!(sts::handle(&store, &caller, "GetFederationToken", &input).unwrap_err().code, "AccessDenied");
    assert_eq!(sts::handle(&store, &caller, "AssumeRole", &assume).unwrap_err().code, "AccessDenied");
    assert_eq!(store.lock().unwrap().query_row("SELECT count(*) FROM local_credentials", [], |r|r.get::<_, i64>(0)).unwrap(), 2);
    assert_eq!(sts::handle(&store, &caller, "GetCallerIdentity", &json!({})).unwrap()["Arn"], user["Arn"]);
    assert!(sts::handle(&store, &caller, "GetSessionToken", &json!({})).unwrap()["Credentials"].is_object());
    drop(store);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn embedded_sts_does_not_promote_unresolved_keys_or_expired_sessions_to_root() {
    let path = std::env::current_dir().unwrap().join(".work").join(format!("sts-auth-{}", uuid::Uuid::new_v4()));
    let store = Store::open(&path.join("state.sqlite")).unwrap();
    let mut caller = Context { account:"000000000000".into(),region:"us-east-1".into(),endpoint:String::new(),
        access_key:"AKIA0000000000000000".into(),identity:None };
    for action in ["GetCallerIdentity", "GetSessionToken", "GetFederationToken"] {
        assert_eq!(sts::handle(&store,&caller,action,&json!({"Name":"invalid"})).unwrap_err().code,"InvalidClientTokenId");
    }
    caller.identity = Some(json!({"Arn":"arn:aws:iam::000000000000:root","UserId":"000000000000","SessionType":"Session","Expiration":1}));
    assert_eq!(sts::handle(&store,&caller,"GetCallerIdentity",&json!({})).unwrap_err().code,"ExpiredToken");
    drop(store);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn embedded_session_policy_survives_credential_resolution_without_discovery() {
    let path = std::env::current_dir().unwrap().join(".work").join(format!("sts-policy-{}", uuid::Uuid::new_v4()));
    let store = Store::open(&path.join("state.sqlite")).unwrap();
    let root = Context { account: "000000000000".into(), region: "us-east-1".into(),
        endpoint: "http://localhost".into(), access_key: "test".into(), identity: None };
    let role = iam::handle(&store, &root, "CreateRole", &json!({
        "RoleName":"scoped", "AssumeRolePolicyDocument":json!({"Statement":[{
            "Effect":"Allow", "Principal":{"AWS":"arn:aws:iam::000000000000:root"}, "Action":"sts:AssumeRole"
        }]}).to_string()
    })).unwrap()["Role"].clone();
    iam::handle(&store, &root, "PutRolePolicy", &json!({
        "RoleName":"scoped", "PolicyName":"base", "PolicyDocument":json!({"Statement":[{
            "Effect":"Allow", "Action":"iam:*", "Resource":"*"
        }]}).to_string()
    })).unwrap();
    let result = sts::handle(&store, &root, "AssumeRole", &json!({
        "RoleArn":role["Arn"], "RoleSessionName":"scoped", "Policy":json!({"Statement":[{
            "Effect":"Allow", "Action":"iam:ListRoles", "Resource":"*"
        }]}).to_string()
    })).unwrap();
    let credentials = &result["Credentials"];
    let mut headers = axum::http::HeaderMap::new();
    headers.insert("authorization", format!("AWS4-HMAC-SHA256 Credential={}/19700101/us-east-1/iam/aws4_request",
        credentials["AccessKeyId"].as_str().unwrap()).parse().unwrap());
    headers.insert("x-amz-security-token", credentials["SessionToken"].as_str().unwrap().parse().unwrap());
    let uri = "/".parse().unwrap();
    let mut caller = Context::from_request(&headers, &uri, &root.endpoint);
    caller.resolve_credentials(&store, &headers, &uri).unwrap();
    assert!(iam::handle(&store, &caller, "ListRoles", &json!({})).is_ok());
    assert_eq!(iam::handle(&store, &caller, "ListUsers", &json!({})).unwrap_err().code, "AccessDenied");
    drop(store);
    std::fs::remove_dir_all(path).unwrap();
}
