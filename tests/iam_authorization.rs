#![cfg(feature = "iam")]
use aws_mock::{Context, Store, iam};
use serde_json::json;

#[test]
fn embedded_iam_enforces_current_policies_inside_the_operation_transaction() {
    let root = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("iam-auth-{}", uuid::Uuid::new_v4()));
    let store = Store::open(&root.join("state.sqlite")).unwrap();
    let admin = Context {
        account: "000000000000".into(),
        region: "us-east-1".into(),
        endpoint: String::new(),
        identity: None,
        access_key: "test".into(),
    };
    let user = iam::handle(
        &store,
        &admin,
        "CreateUser",
        &json!({"UserName":"operator","Path":"/local/"}),
    )
    .unwrap()["User"]
        .clone();
    let mut caller = admin.clone();
    caller.identity =
        Some(json!({"Account":admin.account,"Arn":user["Arn"],"UserId":user["UserId"]}));
    assert_eq!(
        iam::handle(&store, &caller, "CreateUser", &json!({"UserName":"denied"}))
            .unwrap_err()
            .code,
        "AccessDenied"
    );
    assert_eq!(
        iam::handle(&store, &admin, "ListUsers", &json!({})).unwrap()["Users"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    iam::handle(&store,&admin,"PutUserPolicy",&json!({"UserName":"operator","PolicyName":"self","PolicyDocument":json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:GetUser","Resource":user["Arn"]}]}).to_string()})).unwrap();
    assert_eq!(
        iam::handle(&store, &caller, "GetUser", &json!({})).unwrap()["User"]["Arn"],
        user["Arn"]
    );
    iam::handle(
        &store,
        &admin,
        "DeleteUserPolicy",
        &json!({"UserName":"operator","PolicyName":"self"}),
    )
    .unwrap();
    assert_eq!(
        iam::handle(&store, &caller, "GetUser", &json!({}))
            .unwrap_err()
            .code,
        "AccessDenied"
    );
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}
