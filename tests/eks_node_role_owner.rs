#![cfg(feature = "iam")]
use aws_mock::{
    Context, Store,
    iam::{self, eks_node_roles::handle},
};
use serde_json::{Value, json};
const OWNER: &str = "11111111111111111111111111111111";
fn with_store(test: impl FnOnce(Store, Context, &std::path::Path)) {
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("eks-role-owner-{}", uuid::Uuid::new_v4()));
    let path = directory.join("state.sqlite");
    let store = Store::open(&path).unwrap();
    let ctx = Context::from_request(&axum::http::HeaderMap::new(), &"/".parse().unwrap(), "");
    test(store, ctx, &path);
    std::fs::remove_dir_all(directory).unwrap();
}
fn role(store: &Store, ctx: &Context, name: &str) -> Value {
    iam::handle(store,ctx,"CreateRole",&json!({"RoleName":name,"Path":"/workers/","AssumeRolePolicyDocument":r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ec2.amazonaws.com"},"Action":"sts:AssumeRole"}]}"#})).unwrap()["Role"].clone()
}
fn delete(store: &Store, ctx: &Context) -> Result<Value, aws_mock::Error> {
    iam::handle(store, ctx, "DeleteRole", &json!({"RoleName":"worker"}))
}
#[test]
fn ownership_survives_restart_and_blocks_deletion_across_regions() {
    with_store(|store, ctx, path| {
        let first = role(&store, &ctx, "worker");
        let input = json!({"owner":OWNER,"arn":first["Arn"]});
        let receipt = handle(&store, &ctx, "AcquireEksNodeRole", &input).unwrap();
        assert_eq!(receipt["roleId"], first["RoleId"]);
        assert_eq!(
            handle(&store, &ctx, "AcquireEksNodeRole", &input).unwrap(),
            receipt
        );
        let other = role(&store, &ctx, "other");
        assert_eq!(
            handle(
                &store,
                &ctx,
                "AcquireEksNodeRole",
                &json!({"owner":OWNER,"arn":other["Arn"]})
            )
            .unwrap_err()
            .code,
            "IdempotentParameterMismatch"
        );
        let mut region = ctx.clone();
        region.region = "eu-west-1".into();
        handle(&store, &region, "AcquireEksNodeRole", &input).unwrap();
        assert_eq!(delete(&store, &ctx).unwrap_err().code, "DeleteConflict");
        drop(store);
        let store = Store::open(path).unwrap();
        assert_eq!(
            handle(&store, &ctx, "AcquireEksNodeRole", &input).unwrap(),
            receipt
        );
        handle(&store, &ctx, "ReleaseEksNodeRole", &json!({"owner":OWNER})).unwrap();
        assert_eq!(delete(&store, &ctx).unwrap_err().code, "DeleteConflict");
        handle(
            &store,
            &region,
            "ReleaseEksNodeRole",
            &json!({"owner":OWNER}),
        )
        .unwrap();
        delete(&store, &ctx).unwrap();
        let recreated = role(&store, &ctx, "worker");
        assert_eq!(first["Arn"], recreated["Arn"]);
        assert_ne!(first["RoleId"], recreated["RoleId"]);
        assert!(handle(&store, &ctx, "AcquireEksNodeRole", &input).is_err());
        let fresh = json!({"owner":"2".repeat(32),"arn":recreated["Arn"]});
        assert_eq!(
            handle(&store, &ctx, "AcquireEksNodeRole", &fresh).unwrap()["roleId"],
            recreated["RoleId"]
        );
        handle(&store, &ctx, "ReleaseEksNodeRole", &json!({"owner":OWNER})).unwrap();
        assert_eq!(delete(&store, &ctx).unwrap_err().code, "DeleteConflict");
    });
}
#[test]
fn validation_scopes_and_release_before_acquire() {
    with_store(|store, ctx, _| {
        let first = role(&store, &ctx, "worker");
        let arn = first["Arn"].as_str().unwrap();
        for bad in [
            arn.replace("/workers/", "/missing/"),
            arn.replace("worker", "WORKER"),
            arn.replace(":role/", ":user/"),
            arn.replace("/workers/", "/aws-service-role/"),
            arn.replace(&ctx.account, "999999999999"),
            arn.replace("arn:aws:", "arn:aws-cn:"),
        ] {
            assert!(
                handle(
                    &store,
                    &ctx,
                    "AcquireEksNodeRole",
                    &json!({"owner":OWNER,"arn":bad})
                )
                .is_err(),
                "{bad}"
            );
        }
        for owner in ["", "bad", "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz"] {
            assert!(
                handle(
                    &store,
                    &ctx,
                    "AcquireEksNodeRole",
                    &json!({"owner":owner,"arn":arn})
                )
                .is_err()
            );
        }
        let mut other = ctx.clone();
        other.account = "999999999999".into();
        role(&store, &other, "worker");
        handle(
            &store,
            &other,
            "ReleaseEksNodeRole",
            &json!({"owner":OWNER}),
        )
        .unwrap();
        handle(
            &store,
            &ctx,
            "AcquireEksNodeRole",
            &json!({"owner":OWNER,"arn":arn}),
        )
        .unwrap();
        delete(&store, &other).unwrap();
        assert_eq!(delete(&store, &ctx).unwrap_err().code, "DeleteConflict");
        let mut china = ctx.clone();
        china.region = "cn-north-1".into();
        let cn = role(&store, &china, "worker");
        handle(
            &store,
            &china,
            "AcquireEksNodeRole",
            &json!({"owner":OWNER,"arn":cn["Arn"]}),
        )
        .unwrap();
        handle(&store, &ctx, "ReleaseEksNodeRole", &json!({"owner":OWNER})).unwrap();
        delete(&store, &ctx).unwrap();
        assert_eq!(delete(&store, &china).unwrap_err().code, "DeleteConflict");
        handle(
            &store,
            &china,
            "ReleaseEksNodeRole",
            &json!({"owner":"2".repeat(32)}),
        )
        .unwrap();
        assert!(
            handle(
                &store,
                &china,
                "AcquireEksNodeRole",
                &json!({"owner":"2".repeat(32),"arn":cn["Arn"]})
            )
            .is_err()
        );
    });
}
#[test]
fn failed_acquisition_and_release_commits_preserve_dependency() {
    with_store(|store, ctx, _| {
        let first = role(&store, &ctx, "worker");
        let input = json!({"owner":OWNER,"arn":first["Arn"]});
        store.lock().unwrap().execute_batch("CREATE TRIGGER fail BEFORE INSERT ON iam_eks_node_roles BEGIN SELECT RAISE(FAIL,'acquisition failed'); END;").unwrap();
        assert!(handle(&store, &ctx, "AcquireEksNodeRole", &input).is_err());
        delete(&store, &ctx).unwrap();
        role(&store, &ctx, "worker");
        store
            .lock()
            .unwrap()
            .execute_batch("DROP TRIGGER fail;")
            .unwrap();
        handle(&store, &ctx, "AcquireEksNodeRole", &input).unwrap();
        store.lock().unwrap().execute_batch("CREATE TRIGGER fail BEFORE UPDATE OF released ON iam_eks_node_roles BEGIN SELECT RAISE(FAIL,'release failed'); END;").unwrap();
        assert!(handle(&store, &ctx, "ReleaseEksNodeRole", &json!({"owner":OWNER})).is_err());
        assert_eq!(delete(&store, &ctx).unwrap_err().code, "DeleteConflict");
        store
            .lock()
            .unwrap()
            .execute_batch("DROP TRIGGER fail;")
            .unwrap();
        handle(&store, &ctx, "ReleaseEksNodeRole", &json!({"owner":OWNER})).unwrap();
        delete(&store, &ctx).unwrap();
    });
}
