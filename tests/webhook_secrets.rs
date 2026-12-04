#![cfg(all(feature = "secretsmanager", feature = "discovery", feature = "kms"))]
use aws_mock::{Context, Store, secretsmanager as secrets};
use serde_json::{Value, json};
use std::{path::PathBuf, sync::Arc};
struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        let path = std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("webhook-secrets-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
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
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    }
}
fn request(auth: &str) -> Value {
    json!({"Token":uuid::Uuid::new_v4().to_string(),"Owner":"arn:aws:events:us-east-1:111111111111:event-sourcev2/webhook/hook/abcdefghijklmnopqrstuvwxy","AuthType":auth})
}
async fn call(store: &Store, action: &str, input: Value) -> Value {
    secrets::handle_webhook(store, &ctx(), action, &input, None)
        .await
        .unwrap()
}
fn value(store: &Store, arn: &Value, stage: &str) -> Value {
    secrets::handle(
        store,
        &ctx(),
        "GetSecretValue",
        &json!({"SecretId":arn,"VersionStage":stage}),
    )
    .unwrap()
}
fn key(store: &Store) -> String {
    aws_mock::kms::handle(store, &ctx(), "CreateKey", &json!({})).unwrap()["KeyMetadata"]["Arn"]
        .as_str()
        .unwrap()
        .into()
}

#[tokio::test]
async fn credentials_are_encrypted_and_replayed_without_storing_request_values() {
    let dir = Directory::new();
    let store = Store::open(&dir.0.join("state.sqlite")).unwrap();
    for auth in ["STATIC_TOKEN", "HMAC", "BASIC"] {
        let mut input = request(auth);
        input["SecretValue"] = json!("never-store-plaintext-credential");
        if auth == "BASIC" {
            input["Username"] = json!("alice");
        }
        let created = call(&store, "AcquireWebhookSecret", input.clone()).await;
        assert_eq!(
            call(&store, "AcquireWebhookSecret", input.clone()).await,
            created
        );
        let expected = if auth == "BASIC" {
            "{\"username\":\"alice\",\"password\":\"never-store-plaintext-credential\"}"
        } else {
            "never-store-plaintext-credential"
        };
        assert_eq!(
            value(&store, &created["ARN"], "AWSCURRENT")["SecretString"],
            expected
        );
        let described = secrets::handle(
            &store,
            &ctx(),
            "DescribeSecret",
            &json!({"SecretId":created["ARN"]}),
        )
        .unwrap();
        assert_eq!(described["OwningService"], "events-webhook");
        assert!(
            described["Name"]
                .as_str()
                .unwrap()
                .starts_with("events-webhook!")
        );
        input["SecretValue"] = json!("different");
        assert_eq!(
            secrets::handle_webhook(&store, &ctx(), "AcquireWebhookSecret", &input, None)
                .await
                .unwrap_err()
                .code,
            "IdempotentParameterMismatchException"
        );
        assert_eq!(
            secrets::handle(
                &store,
                &ctx(),
                "UpdateSecret",
                &json!({"SecretId":created["ARN"],"SecretString":"outside"})
            )
            .unwrap_err()
            .code,
            "InvalidRequestException"
        );
    }
    let generated = call(&store, "AcquireWebhookSecret", request("HMAC")).await;
    assert_eq!(
        value(&store, &generated["ARN"], "AWSCURRENT")["SecretString"]
            .as_str()
            .unwrap()
            .len(),
        44
    );
    let db = store.lock().unwrap();
    for (table, column) in [
        ("secrets", "document"),
        ("secret_versions", "document"),
        ("secret_webhook_owners", "request"),
    ] {
        let mut q = db
            .prepare(&format!("SELECT {column} FROM {table}"))
            .unwrap();
        for row in q.query_map([], |r| r.get::<_, String>(0)).unwrap() {
            let row = row.unwrap();
            assert!(!row.contains("never-store-plaintext-credential"));
            assert!(!row.contains("alice"));
        }
    }
}

#[tokio::test]
async fn rotation_preserves_username_previous_version_and_idempotent_noops() {
    let dir = Directory::new();
    let store = Store::open(&dir.0.join("state.sqlite")).unwrap();
    let mut input = request("BASIC");
    input["Username"] = json!("alice");
    input["SecretValue"] = json!("initial-password");
    let created = call(&store, "AcquireWebhookSecret", input.clone()).await;
    let first = value(&store, &created["ARN"], "AWSCURRENT");
    let rotation = json!({"Token":input["Token"],"OperationToken":uuid::Uuid::new_v4().to_string(),"SecretValue":"next-password"});
    let rotated = call(&store, "RotateWebhookSecret", rotation.clone()).await;
    assert_eq!(
        call(&store, "RotateWebhookSecret", rotation.clone()).await,
        rotated
    );
    let current = value(&store, &created["ARN"], "AWSCURRENT");
    assert_eq!(
        current["SecretString"],
        "{\"username\":\"alice\",\"password\":\"next-password\"}"
    );
    assert_eq!(
        value(&store, &created["ARN"], "AWSPREVIOUS")["VersionId"],
        first["VersionId"]
    );
    let mut changed = rotation.clone();
    changed["SecretValue"] = json!("different");
    assert_eq!(
        secrets::handle_webhook(&store, &ctx(), "RotateWebhookSecret", &changed, None)
            .await
            .unwrap_err()
            .code,
        "IdempotentParameterMismatchException"
    );
    // A token cannot be reused for an unrelated key operation, even with the same fields.
    assert_eq!(
        secrets::handle_webhook(&store, &ctx(), "UpdateWebhookSecretKey", &rotation, None)
            .await
            .unwrap_err()
            .code,
        "IdempotentParameterMismatchException"
    );
    let noop = json!({"Token":input["Token"],"OperationToken":uuid::Uuid::new_v4().to_string(),"SecretValue":"next-password"});
    let result = call(&store, "RotateWebhookSecret", noop).await;
    assert_eq!(result["VersionId"], current["VersionId"]);
    assert_eq!(
        store
            .lock()
            .unwrap()
            .query_row("SELECT count(*) FROM secret_versions", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        2
    );
    let rotated = call(
        &store,
        "RotateWebhookSecret",
        json!({"Token":input["Token"],"OperationToken":uuid::Uuid::new_v4().to_string()}),
    )
    .await;
    assert_ne!(rotated["VersionId"], current["VersionId"]);
    let generated: Value = serde_json::from_str(
        value(&store, &created["ARN"], "AWSCURRENT")["SecretString"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(generated["username"], "alice");
    assert_eq!(generated["password"].as_str().unwrap().len(), 44);
}

#[tokio::test]
async fn key_updates_reencrypt_labeled_versions_and_preserve_tags() {
    let dir = Directory::new();
    let store = Store::open(&dir.0.join("state.sqlite")).unwrap();
    let first_key = key(&store);
    let next_key = key(&store);
    let mut input = request("STATIC_TOKEN");
    input["KmsKeyIdentifier"] = json!(first_key);
    input["SecretValue"] = json!("before");
    let created = call(&store, "AcquireWebhookSecret", input.clone()).await;
    call(&store,"RotateWebhookSecret",json!({"Token":input["Token"],"OperationToken":uuid::Uuid::new_v4().to_string(),"SecretValue":"after"})).await;
    secrets::handle(
        &store,
        &ctx(),
        "TagResource",
        &json!({"SecretId":created["ARN"],"Tags":[{"Key":"team","Value":"test"}]}),
    )
    .unwrap();
    let request = json!({"Token":input["Token"],"OperationToken":uuid::Uuid::new_v4().to_string(),"KmsKeyIdentifier":next_key});
    call(&store, "UpdateWebhookSecretKey", request.clone()).await;
    aws_mock::kms::handle(&store, &ctx(), "DisableKey", &json!({"KeyId":first_key})).unwrap();
    assert_eq!(
        value(&store, &created["ARN"], "AWSCURRENT")["SecretString"],
        "after"
    );
    assert_eq!(
        value(&store, &created["ARN"], "AWSPREVIOUS")["SecretString"],
        "before"
    );
    assert_eq!(
        call(&store, "UpdateWebhookSecretKey", request).await["KmsKeyId"],
        next_key
    );
    let described = secrets::handle(
        &store,
        &ctx(),
        "DescribeSecret",
        &json!({"SecretId":created["ARN"]}),
    )
    .unwrap();
    assert!(
        described["Tags"]
            .as_array()
            .unwrap()
            .contains(&json!({"Key":"team","Value":"test"}))
    );
    let managed = json!({"Token":input["Token"],"OperationToken":uuid::Uuid::new_v4().to_string(),"KmsKeyIdentifier":"alias/aws/secretsmanager"});
    assert!(
        secrets::handle_webhook(&store, &ctx(), "UpdateWebhookSecretKey", &managed, None)
            .await
            .is_err()
    );
    assert_eq!(
        value(&store, &created["ARN"], "AWSCURRENT")["SecretString"],
        "after"
    );
    call(
        &store,
        "UpdateWebhookSecretKey",
        json!({"Token":input["Token"],"OperationToken":uuid::Uuid::new_v4().to_string()}),
    )
    .await;
    aws_mock::kms::handle(&store, &ctx(), "DisableKey", &json!({"KeyId":next_key})).unwrap();
    assert_eq!(
        value(&store, &created["ARN"], "AWSPREVIOUS")["SecretString"],
        "before"
    );
}

#[tokio::test]
async fn receipts_commit_with_secret_changes_and_release_prevents_recreation() {
    let dir = Directory::new();
    let store = Store::open(&dir.0.join("state.sqlite")).unwrap();
    let input = request("STATIC_TOKEN");
    store.lock().unwrap().execute_batch("CREATE TRIGGER reject_owner BEFORE INSERT ON secret_webhook_owners BEGIN SELECT RAISE(ABORT,'lost receipt'); END").unwrap();
    assert!(
        secrets::handle_webhook(&store, &ctx(), "AcquireWebhookSecret", &input, None)
            .await
            .is_err()
    );
    assert_eq!(
        store
            .lock()
            .unwrap()
            .query_row("SELECT count(*) FROM secrets", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
    store
        .lock()
        .unwrap()
        .execute_batch("DROP TRIGGER reject_owner")
        .unwrap();
    let created = call(&store, "AcquireWebhookSecret", input.clone()).await;
    let current = value(&store, &created["ARN"], "AWSCURRENT");
    store.lock().unwrap().execute_batch("CREATE TRIGGER reject_change BEFORE INSERT ON secret_webhook_changes BEGIN SELECT RAISE(ABORT,'lost receipt'); END").unwrap();
    let rotation = json!({"Token":input["Token"],"OperationToken":uuid::Uuid::new_v4().to_string(),"SecretValue":"replacement"});
    assert!(
        secrets::handle_webhook(&store, &ctx(), "RotateWebhookSecret", &rotation, None)
            .await
            .is_err()
    );
    assert_eq!(
        value(&store, &created["ARN"], "AWSCURRENT")["VersionId"],
        current["VersionId"]
    );
    store
        .lock()
        .unwrap()
        .execute_batch("DROP TRIGGER reject_change")
        .unwrap();
    // Direct deletion is allowed for webhook secrets, matching Floci's lifecycle.
    let deletion = secrets::handle(
        &store,
        &ctx(),
        "DeleteSecret",
        &json!({"SecretId":created["ARN"]}),
    )
    .unwrap();
    call(
        &store,
        "ReleaseWebhookSecret",
        json!({"Token":input["Token"]}),
    )
    .await;
    call(
        &store,
        "ReleaseWebhookSecret",
        json!({"Token":input["Token"]}),
    )
    .await;
    assert_eq!(
        secrets::handle(
            &store,
            &ctx(),
            "DescribeSecret",
            &json!({"SecretId":created["ARN"]})
        )
        .unwrap()["DeletedDate"],
        deletion["DeletionDate"]
    );
    assert!(
        secrets::handle_webhook(&store, &ctx(), "AcquireWebhookSecret", &input, None)
            .await
            .is_err()
    );
    let cancelled = request("HMAC");
    call(
        &store,
        "ReleaseWebhookSecret",
        json!({"Token":cancelled["Token"],"ForceDelete":true}),
    )
    .await;
    assert!(
        secrets::handle_webhook(&store, &ctx(), "AcquireWebhookSecret", &cancelled, None)
            .await
            .is_err()
    );
    drop(store);
    let store = Store::open(&dir.0.join("state.sqlite")).unwrap();
    assert!(
        secrets::handle_webhook(&store, &ctx(), "AcquireWebhookSecret", &cancelled, None)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn remote_key_ownership_controls_public_single_and_batch_reads() {
    use axum::response::IntoResponse;
    let dir = Directory::new();
    let store = Arc::new(Store::open(&dir.0.join("state.sqlite")).unwrap());
    let input = request("STATIC_TOKEN");
    let created = call(&store, "AcquireWebhookSecret", input.clone()).await;
    let expected = value(&store, &created["ARN"], "AWSCURRENT")["SecretString"].clone();
    store
        .lock()
        .unwrap()
        .execute(
            "UPDATE secret_webhook_owners SET remote_kms=1 WHERE token=?1",
            [input["Token"].as_str().unwrap()],
        )
        .unwrap();
    assert!(
        secrets::handle(
            &store,
            &ctx(),
            "GetSecretValue",
            &json!({"SecretId":created["ARN"]})
        )
        .is_err()
    );
    assert!(
        secrets::handle_discovered(
            &store,
            &ctx(),
            "GetSecretValue",
            &json!({"SecretId":created["ARN"]}),
            None
        )
        .await
        .is_err()
    );
    let target = store.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let publication = dir.0.join("endpoints.json");
    std::fs::write(
        &publication,
        json!({"services":{"kms":format!("http://{}",listener.local_addr().unwrap())}}).to_string(),
    )
    .unwrap();
    let discovery = aws_mock::discovery::Discovery::new(&publication).unwrap();
    let router = axum::Router::new().fallback(
        move |headers: axum::http::HeaderMap, uri: axum::http::Uri, body: axum::body::Bytes| {
            let target = target.clone();
            async move {
                let ctx = Context::from_request(&headers, &uri, "");
                let action = headers["x-amz-target"]
                    .to_str()
                    .unwrap()
                    .rsplit('.')
                    .next()
                    .unwrap();
                match aws_mock::kms::handle(
                    &target,
                    &ctx,
                    action,
                    &serde_json::from_slice(&body).unwrap(),
                ) {
                    Ok(v) => axum::Json(v).into_response(),
                    Err(e) => e.json_response(),
                }
            }
        },
    );
    let peer = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let read = secrets::handle_discovered(
        &store,
        &ctx(),
        "GetSecretValue",
        &json!({"SecretId":created["ARN"]}),
        Some(&discovery),
    )
    .await
    .unwrap();
    assert_eq!(read["SecretString"], expected);
    let batch = secrets::handle_discovered(
        &store,
        &ctx(),
        "BatchGetSecretValue",
        &json!({"SecretIdList":[created["ARN"]]}),
        Some(&discovery),
    )
    .await
    .unwrap();
    assert_eq!(batch["SecretValues"][0]["SecretString"], expected);
    let new_version = uuid::Uuid::new_v4().to_string();
    let write = json!({"SecretId":created["ARN"],"ClientRequestToken":new_version,"SecretString":"public replacement"});
    secrets::handle_discovered(&store, &ctx(), "PutSecretValue", &write, Some(&discovery))
        .await
        .unwrap();
    assert_eq!(
        secrets::handle_discovered(
            &store,
            &ctx(),
            "GetSecretValue",
            &json!({"SecretId":created["ARN"]}),
            Some(&discovery)
        )
        .await
        .unwrap()["SecretString"],
        "public replacement"
    );
    assert!(
        secrets::handle(
            &store,
            &ctx(),
            "PutSecretValue",
            &json!({"SecretId":created["ARN"],"SecretString":"wrong owner"})
        )
        .is_err()
    );
    peer.abort();
    let _ = peer.await;
    assert!(
        secrets::handle_discovered(
            &store,
            &ctx(),
            "GetSecretValue",
            &json!({"SecretId":created["ARN"]}),
            Some(&discovery)
        )
        .await
        .is_err()
    );
}

#[tokio::test]
async fn public_versions_pin_the_key_behind_a_webhook_alias() {
    let dir = Directory::new();
    let store = Store::open(&dir.0.join("state.sqlite")).unwrap();
    let first = key(&store);
    let second = key(&store);
    aws_mock::kms::handle(
        &store,
        &ctx(),
        "CreateAlias",
        &json!({"AliasName":"alias/webhook","TargetKeyId":first}),
    )
    .unwrap();
    let mut input = request("STATIC_TOKEN");
    input["KmsKeyIdentifier"] = json!("alias/webhook");
    input["SecretValue"] = json!("initial");
    let created = call(&store, "AcquireWebhookSecret", input.clone()).await;
    assert_eq!(created["KmsKeyId"], "alias/webhook");
    let result = secrets::handle(
        &store,
        &ctx(),
        "PutSecretValue",
        &json!({"SecretId":created["ARN"],"SecretString":"public"}),
    )
    .unwrap();
    aws_mock::kms::handle(
        &store,
        &ctx(),
        "UpdateAlias",
        &json!({"AliasName":"alias/webhook","TargetKeyId":second}),
    )
    .unwrap();
    assert_eq!(
        value(&store, &created["ARN"], "AWSCURRENT")["SecretString"],
        "public"
    );
    secrets::handle(&store,&ctx(),"UpdateSecretVersionStage",&json!({"SecretId":created["ARN"],"VersionStage":"CUSTOM","MoveToVersionId":result["VersionId"]})).unwrap();
    assert_eq!(
        value(&store, &created["ARN"], "CUSTOM")["SecretString"],
        "public"
    );
    call(&store,"RotateWebhookSecret",json!({"Token":input["Token"],"OperationToken":uuid::Uuid::new_v4().to_string(),"SecretValue":"rotated"})).await;
    aws_mock::kms::handle(&store, &ctx(), "DisableKey", &json!({"KeyId":first})).unwrap();
    assert_eq!(
        value(&store, &created["ARN"], "AWSCURRENT")["SecretString"],
        "rotated"
    );
    assert!(
        secrets::handle(
            &store,
            &ctx(),
            "GetSecretValue",
            &json!({"SecretId":created["ARN"],"VersionStage":"AWSPREVIOUS"})
        )
        .is_err()
    );
}

#[tokio::test]
async fn rotation_cannot_replace_an_existing_public_version() {
    let dir = Directory::new();
    let store = Store::open(&dir.0.join("state.sqlite")).unwrap();
    let input = request("STATIC_TOKEN");
    let created = call(&store, "AcquireWebhookSecret", input.clone()).await;
    let operation = uuid::Uuid::new_v4().to_string();
    secrets::handle(
        &store,
        &ctx(),
        "PutSecretValue",
        &json!({
            "SecretId":created["ARN"], "ClientRequestToken":operation,
            "SecretString":"public immutable value", "VersionStages":["CUSTOM"]
        }),
    )
    .unwrap();
    let current = value(&store, &created["ARN"], "AWSCURRENT");
    assert_eq!(
        secrets::handle_webhook(
            &store,
            &ctx(),
            "RotateWebhookSecret",
            &json!({
                "Token":input["Token"], "OperationToken":operation, "SecretValue":"replacement"
            }),
            None
        )
        .await
        .unwrap_err()
        .code,
        "ResourceExistsException"
    );
    assert_eq!(
        value(&store, &created["ARN"], "AWSCURRENT")["VersionId"],
        current["VersionId"]
    );
    assert_eq!(
        secrets::handle(
            &store,
            &ctx(),
            "GetSecretValue",
            &json!({
                "SecretId":created["ARN"], "VersionId":operation
            })
        )
        .unwrap()["SecretString"],
        "public immutable value"
    );
}

#[tokio::test]
async fn delayed_rotation_cannot_publish_after_release_or_public_version_creation() {
    use axum::response::IntoResponse;
    use tokio::sync::Notify;
    let dir = Directory::new();
    let store = Arc::new(Store::open(&dir.0.join("state.sqlite")).unwrap());
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let publication = dir.0.join("endpoints.json");
    std::fs::write(
        &publication,
        json!({"services":{"kms":format!("http://{}",listener.local_addr().unwrap())}}).to_string(),
    )
    .unwrap();
    let discovery = aws_mock::discovery::Discovery::new(&publication).unwrap();
    let target = store.clone();
    let waiting = entered.clone();
    let proceed = release.clone();
    let router = axum::Router::new().fallback(
        move |headers: axum::http::HeaderMap, uri: axum::http::Uri, body: axum::body::Bytes| {
            let target = target.clone();
            let waiting = waiting.clone();
            let proceed = proceed.clone();
            async move {
                let context = Context::from_request(&headers, &uri, "");
                let action = headers["x-amz-target"]
                    .to_str()
                    .unwrap()
                    .rsplit('.')
                    .next()
                    .unwrap();
                let result = aws_mock::kms::handle(
                    &target,
                    &context,
                    action,
                    &serde_json::from_slice(&body).unwrap(),
                );
                if action == "Encrypt" {
                    waiting.notify_one();
                    proceed.notified().await;
                }
                match result {
                    Ok(v) => axum::Json(v).into_response(),
                    Err(e) => e.json_response(),
                }
            }
        },
    );
    let peer = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    for mutation in ["release", "delete", "version"] {
        let input = request("STATIC_TOKEN");
        let created = call(&store, "AcquireWebhookSecret", input.clone()).await;
        store
            .lock()
            .unwrap()
            .execute(
                "UPDATE secret_webhook_owners SET remote_kms=1 WHERE token=?1",
                [input["Token"].as_str().unwrap()],
            )
            .unwrap();
        let operation = uuid::Uuid::new_v4().to_string();
        let target = store.clone();
        let discovery = discovery.clone();
        let rotation = json!({"Token":input["Token"], "OperationToken":operation, "SecretValue":"late replacement"});
        let pending = tokio::spawn(async move {
            secrets::handle_webhook(
                &target,
                &ctx(),
                "RotateWebhookSecret",
                &rotation,
                Some(&discovery),
            )
            .await
        });
        tokio::time::timeout(std::time::Duration::from_secs(5), entered.notified())
            .await
            .unwrap();
        match mutation {
            "release" => {
                call(
                    &store,
                    "ReleaseWebhookSecret",
                    json!({"Token":input["Token"], "ForceDelete":true}),
                )
                .await;
            }
            "delete" => {
                secrets::handle(
                    &store,
                    &ctx(),
                    "DeleteSecret",
                    &json!({"SecretId":created["ARN"]}),
                )
                .unwrap();
            }
            _ => {
                // An unlabeled version does not change the labeled-version snapshot.
                // The final commit must also check the new version ID itself.
                store.lock().unwrap().execute("INSERT INTO secret_versions(arn,id,document) VALUES(?1,?2,?3)", rusqlite::params![created["ARN"].as_str().unwrap(),operation,json!({"SecretString":"concurrent public version","VersionStages":[],"CreatedDate":0}).to_string()]).unwrap();
            }
        }
        release.notify_one();
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(5), pending)
                .await
                .unwrap()
                .unwrap()
                .is_err()
        );
        let db = store.lock().unwrap();
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM secret_webhook_changes WHERE token=?1",
                [input["Token"].as_str().unwrap()],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
            0
        );
        if mutation == "version" {
            let document: String = db
                .query_row(
                    "SELECT document FROM secret_versions WHERE arn=?1 AND id=?2",
                    rusqlite::params![created["ARN"].as_str().unwrap(), operation],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(&document).unwrap()["SecretString"],
                "concurrent public version"
            );
        }
    }
    peer.abort();
    let _ = peer.await;
}

#[tokio::test]
async fn key_inspection_preserves_ownership_without_creating_or_decrypting_credentials() {
    let dir = Directory::new();
    let store = Store::open(&dir.0.join("state.sqlite")).unwrap();
    let key = aws_mock::kms::handle(&store, &ctx(), "CreateKey", &json!({})).unwrap()["KeyMetadata"]["KeyId"].clone();
    let metadata = call(&store,"DescribeWebhookKey",json!({"KmsKeyIdentifier":key})).await;
    assert_eq!(metadata["KeyMetadata"]["KeyId"],key);
    assert_eq!(store.lock().unwrap().query_row("SELECT count(*) FROM secrets",[],|r|r.get::<_,i64>(0)).unwrap(),0);
    assert_eq!(store.lock().unwrap().query_row("SELECT count(*) FROM secret_webhook_owners",[],|r|r.get::<_,i64>(0)).unwrap(),0);
    let mut input = request("STATIC_TOKEN");
    input["KmsKeyIdentifier"]=key.clone();
    let created = call(&store,"AcquireWebhookSecret",input.clone()).await;
    let versions = || store.lock().unwrap().query_row("SELECT group_concat(document) FROM secret_versions WHERE arn=?1", [created["ARN"].as_str().unwrap()], |r| r.get::<_,String>(0)).unwrap();
    let before = versions();
    aws_mock::kms::handle(&store,&ctx(),"DisableKey",&json!({"KeyId":key})).unwrap();
    assert_eq!(call(&store,"DescribeWebhookKey",json!({"Token":input["Token"],"KmsKeyIdentifier":key})).await["KeyMetadata"]["KeyState"],"Disabled");
    assert_eq!(versions(), before);
    // Public deletion of a secret does not discard its persisted KMS owner.
    secrets::handle(&store,&ctx(),"DeleteSecret",&json!({"SecretId":created["ARN"],"ForceDeleteWithoutRecovery":true})).unwrap();
    assert_eq!(call(&store,"DescribeWebhookKey",json!({"Token":input["Token"],"KmsKeyIdentifier":key})).await["KeyMetadata"]["KeyId"],key);
    store.lock().unwrap().execute("UPDATE secret_webhook_owners SET remote_kms=1 WHERE token=?1",[input["Token"].as_str().unwrap()]).unwrap();
    let error=secrets::handle_webhook(&store,&ctx(),"DescribeWebhookKey",&json!({"Token":input["Token"],"KmsKeyIdentifier":key}),None).await.unwrap_err();
    assert_eq!(error.code,"ServiceDisabled");
}
