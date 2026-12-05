#![cfg(feature = "appconfig")]
use aws_mock::{Context, Store, discovery::Discovery};
use axum::{
    body::{Bytes, to_bytes},
    http::{HeaderMap, Method, Uri},
    response::IntoResponse,
};
use serde_json::{Value, json};
use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
};

struct Fixture {
    root: PathBuf,
    store: Option<Arc<Store>>,
    app: String,
    env: String,
    profile: String,
    strategy: String,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}
async fn call(
    store: &Store,
    method: &str,
    path: &str,
    body: Value,
    services: Option<&Discovery>,
) -> (u16, Value) {
    let uri: Uri = path.parse().unwrap();
    let mut headers = HeaderMap::new();
    headers.insert("content-type", "application/json".parse().unwrap());
    let ctx = Context::from_request(&headers, &uri, "");
    let response = aws_mock::appconfig::http_discovered(
        store,
        &ctx,
        &method.parse::<Method>().unwrap(),
        &uri,
        &headers,
        Bytes::from(body.to_string()),
        services,
        #[cfg(feature = "lambda")]
        None,
    )
    .await;
    assert!(response.headers().contains_key("x-amzn-requestid"));
    let status = response.status().as_u16();
    let bytes = to_bytes(response.into_body(), 3 * 1024 * 1024)
        .await
        .unwrap();
    (
        status,
        if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes).unwrap()
        },
    )
}
impl Fixture {
    fn store(&self) -> &Arc<Store> {
        self.store.as_ref().unwrap()
    }
    fn reopen(&mut self) {
        self.store.take();
        self.store = Some(Arc::new(
            Store::open(&self.root.join("state.sqlite")).unwrap(),
        ));
    }
    async fn new(validators: Value) -> Self {
        let root = std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("appconfig-validation-{}", uuid::Uuid::new_v4()));
        let store = Arc::new(Store::open(&root.join("state.sqlite")).unwrap());
        let (status, app) =
            call(&store, "POST", "/applications", json!({"Name":"app"}), None).await;
        assert_eq!(status, 201);
        let app = app["Id"].as_str().unwrap().to_owned();
        let (status, env) = call(
            &store,
            "POST",
            &format!("/applications/{app}/environments"),
            json!({"Name":"env"}),
            None,
        )
        .await;
        assert_eq!(status, 201);
        let (status, profile) = call(
            &store,
            "POST",
            &format!("/applications/{app}/configurationprofiles"),
            json!({"Name":"settings","LocationUri":"hosted","Validators":validators}),
            None,
        )
        .await;
        assert_eq!(status, 201, "{profile}");
        let (status, strategy) = call(
            &store,
            "POST",
            "/deploymentstrategies",
            json!({"Name":"instant"}),
            None,
        )
        .await;
        assert_eq!(status, 201);
        Self {
            root,
            store: Some(store),
            app,
            env: env["Id"].as_str().unwrap().into(),
            profile: profile["Id"].as_str().unwrap().into(),
            strategy: strategy["Id"].as_str().unwrap().into(),
        }
    }
    fn profile_path(&self) -> String {
        format!(
            "/applications/{}/configurationprofiles/{}",
            self.app, self.profile
        )
    }
    fn deployment_path(&self) -> String {
        format!(
            "/applications/{}/environments/{}/deployments",
            self.app, self.env
        )
    }
    fn deployment(&self, version: &str) -> Value {
        json!({"ConfigurationProfileId":self.profile,"ConfigurationVersion":version,"DeploymentStrategyId":self.strategy})
    }
    async fn upload(&self, content: Value) -> i64 {
        let (status, doc) = call(
            &self.store(),
            "POST",
            &format!("{}/hostedconfigurationversions", self.profile_path()),
            content,
            None,
        )
        .await;
        // Hosted creation returns the actual content, so obtain the assigned number from the catalog.
        assert_eq!(status, 201, "{doc}");
        self.store()
            .lock()
            .unwrap()
            .query_row("SELECT MAX(number) FROM appconfig_versions", [], |r| {
                r.get(0)
            })
            .unwrap()
    }
    async fn validate(&self, version: &str, services: Option<&Discovery>) -> (u16, Value) {
        call(
            &self.store(),
            "POST",
            &format!(
                "{}/validators?configuration_version={version}",
                self.profile_path()
            ),
            Value::Null,
            services,
        )
        .await
    }
    async fn deploy(&self, version: &str, services: Option<&Discovery>) -> (u16, Value) {
        call(
            &self.store(),
            "POST",
            &self.deployment_path(),
            self.deployment(version),
            services,
        )
        .await
    }
    fn active(&self) -> Option<String> {
        use rusqlite::OptionalExtension;
        self.store()
            .lock()
            .unwrap()
            .query_row("SELECT version FROM appconfig_active", [], |r| r.get(0))
            .optional()
            .unwrap()
    }
    fn remote(&self) {
        self.store()
            .lock()
            .unwrap()
            .execute("UPDATE appconfig_validator_owners SET local=0", [])
            .unwrap();
    }
}
fn schema() -> Value {
    json!([{"Type":"JSON_SCHEMA","Content":json!({"$schema":"http://json-schema.org/draft-04/schema#","type":"object","required":["port"],"additionalProperties":false,"properties":{"port":{"$ref":"#/definitions/port"}},"definitions":{"port":{"type":"integer","minimum":1,"maximum":65535}}}).to_string()}])
}
fn lambda() -> Value {
    json!([{"Type":"LAMBDA","Content":"arn:aws:lambda:us-east-1:000000000000:function:validator:live"}])
}

#[tokio::test]
async fn schema_validation_gates_deployments_and_survives_reopening() {
    let mut f = Fixture::new(schema()).await;
    f.upload(json!({"port":8080})).await;
    f.upload(json!({"port":70000})).await;
    assert_eq!(f.validate("1", None).await, (204, Value::Null));
    assert_eq!(f.deploy("1", None).await.0, 201);
    assert_eq!(f.active().as_deref(), Some("1"));
    for body in [
        json!({"port":"8080"}),
        json!({"port":0}),
        json!({"port":3.5}),
        json!({}),
        json!({"port":1,"unknown":true}),
    ] {
        let n = f.upload(body).await;
        assert_eq!(f.validate(&n.to_string(), None).await.0, 400);
        assert_eq!(f.deploy(&n.to_string(), None).await.0, 400);
    }
    f.reopen();
    assert_eq!(f.validate("2", None).await.0, 400);
    assert_eq!(f.active().as_deref(), Some("1"));
    assert_eq!(
        f.store()
            .lock()
            .unwrap()
            .query_row("SELECT COUNT(*) FROM appconfig_deployments", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        1
    );
    let (_, doc) = f.deploy("1", None).await;
    assert_eq!(doc["DeploymentNumber"], 2);
    assert_eq!(f.validate("999", None).await.0, 404);
    let (status, _) = call(
        &f.store(),
        "POST",
        &format!("{}/validators", f.profile_path()),
        Value::Null,
        None,
    )
    .await;
    assert_eq!(status, 400);
}

#[tokio::test]
async fn invalid_definitions_do_not_replace_existing_validators() {
    let f = Fixture::new(schema()).await;
    for content in [
        "{",
        r#"{"type":"nonsense"}"#,
        r#"{"$ref":"file:///etc/passwd"}"#,
        r#"{"$ref":"http://127.0.0.1:9/schema"}"#,
        r#"{"$schema":"https://json-schema.org/draft/2020-12/schema"}"#,
    ] {
        let (status, _) = call(
            &f.store(),
            "PATCH",
            &f.profile_path(),
            json!({"Validators":[{"Type":"JSON_SCHEMA","Content":content}]}),
            None,
        )
        .await;
        assert_eq!(status, 400, "{content}");
    }
    let (_, profile) = call(&f.store(), "GET", &f.profile_path(), json!({}), None).await;
    assert_eq!(profile["Validators"], schema());
    let (status, _) = call(
        &f.store(),
        "PATCH",
        &f.profile_path(),
        json!({"Validators":[{"Type":"LAMBDA","Content":"not-an-arn"}]}),
        None,
    )
    .await;
    assert_eq!(status, 400);
    let (status,_)=call(&f.store(),"POST",&format!("/applications/{}/configurationprofiles",f.app),json!({"Name":"flags","LocationUri":"hosted","Type":"AWS.AppConfig.FeatureFlags","Validators":schema()}),None).await;
    assert_eq!(status, 400);
}

struct Remote {
    discovery: Discovery,
    task: tokio::task::JoinHandle<()>,
    seen: Arc<Mutex<Vec<(String, Value)>>>,
    fail: Arc<std::sync::atomic::AtomicBool>,
}
impl Drop for Remote {
    fn drop(&mut self) {
        self.task.abort();
    }
}
async fn remote(
    f: &Fixture,
    pause: Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>,
) -> Remote {
    f.remote();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let seen = Arc::new(Mutex::new(vec![]));
    let captures = seen.clone();
    let fail = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let failed = fail.clone();
    let app = axum::Router::new().fallback(move |uri: Uri, headers: HeaderMap, body: Bytes| {
        let seen = captures.clone();
        let fail = failed.clone();
        let pause = pause.clone();
        async move {
            assert_eq!(headers["x-amz-invocation-type"], "RequestResponse");
            seen.lock()
                .unwrap()
                .push((uri.to_string(), serde_json::from_slice(&body).unwrap()));
            if let Some((entered, release)) = pause {
                entered.notify_one();
                release.notified().await;
            }
            if fail.load(std::sync::atomic::Ordering::SeqCst) {
                ([("x-amz-function-error", "Unhandled")], "{}").into_response()
            } else {
                "false".into_response()
            } // Only FunctionError determines rejection, not the return value.
        }
    });
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let path = f.root.join("discovery.json");
    std::fs::write(
        &path,
        json!({"services":{"lambda":format!("http://{address}")}}).to_string(),
    )
    .unwrap();
    Remote {
        discovery: Discovery::new(path).unwrap(),
        task,
        seen,
        fail,
    }
}

#[tokio::test]
async fn lambda_contract_errors_and_storage_failures_preserve_active_configuration() {
    use base64::Engine;
    let f = Fixture::new(lambda()).await;
    f.upload(json!({"text":"雪"})).await;
    f.upload(json!({"text":"updated"})).await;
    let r = remote(&f, None).await;
    assert_eq!(f.validate("1", Some(&r.discovery)).await.0, 204);
    let (path, event) = r.seen.lock().unwrap()[0].clone();
    assert!(path.ends_with("validator:live/invocations"));
    assert_eq!(
        event,
        json!({"applicationId":f.app,"configurationProfileId":f.profile,"configurationVersion":"1","uri":"hosted","content":base64::engine::general_purpose::STANDARD.encode(json!({"text":"雪"}).to_string())})
    );
    assert_eq!(f.deploy("1", Some(&r.discovery)).await.0, 201);
    r.fail.store(true, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(f.deploy("2", Some(&r.discovery)).await.0, 400);
    assert_eq!(f.active().as_deref(), Some("1"));
    r.fail.store(false, std::sync::atomic::Ordering::SeqCst);
    f.store().lock().unwrap().execute_batch("CREATE TRIGGER reject_deployment BEFORE INSERT ON appconfig_deployments BEGIN SELECT RAISE(FAIL,'injected'); END").unwrap();
    assert_eq!(f.deploy("2", Some(&r.discovery)).await.0, 500);
    assert_eq!(f.active().as_deref(), Some("1"));
    f.store()
        .lock()
        .unwrap()
        .execute_batch("DROP TRIGGER reject_deployment")
        .unwrap();
    let (status, doc) = f.deploy("2", Some(&r.discovery)).await;
    assert_eq!(status, 201, "{doc}");
    assert_eq!(doc["DeploymentNumber"], 2);
    r.task.abort();
}

#[tokio::test]
async fn concurrent_profile_changes_cannot_commit_a_stale_validation() {
    let f = Fixture::new(lambda()).await;
    f.upload(json!({"port":70000})).await;
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let r = remote(&f, Some((entered.clone(), release.clone()))).await;
    let store = f.store().clone();
    let path = f.deployment_path();
    let body = f.deployment("1");
    let discovery = r.discovery.clone();
    let deployment =
        tokio::spawn(async move { call(&store, "POST", &path, body, Some(&discovery)).await });
    tokio::time::timeout(std::time::Duration::from_secs(2), entered.notified())
        .await
        .unwrap();
    let (status, _) = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        call(
            &f.store(),
            "PATCH",
            &f.profile_path(),
            json!({"Validators":schema()}),
            None,
        ),
    )
    .await
    .unwrap();
    assert_eq!(status, 200);
    release.notify_one();
    let (status, doc) = deployment.await.unwrap();
    assert_eq!(status, 409, "{doc}");
    assert_eq!(f.active(), None);
    assert_eq!(f.deploy("1", None).await.0, 400);
    assert_eq!(
        f.store()
            .lock()
            .unwrap()
            .query_row("SELECT COUNT(*) FROM appconfig_validator_owners", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn validator_ownership_and_scope_are_preserved() {
    let mut f = Fixture::new(lambda()).await;
    f.upload(json!({})).await;
    let r = remote(&f, None).await;
    f.reopen();
    assert_eq!(f.validate("1", Some(&r.discovery)).await.0, 204);
    // A stored local binding must not fall back to a healthy independent service.
    f.store()
        .lock()
        .unwrap()
        .execute("UPDATE appconfig_validator_owners SET local=1", [])
        .unwrap();
    assert_eq!(
        f.validate("1", Some(&r.discovery)).await.1["__type"],
        "ServiceDisabled"
    );
    assert_eq!(r.seen.lock().unwrap().len(), 1);
    call(&f.store(),"PATCH",&f.profile_path(),json!({"Validators":[{"Type":"LAMBDA","Content":"arn:aws:lambda:us-west-2:111122223333:function:foreign"}]}),None).await;
    assert_eq!(f.validate("1", Some(&r.discovery)).await.0, 400);
    assert_eq!(r.seen.lock().unwrap().len(), 1);
    call(
        &f.store(),
        "DELETE",
        &format!("/applications/{}", f.app),
        json!({}),
        None,
    )
    .await;
    assert_eq!(
        f.store()
            .lock()
            .unwrap()
            .query_row("SELECT COUNT(*) FROM appconfig_validator_owners", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
}
