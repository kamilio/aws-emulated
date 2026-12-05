#![cfg(all(feature = "iam", feature = "logs", feature = "aps"))]
use aws_mock::{Context, Store, aps, discovery::Discovery, iam, logs};
use serde_json::{Value, json};

#[tokio::test]
async fn logs_local_sessions_keep_independent_iam_policies_live() {
    local_sessions_keep_independent_iam_policies_live("logs").await;
}

#[tokio::test]
async fn amp_local_sessions_keep_independent_iam_policies_live() {
    local_sessions_keep_independent_iam_policies_live("aps").await;
}

async fn local_sessions_keep_independent_iam_policies_live(service: &str) {
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("observability-iam-{}", uuid::Uuid::new_v4()));
    let owner = std::sync::Arc::new(Store::open(&directory.join("iam.sqlite")).unwrap());
    let admin = Context {
        account: "000000000000".into(),
        region: "us-east-1".into(),
        endpoint: "http://localhost".into(),
        identity: None,
        access_key: "test".into(),
    };
    let role = iam::handle(
        &owner,
        &admin,
        "CreateRole",
        &json!({"RoleName":"worker","AssumeRolePolicyDocument":json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"*"},"Action":"sts:AssumeRole"}]}).to_string()}),
    ).unwrap()["Role"].clone();
    let mut caller = admin.clone();
    caller.access_key = "ASIAlocallyissued".into();
    caller.identity = Some(json!({
        "Account": admin.account,
        "Arn": "arn:aws:sts::000000000000:assumed-role/worker/session",
        "UserId": format!("{}:session", role["RoleId"].as_str().unwrap()),
        "SessionType": "Role",
        "RoleArn": role["Arn"]
    }));
    let remote_store = owner.clone();
    let remote_admin = admin.clone();
    let router = axum::Router::new().fallback(move |body: axum::body::Bytes| {
        let input: Value = serde_json::from_slice(&body).unwrap();
        let owner = remote_store.clone();
        let admin = remote_admin.clone();
        async move { axum::Json(iam::function_url_policies(&owner, &admin, &input).unwrap()) }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let path = directory.join("services.json");
    std::fs::write(&path, json!({"services":{"iam":endpoint}}).to_string()).unwrap();
    let discovery = Discovery::new(path.clone()).unwrap();
    let grant = json!({"RoleName":"worker","PolicyName":"observability","PolicyDocument":json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["logs:CreateLogGroup","aps:CreateWorkspace"],"Resource":"*"}]}).to_string()});

    // Exercise both first-use discovery outages and a colocated STS session.
    for (initially_missing, local_key) in [(false, true), (true, true), (true, false)] {
        iam::handle(&owner, &admin, "PutRolePolicy", &grant).unwrap();
        let database = directory.join(format!("{service}-{initially_missing}-{local_key}.sqlite"));
        let consumer = Store::open(&database).unwrap();
        if local_key {
            consumer
                .lock()
                .unwrap()
                .execute(
                    "INSERT INTO local_credentials(id,account,document) VALUES(?1,?2,'{}')",
                    [&caller.access_key, &caller.account],
                )
                .unwrap();
        }
        let request = async |services| {
            if service == "logs" {
                logs::handle_discovered(
                    &consumer,
                    services,
                    &caller,
                    "CreateLogGroup",
                    &json!({"logGroupName":format!("application-{}",uuid::Uuid::new_v4())}),
                )
                .await
            } else {
                aps::handle_discovered(
                    &consumer,
                    services,
                    &caller,
                    "CreateWorkspace",
                    &json!({"alias":"application","clientToken":uuid::Uuid::new_v4().to_string()}),
                )
                .await
            }
        };
        if initially_missing {
            assert_eq!(
                request(None).await.unwrap_err().code,
                "AccessDeniedException"
            );
        }
        request(Some(&discovery)).await.unwrap();
        iam::handle(
            &owner,
            &admin,
            "DeleteRolePolicy",
            &json!({"RoleName":"worker","PolicyName":"observability"}),
        )
        .unwrap();
        assert_eq!(
            request(Some(&discovery)).await.unwrap_err().code,
            "AccessDeniedException"
        );
        iam::handle(&owner, &admin, "PutRolePolicy", &grant).unwrap();
        request(Some(&discovery)).await.unwrap();
        std::fs::write(&path, r#"{"services":{}}"#).unwrap();
        assert_eq!(
            request(Some(&discovery)).await.unwrap_err().code,
            "AccessDeniedException"
        );
        std::fs::write(&path, json!({"services":{"iam":endpoint}}).to_string()).unwrap();
        request(Some(&discovery)).await.unwrap();
        let count = if service == "logs" {
            logs::handle(&consumer, &admin, "DescribeLogGroups", &json!({})).unwrap()["logGroups"]
                .as_array()
                .unwrap()
                .len()
        } else {
            aps::handle(&consumer, &admin, "ListWorkspaces", &json!({})).unwrap()["workspaces"]
                .as_array()
                .unwrap()
                .len()
        };
        assert_eq!(count, 3, "Denied mutations must not create resources");
        drop(consumer);
        let consumer = Store::open(&database).unwrap();
        // A restart preserves independent ownership; a synchronous caller cannot bypass it.
        let error = if service == "logs" {
            logs::handle(
                &consumer,
                &caller,
                "CreateLogGroup",
                &json!({"logGroupName":"bypass"}),
            )
            .unwrap_err()
        } else {
            aps::handle(
                &consumer,
                &caller,
                "CreateWorkspace",
                &json!({"alias":"bypass"}),
            )
            .unwrap_err()
        };
        assert_eq!(error.code, "AccessDeniedException");
    }
    server.abort();
    let _ = server.await;
    drop(owner);
    std::fs::remove_dir_all(directory).unwrap();
}
