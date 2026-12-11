#![cfg(feature = "rdsdata")]
use aws_mock::{Context, Store, discovery::Discovery, rdsdata};
use serde_json::{Value, json};
use std::{
    path::Path,
    process::{Child, Command, Stdio},
    sync::Arc,
    time::Duration,
};

struct Owner(Child);
impl Drop for Owner {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
async fn owner(root: &Path, service: &str, binary: &str) -> (Owner, Value) {
    let endpoint = root.join(format!("{service}.json"));
    let child = Command::new(binary)
        .args(["--bind", "127.0.0.1:0", "--data"])
        .arg(root.join(format!("{service}.sqlite")))
        .arg("--endpoint-file")
        .arg(&endpoint)
        .env(
            "AWS_MOCK_POSTGRES_BIN",
            std::env::var_os("AWS_MOCK_POSTGRES_BIN").unwrap_or_else(|| std::env::current_dir().unwrap().join(".tools/postgres/bin").into_os_string()),
        )
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    let mut child = Owner(child);
    for _ in 0..100 {
        assert!(child.0.try_wait().unwrap().is_none(), "Owner exited");
        if let Ok(bytes) = std::fs::read(&endpoint) {
            let value: Value = serde_json::from_slice(&bytes).unwrap();
            return (child, value["services"][service].clone());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("Owner did not publish its endpoint")
}

#[tokio::test]
async fn embedded_router_uses_native_sql_and_independent_catalogs() {
    if std::env::var("AWS_MOCK_TEST_RDS").as_deref() != Ok("1") {
        return;
    }
    for target in ["db", "cluster", "member"] {
        let cluster = target != "db";
        let root = std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("rds-data-router-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let (database, rds_endpoint) =
            owner(&root, "rds", &std::env::var("AWS_MOCK_RDS_BINARY").unwrap()).await;
        let (secrets, secrets_endpoint) = owner(
            &root,
            "secretsmanager",
            &std::env::var("AWS_MOCK_SECRETSMANAGER_BINARY").unwrap(),
        )
        .await;
        let publication = root.join("endpoints.json");
        std::fs::write(
            &publication,
            json!({"services":{"rds":rds_endpoint,"secretsmanager":secrets_endpoint}}).to_string(),
        )
        .unwrap();
        let discovery = Discovery::new(publication).unwrap();
        let ctx = Context {
            account: "000000000000".into(),
            region: "us-east-1".into(),
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let mut fields = vec![
            (
                "Action",
                if cluster {
                    "CreateDBCluster"
                } else {
                    "CreateDBInstance"
                },
            ),
            ("Version", "2014-10-31"),
            (
                if cluster {
                    "DBClusterIdentifier"
                } else {
                    "DBInstanceIdentifier"
                },
                "embedded",
            ),
            (
                "Engine",
                if cluster {
                    "aurora-postgresql"
                } else {
                    "postgres"
                },
            ),
            ("EngineVersion", "16"),
            ("MasterUsername", "developer"),
            ("MasterUserPassword", "embedded-password"),
            (if cluster { "DatabaseName" } else { "DBName" }, "app"),
            ("BackupRetentionPeriod", "0"),
        ];
        if cluster { fields.push(("EnableHttpEndpoint", "true")); }
        if !cluster {
            fields.extend([
                ("DBInstanceClass", "db.t3.micro"),
                ("AllocatedStorage", "20"),
            ]);
        }
        let response = discovery.query(&ctx, "rds", &fields).await.unwrap();
        assert!(
            response.contains(if cluster {
                "<Status>available</Status>"
            } else {
                "<DBInstanceStatus>available</DBInstanceStatus>"
            }),
            "{response}"
        );
        if target == "member" {
            discovery
                .query(
                    &ctx,
                    "rds",
                    &[
                        ("Action", "CreateDBInstance"),
                        ("Version", "2014-10-31"),
                        ("DBInstanceIdentifier", "embedded-member"),
                        ("DBClusterIdentifier", "embedded"),
                        ("Engine", "aurora-postgresql"),
                        ("DBInstanceClass", "db.t3.medium"),
                    ],
                )
                .await
                .unwrap();
        }
        let resource = format!(
            "arn:aws:rds:us-east-1:000000000000:{}:{}",
            if target == "cluster" { "cluster" } else { "db" },
            if target == "member" {
                "embedded-member"
            } else {
                "embedded"
            }
        );
        let secret = discovery.json(&ctx,"secretsmanager","secretsmanager.CreateSecret",&json!({"Name":"embedded","SecretString":json!({"username":"developer","password":"embedded-password"}).to_string()})).await.unwrap();
        let state = root.join("data.sqlite");
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        for restart in [false, true] {
            let router = rdsdata::router(&state, Some(discovery.clone())).unwrap();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("http://{}", listener.local_addr().unwrap());
            let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
            let statements = if restart {
                vec!["SELECT value FROM saved"]
            } else {
                vec![
                    "CREATE TABLE saved(value text)",
                    "INSERT INTO saved VALUES ('Rust embedding')",
                    "SELECT value FROM saved",
                ]
            };
            for sql in statements {
                let response = client.post(format!("{endpoint}/Execute"))
                .json(&json!({"resourceArn":resource,"secretArn":secret["ARN"],"database":"app","sql":sql}))
                .send().await.unwrap();
                let status = response.status();
                let value: Value = response.json().await.unwrap();
                assert!(status.is_success(), "{status}: {value}");
                if sql.starts_with("SELECT") {
                    assert_eq!(
                        value["records"],
                        json!([[{"stringValue":"Rust embedding"}]])
                    );
                }
            }
            server.abort();
            let _ = server.await;
        }
        // Advance only the API clock: native connections and rollback remain real.
        // Keep touching the transaction, proving its absolute lifetime is independent
        // of the three-minute idle limit.
        let api = Arc::new(rdsdata::DataApi::default());
        let store = Store::open(&root.join("direct.sqlite")).unwrap();
        let request = json!({"resourceArn":resource,"secretArn":secret["ARN"],"database":"app"});
        let begun = api.dispatch(&store, &ctx, "BeginTransaction", &request, Some(&discovery),
            #[cfg(feature = "rds")] None,
        ).await.unwrap();
        let mut query = request.clone();
        query["transactionId"] = begun["transactionId"].clone();
        query["sql"] = json!("INSERT INTO saved VALUES ('must roll back')");
        api.dispatch(&store, &ctx, "ExecuteStatement", &query, Some(&discovery),
            #[cfg(feature = "rds")] None,
        ).await.unwrap();
        query["sql"] = json!("SELECT 1");
        for _ in 0..21 {
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(170)).await;
            tokio::time::resume();
            api.dispatch(&store, &ctx, "ExecuteStatement", &query, Some(&discovery),
                #[cfg(feature = "rds")] None,
            ).await.unwrap();
        }
        let active = if target == "cluster" {
            let api = api.clone();
            let discovery = discovery.clone();
            let ctx = ctx.clone();
            let mut query = query.clone();
            query["sql"] = json!("INSERT INTO saved SELECT 'expired query' FROM pg_sleep(60)");
            query["continueAfterTimeout"] = json!(true);
            // The task owns a separate catalog handle only for the admission phase.
            let active_store = Store::open(&root.join("active.sqlite")).unwrap();
            Some(tokio::spawn(async move {
                api.dispatch(&active_store, &ctx, "ExecuteStatement", &query, Some(&discovery),
                    #[cfg(feature = "rds")] None,
                ).await
            }))
        } else { None };
        if active.is_some() { tokio::time::sleep(Duration::from_millis(200)).await; }
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(31)).await;
        tokio::time::resume();
        if let Some(active) = active {
            assert_eq!(active.await.unwrap().unwrap_err().code, "TransactionNotFoundException");
        }
        api.cleanup();
        let error = api.dispatch(&store, &ctx, "ExecuteStatement", &query, Some(&discovery),
            #[cfg(feature = "rds")] None,
        ).await.unwrap_err();
        assert_eq!(error.code, "TransactionNotFoundException");
        query.as_object_mut().unwrap().remove("transactionId");
        query["sql"] = json!("SELECT count(*) FROM saved");
        assert_eq!(api.dispatch(&store, &ctx, "ExecuteStatement", &query, Some(&discovery),
            #[cfg(feature = "rds")] None,
        ).await.unwrap()["records"], json!([[{"longValue":1}]]));

        // A continued task must not retain its service owner forever. Drop the owner
        // after its timeout response and verify native cancellation and rollback.
        let begun = api.dispatch(&store, &ctx, "BeginTransaction", &request, Some(&discovery),
            #[cfg(feature = "rds")] None,
        ).await.unwrap();
        query["transactionId"] = begun["transactionId"].clone();
        query["sql"] = json!("INSERT INTO saved SELECT 'stopped owner' FROM pg_sleep(60)");
        query["continueAfterTimeout"] = json!(true);
        let pending = {
            let api = api.clone();
            let discovery = discovery.clone();
            let ctx = ctx.clone();
            tokio::spawn(async move {
                api.dispatch(&store, &ctx, "ExecuteStatement", &query, Some(&discovery),
                    #[cfg(feature = "rds")] None,
                ).await
            })
        };
        tokio::time::sleep(Duration::from_millis(200)).await;
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(46)).await;
        tokio::time::resume();
        assert_eq!(pending.await.unwrap().unwrap_err().code, "StatementTimeoutException");
        let weak = Arc::downgrade(&api);
        drop(api);
        assert!(weak.upgrade().is_none(), "Continued work retained its service owner");
        let router = rdsdata::router(root.join("after-drop.sqlite"), Some(discovery.clone())).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let mut check = request.clone();
        check["sql"] = json!("SELECT count(*) FROM pg_stat_activity WHERE application_name='aws-emulated-rds-data' AND wait_event='PgSleep'");
        for attempt in 0..100 {
            let value: Value = client.post(format!("{endpoint}/Execute")).json(&check).send().await.unwrap().json().await.unwrap();
            if value["records"] == json!([[{"longValue":0}]]) { break; }
            assert!(attempt < 99, "Dropped owner left SQL running: {value}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        check["sql"] = json!("SELECT count(*) FROM saved");
        let value: Value = client.post(format!("{endpoint}/Execute")).json(&check).send().await.unwrap().json().await.unwrap();
        assert_eq!(value["records"], json!([[{"longValue":1}]]));
        server.abort();
        let _ = server.await;
        if target == "member" {
            discovery
                .query(
                    &ctx,
                    "rds",
                    &[
                        ("Action", "DeleteDBInstance"),
                        ("Version", "2014-10-31"),
                        ("DBInstanceIdentifier", "embedded-member"),
                        ("SkipFinalSnapshot", "true"),
                    ],
                )
                .await
                .unwrap();
        }
        discovery
            .query(
                &ctx,
                "rds",
                &[
                    (
                        "Action",
                        if cluster {
                            "DeleteDBCluster"
                        } else {
                            "DeleteDBInstance"
                        },
                    ),
                    ("Version", "2014-10-31"),
                    (
                        if cluster {
                            "DBClusterIdentifier"
                        } else {
                            "DBInstanceIdentifier"
                        },
                        "embedded",
                    ),
                    ("SkipFinalSnapshot", "true"),
                ],
            )
            .await
            .unwrap();
        drop(database);
        drop(secrets);
        drop(discovery);
        drop(client);
        std::fs::remove_dir_all(root).unwrap();
    }
}
