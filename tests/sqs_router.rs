#![cfg(feature = "sqs")]

#[tokio::test]
async fn dropping_all_router_clones_releases_the_database_and_background_worker() {
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("sqs-router-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let database = directory.join("state.sqlite");
    for _ in 0..3 {
        let router = aws_mock::sqs::router(&database, "http://127.0.0.1:4566").unwrap();
        let clone = router.clone();
        drop(router);
        tokio::time::sleep(std::time::Duration::from_millis(110)).await;
        assert!(aws_mock::Store::open(&database).is_err());
        drop(clone);
        let mut released = false;
        for _ in 0..100 {
            if let Ok(store) = aws_mock::Store::open(&database) {
                drop(store);
                released = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(released, "SQS background worker retained the database");
    }
    std::fs::remove_dir_all(directory).unwrap();
}

#[test]
fn invalid_endpoints_and_missing_runtime_do_not_create_state() {
    let database = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("sqs-invalid-{}.sqlite", uuid::Uuid::new_v4()));
    for endpoint in [
        "not a URL",
        "file:///data/sqs",
        "http://user:password@localhost",
        "http://localhost/path",
        "http://localhost?query=1",
        "http://localhost/#fragment",
        "http://127.0.0.1:4566",
    ] {
        assert!(aws_mock::sqs::router(&database, endpoint).is_err());
        assert!(!database.exists());
    }
}
