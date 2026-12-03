#![cfg(all(feature = "rds", feature = "discovery"))]
use aws_mock::{Context, Store, discovery::Discovery, rds};
use serde_json::json;

#[tokio::test]
async fn configuration_handler_rejects_runtime_calls_without_acquiring_resources() {
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("rds-embedding-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let store = Store::open(&directory.join("state.sqlite")).unwrap();
    let ctx = Context {
        account: "123456789012".into(),
        region: "us-east-1".into(),
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    let group = json!({"DBSubnetGroupName":"database","Subnets":[{"SubnetIdentifier":"subnet-one"},{"SubnetIdentifier":"subnet-two"}],"Local":{"NetworkSource":"ec2"}});
    store.lock().unwrap().execute("INSERT INTO rds_resources(account,region,kind,name,document) VALUES(?1,?2,'subgrp','database',?3)",rusqlite::params![ctx.account,ctx.region,group.to_string()]).unwrap();
    let discovery = Discovery::new(directory.join("unavailable.json")).unwrap();
    let error = rds::handle_discovered(
        &store,
        &ctx,
        "CreateDBInstance",
        &json!({"DBInstanceIdentifier":"application","DBSubnetGroupName":"database"}),
        Some(&discovery),
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, "NotImplemented");
    let pending: i64 = store
        .lock()
        .unwrap()
        .query_row("SELECT count(*) FROM rds_networks", [], |r| r.get(0))
        .unwrap();
    assert_eq!(pending, 0);
    drop(store);
    std::fs::remove_dir_all(directory).unwrap();
}
