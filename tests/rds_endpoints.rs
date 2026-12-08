#![cfg(feature = "rds")]
use aws_mock::{Context, Store, rds};
use serde_json::json;

#[test]
fn builtin_endpoint_pagination_is_bound_to_account_region_and_filters() {
    let root = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("rds-endpoints-{}", uuid::Uuid::new_v4()));
    let store = Store::open(&root.join("state.sqlite")).unwrap();
    let ctx = Context {
        account: "123456789012".into(),
        region: "us-east-1".into(),
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    for i in 0..11 {
        let name = format!("application-{i:02}");
        let document = json!({"DBClusterIdentifier":name,"Endpoint":"127.0.0.1", "ReaderEndpoint":"127.0.0.2"});
        store.lock().unwrap().execute(
            "INSERT INTO rds_resources(account,region,kind,name,document) VALUES(?1,?2,'cluster',?3,?4)",
            rusqlite::params![ctx.account,ctx.region,name,document.to_string()]).unwrap();
    }
    let describe = |ctx: &Context, input: serde_json::Value| {
        rds::handle(&store, ctx, "DescribeDBClusterEndpoints", &input)
    };
    let first = describe(&ctx, json!({"MaxRecords":"20"})).unwrap();
    assert_eq!(first["DBClusterEndpoints"].as_array().unwrap().len(), 20);
    let marker = first["Marker"].as_str().unwrap();
    let last = describe(&ctx, json!({"Marker":marker})).unwrap();
    assert_eq!(last["DBClusterEndpoints"].as_array().unwrap().len(), 2);
    assert_eq!(
        last["DBClusterEndpoints"][0]["DBClusterIdentifier"],
        "application-10"
    );
    assert!(last.get("Marker").is_none());
    for other in [
        Context {
            account: "999900001111".into(),
            ..ctx.clone()
        },
        Context {
            region: "eu-west-1".into(),
            ..ctx.clone()
        },
    ] {
        assert_eq!(
            describe(&other, json!({})).unwrap()["DBClusterEndpoints"],
            json!([])
        );
        assert_eq!(
            describe(&other, json!({"Marker":marker})).unwrap_err().code,
            "InvalidParameterValue"
        );
    }
    let filter = json!({"Filters.Filter.1.Name":"db-cluster-endpoint-type", "Filters.Filter.1.Values.Value.1":"reader"});
    assert_eq!(
        describe(&ctx, filter.clone()).unwrap()["DBClusterEndpoints"]
            .as_array()
            .unwrap()
            .len(),
        11
    );
    let mut reused = filter;
    reused["Marker"] = json!(marker);
    assert_eq!(
        describe(&ctx, reused).unwrap_err().code,
        "InvalidParameterValue"
    );
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}
