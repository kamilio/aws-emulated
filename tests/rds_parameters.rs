#![cfg(feature = "rds")]
use aws_mock::{Context, Store, rds};
use serde_json::json;

#[test]
fn embedded_configuration_preserves_attached_cluster_settings() {
    let root = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("rds-parameters-{}", uuid::Uuid::new_v4()));
    let store = Store::open(&root.join("state.sqlite")).unwrap();
    let ctx = Context {
        account: "123456789012".into(),
        region: "us-east-1".into(),
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    rds::handle(&store, &ctx, "CreateDBClusterParameterGroup", &json!({
        "DBClusterParameterGroupName":"application", "DBParameterGroupFamily":"aurora-postgresql18", "Description":"Cluster settings"
    })).unwrap();
    rds::handle(&store, &ctx, "CreateDBParameterGroup", &json!({
        "DBParameterGroupName":"instance", "DBParameterGroupFamily":"postgres18", "Description":"Instance settings"
    })).unwrap();
    rds::handle(&store, &ctx, "ModifyDBParameterGroup", &json!({
        "DBParameterGroupName":"instance", "Parameters.Parameter.1.ParameterName":"rds.force_ssl",
        "Parameters.Parameter.1.ParameterValue":"1", "Parameters.Parameter.1.ApplyMethod":"pending-reboot"
    })).unwrap();
    let update = json!({"DBClusterParameterGroupName":"application", "Parameters.Parameter.1.ParameterName":"work_mem",
        "Parameters.Parameter.1.ParameterValue":"8192", "Parameters.Parameter.1.ApplyMethod":"immediate"});
    rds::handle(&store, &ctx, "ModifyDBClusterParameterGroup", &update).unwrap();
    // A configuration-only embedder cannot reload a database owned by a runtime.
    let cluster = json!({"DBClusterIdentifier":"cluster", "DBClusterParameterGroup":"application"});
    store.lock().unwrap().execute("INSERT INTO rds_resources(account,region,kind,name,document) VALUES(?1,?2,'cluster','cluster',?3)",
        rusqlite::params![ctx.account,ctx.region,cluster.to_string()]).unwrap();
    for (action, input) in [
        (
            "ModifyDBClusterParameterGroup",
            json!({"Parameters.Parameter.1.ParameterName":"work_mem", "Parameters.Parameter.1.ParameterValue":"16384", "Parameters.Parameter.1.ApplyMethod":"immediate", "DBClusterParameterGroupName":"application"}),
        ),
        (
            "ResetDBClusterParameterGroup",
            json!({"DBClusterParameterGroupName":"application", "ResetAllParameters":"true"}),
        ),
        (
            "DeleteDBClusterParameterGroup",
            json!({"DBClusterParameterGroupName":"application"}),
        ),
    ] {
        assert_eq!(
            rds::handle(&store, &ctx, action, &input).unwrap_err().code,
            "InvalidDBParameterGroupState"
        );
    }
    let result = rds::handle(
        &store,
        &ctx,
        "DescribeDBClusterParameters",
        &json!({"DBClusterParameterGroupName":"application", "Source":"user"}),
    )
    .unwrap();
    assert_eq!(result["Parameters"][0]["ParameterValue"], "8192");
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}
