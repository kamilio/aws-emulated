#![cfg(all(feature = "elasticache", feature = "discovery"))]
use aws_mock::{Context, Store, discovery::Discovery, elasticache};
use serde_json::json;

#[tokio::test]
async fn configuration_handler_does_not_acquire_runtime_network() {
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("cache-embedding-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let store = Store::open(&directory.join("state.sqlite")).unwrap();
    let ctx = Context {
        account: "123456789012".into(),
        region: "us-east-1".into(),
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    let group = json!({"CacheSubnetGroupName":"cache","Subnets":[{"SubnetIdentifier":"subnet-one"}],"Local":{"NetworkSource":"ec2"}});
    store.lock().unwrap().execute("INSERT INTO elasticache_resources(account,region,kind,name,document) VALUES(?1,?2,'subnetgroup','cache',?3)",rusqlite::params![ctx.account,ctx.region,group.to_string()]).unwrap();
    let discovery = Discovery::new(directory.join("missing.json")).unwrap();
    for action in ["CreateCacheCluster", "CreateReplicationGroup"] {
        let error=elasticache::handle_discovered(&store,&ctx,action,&json!({"CacheClusterId":"cache","ReplicationGroupId":"replicated","CacheSubnetGroupName":"cache"}),Some(&discovery)).await.unwrap_err();
        assert_eq!(error.code, "NotImplemented");
    }
    let pending: i64 = store
        .lock()
        .unwrap()
        .query_row("SELECT count(*) FROM elasticache_networks", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(pending, 0);
    drop(store);
    std::fs::remove_dir_all(directory).unwrap();
}
