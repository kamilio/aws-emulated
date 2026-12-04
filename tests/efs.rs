#![cfg(feature = "efs")]
use aws_mock::{Context, Store, efs};
use serde_json::{Value, json};
struct Directory(std::path::PathBuf);
impl Directory {
    fn new() -> Self {
        let path = std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("efs-test-{}", uuid::Uuid::new_v4()));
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
fn call(store: &Store, action: &str, input: Value) -> Value {
    efs::handle(store, &ctx(), action, &input).unwrap()
}
#[test]
fn filesystem_children_tags_policies_restart_and_scope() {
    let dir = Directory::new();
    let path = dir.0.join("state.sqlite");
    let store = Store::open(&path).unwrap();
    let fs = call(
        &store,
        "CreateFileSystem",
        json!({"CreationToken":"stable","AvailabilityZoneName":"us-east-1b","Tags":[{"Key":"Name","Value":"shared"}]}),
    );
    let id = &fs["FileSystemId"];
    assert_eq!(fs["AvailabilityZoneId"], "use1-az2");
    assert_eq!(
        fs["FileSystemProtection"]["ReplicationOverwriteProtection"],
        "ENABLED"
    );
    let e = efs::handle(
        &store,
        &ctx(),
        "CreateFileSystem",
        &json!({"CreationToken":"stable"}),
    )
    .unwrap_err();
    assert_eq!(e.code, "FileSystemAlreadyExists");
    assert_eq!(e.details["FileSystemId"], *id);
    let mut other_region = ctx();
    other_region.region = "us-west-2".into();
    let mut other_account = ctx();
    other_account.account = "222222222222".into();
    for other in [other_region, other_account] {
        assert!(
            efs::handle(
                &store,
                &other,
                "DescribeFileSystems",
                &json!({"FileSystemId":id})
            )
            .is_err()
        );
    }
    let ap = call(
        &store,
        "CreateAccessPoint",
        json!({"FileSystemId":id,"ClientToken":"access","PosixUser":{"Uid":1000,"Gid":1000},"RootDirectory":{"Path":"/app","CreationInfo":{"OwnerUid":1000,"OwnerGid":1000,"Permissions":"750"}}}),
    );
    let mt = call(
        &store,
        "CreateMountTarget",
        json!({"FileSystemId":id,"SubnetId":"subnet-one","IpAddressType":"DUAL_STACK","SecurityGroups":["sg-one"]}),
    );
    assert_eq!(mt["Ipv6Address"], "2001:db8::10");
    assert_eq!(
        call(
            &store,
            "DescribeMountTargets",
            json!({"AccessPointId":ap["AccessPointId"]})
        )["MountTargets"][0],
        mt
    );
    assert_eq!(
        efs::handle(
            &store,
            &ctx(),
            "DeleteFileSystem",
            &json!({"FileSystemId":id})
        )
        .unwrap_err()
        .code,
        "FileSystemInUse"
    );
    // A wrong resource family must never delete a filesystem or another child.
    assert!(
        efs::handle(
            &store,
            &ctx(),
            "DeleteAccessPoint",
            &json!({"AccessPointId":id})
        )
        .is_err()
    );
    call(
        &store,
        "ModifyMountTargetSecurityGroups",
        json!({"MountTargetId":mt["MountTargetId"],"SecurityGroups":["sg-two"]}),
    );
    call(
        &store,
        "UpdateFileSystem",
        json!({"FileSystemId":id,"ThroughputMode":"provisioned","ProvisionedThroughputInMibps":50.0}),
    );
    call(
        &store,
        "UpdateFileSystemProtection",
        json!({"FileSystemId":id,"ReplicationOverwriteProtection":"DISABLED"}),
    );
    call(
        &store,
        "PutFileSystemPolicy",
        json!({"FileSystemId":id,"Policy":"{\"Statement\":[]}"}),
    );
    call(
        &store,
        "PutBackupPolicy",
        json!({"FileSystemId":id,"BackupPolicy":{"Status":"DISABLED"}}),
    );
    call(
        &store,
        "PutLifecycleConfiguration",
        json!({"FileSystemId":id,"LifecyclePolicies":[{"TransitionToIA":"AFTER_30_DAYS"}]}),
    );
    call(
        &store,
        "CreateTags",
        json!({"FileSystemId":id,"Tags":[{"Key":"Legacy","Value":"yes"}]}),
    );
    assert_eq!(
        call(&store, "DescribeTags", json!({"FileSystemId":id}))["Tags"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    call(
        &store,
        "TagResource",
        json!({"ResourceId":ap["AccessPointId"],"Tags":[{"Key":"Name","Value":"access"}]}),
    );
    drop(store);
    let store = Store::open(&path).unwrap();
    let current =
        call(&store, "DescribeFileSystems", json!({"FileSystemId":id}))["FileSystems"][0].clone();
    assert_eq!(current["NumberOfMountTargets"], 1);
    assert_eq!(current["ProvisionedThroughputInMibps"], 50.0);
    assert_eq!(
        current["FileSystemProtection"]["ReplicationOverwriteProtection"],
        "DISABLED"
    );
    assert_eq!(
        call(
            &store,
            "DescribeMountTargetSecurityGroups",
            json!({"MountTargetId":mt["MountTargetId"]})
        )["SecurityGroups"],
        json!(["sg-two"])
    );
    assert_eq!(
        call(
            &store,
            "DescribeFileSystemPolicy",
            json!({"FileSystemId":id})
        )["Policy"],
        "{\"Statement\":[]}"
    );
    assert_eq!(
        call(&store, "DescribeBackupPolicy", json!({"FileSystemId":id}))["BackupPolicy"]["Status"],
        "DISABLED"
    );
    assert_eq!(
        call(
            &store,
            "DescribeLifecycleConfiguration",
            json!({"FileSystemId":id})
        )["LifecyclePolicies"][0]["TransitionToIA"],
        "AFTER_30_DAYS"
    );
    call(
        &store,
        "DeleteTags",
        json!({"FileSystemId":id,"TagKeys":["Legacy","Name"]}),
    );
    assert!(
        call(&store, "DescribeFileSystems", json!({"FileSystemId":id}))["FileSystems"][0]
            .get("Name")
            .is_none()
    );
    call(
        &store,
        "UntagResource",
        json!({"ResourceId":ap["AccessPointId"],"TagKeys":["Name"]}),
    );
    assert_eq!(
        call(
            &store,
            "ListTagsForResource",
            json!({"ResourceId":ap["AccessPointId"]})
        )["Tags"],
        json!([])
    );
    call(&store, "DeleteFileSystemPolicy", json!({"FileSystemId":id}));
    assert_eq!(
        efs::handle(
            &store,
            &ctx(),
            "DescribeFileSystemPolicy",
            &json!({"FileSystemId":id})
        )
        .unwrap_err()
        .code,
        "PolicyNotFound"
    );
    call(
        &store,
        "DeleteMountTarget",
        json!({"MountTargetId":mt["MountTargetId"]}),
    );
    call(&store, "DeleteFileSystem", json!({"FileSystemId":id}));
    assert_eq!(
        call(&store, "DescribeAccessPoints", json!({}))["AccessPoints"],
        json!([])
    );
    assert_eq!(
        call(&store, "DescribeFileSystems", json!({}))["FileSystems"],
        json!([])
    );
}
#[test]
fn pagination_is_bounded_scoped_and_survives_restart_and_deletion() {
    let dir = Directory::new();
    let path = dir.0.join("state.sqlite");
    let store = Store::open(&path).unwrap();
    let fs = call(
        &store,
        "CreateFileSystem",
        json!({"Tags":[{"Key":"a".repeat(128),"Value":"one"},{"Key":"z","Value":"two"}]}),
    );
    let id = &fs["FileSystemId"];
    for _ in 0..3 {
        call(&store, "CreateAccessPoint", json!({"FileSystemId":id}));
    }
    let first = call(
        &store,
        "ListTagsForResource",
        json!({"ResourceId":id,"MaxResults":1}),
    );
    let token = &first["NextToken"];
    assert!(token.as_str().unwrap().len() <= 128);
    let aps = call(
        &store,
        "DescribeAccessPoints",
        json!({"FileSystemId":id,"MaxResults":1}),
    );
    call(
        &store,
        "DeleteAccessPoint",
        json!({"AccessPointId":aps["AccessPoints"][0]["AccessPointId"]}),
    );
    call(
        &store,
        "UntagResource",
        json!({"ResourceId":id,"TagKeys":["a".repeat(128)]}),
    );
    drop(store);
    let store = Store::open(&path).unwrap();
    assert_eq!(
        call(
            &store,
            "ListTagsForResource",
            json!({"ResourceId":id,"NextToken":token})
        )["Tags"],
        json!([{"Key":"z","Value":"two"}])
    );
    assert_eq!(
        call(
            &store,
            "DescribeAccessPoints",
            json!({"FileSystemId":id,"NextToken":aps["NextToken"]})
        )["AccessPoints"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    for input in [
        json!({"NextToken":aps["NextToken"]}),
        json!({"MaxResults":0}),
        json!({"NextToken":"bad"}),
        json!({"NextToken":"a".repeat(129)}),
    ] {
        assert_eq!(
            efs::handle(&store, &ctx(), "DescribeAccessPoints", &input)
                .unwrap_err()
                .code,
            "BadRequest"
        );
    }
    let mut other = ctx();
    other.account = "222222222222".into();
    assert!(
        efs::handle(
            &store,
            &other,
            "DescribeAccessPoints",
            &json!({"FileSystemId":id,"NextToken":aps["NextToken"]})
        )
        .is_err()
    );
}
#[test]
fn failed_writes_rollback_counts_and_concurrent_tokens_create_once() {
    let dir = Directory::new();
    let store = std::sync::Arc::new(Store::open(&dir.0.join("state.sqlite")).unwrap());
    let workers: Vec<_> = (0..8)
        .map(|_| {
            let store = store.clone();
            std::thread::spawn(move || {
                efs::handle(
                    &store,
                    &ctx(),
                    "CreateFileSystem",
                    &json!({"CreationToken":"concurrent"}),
                )
            })
        })
        .collect();
    let mut created = Vec::new();
    for worker in workers {
        match worker.join().unwrap() {
            Ok(value) => created.push(value),
            Err(e) => assert_eq!(e.code, "FileSystemAlreadyExists"),
        }
    }
    assert_eq!(created.len(), 1);
    let id = &created[0]["FileSystemId"];
    store.lock().unwrap().execute_batch("CREATE TRIGGER fail_mount BEFORE INSERT ON efs_resources WHEN NEW.kind='mt' BEGIN SELECT RAISE(ABORT,'injected failure'); END;").unwrap();
    assert!(
        efs::handle(
            &store,
            &ctx(),
            "CreateMountTarget",
            &json!({"FileSystemId":id,"SubnetId":"subnet-one"})
        )
        .is_err()
    );
    assert_eq!(
        call(&store, "DescribeFileSystems", json!({"FileSystemId":id}))["FileSystems"][0]["NumberOfMountTargets"],
        0
    );
    assert_eq!(
        call(&store, "DescribeMountTargets", json!({"FileSystemId":id}))["MountTargets"],
        json!([])
    );
    store
        .lock()
        .unwrap()
        .execute_batch("DROP TRIGGER fail_mount;")
        .unwrap();
    call(
        &store,
        "CreateMountTarget",
        json!({"FileSystemId":id,"SubnetId":"subnet-one"}),
    );
    assert_eq!(
        efs::handle(
            &store,
            &ctx(),
            "CreateMountTarget",
            &json!({"FileSystemId":id,"SubnetId":"subnet-one"})
        )
        .unwrap_err()
        .code,
        "MountTargetConflict"
    );
    let before = call(&store, "DescribeFileSystems", json!({"FileSystemId":id}));
    assert!(
        efs::handle(
            &store,
            &ctx(),
            "UpdateFileSystem",
            &json!({"FileSystemId":id,"ThroughputMode":"elastic","ProvisionedThroughputInMibps":5})
        )
        .is_err()
    );
    assert_eq!(
        call(&store, "DescribeFileSystems", json!({"FileSystemId":id})),
        before
    );
}
async fn http_request(
    addr: std::net::SocketAddr,
    method: &str,
    path: &str,
    body: &str,
) -> (u16, Value) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut socket = tokio::net::TcpStream::connect(addr).await.unwrap();
    socket.write_all(format!("{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
    let mut response = String::new();
    socket.read_to_string(&mut response).await.unwrap();
    let (headers, body) = response.split_once("\r\n\r\n").unwrap();
    assert!(headers.contains("x-amzn-requestid"));
    (
        headers.split_whitespace().nth(1).unwrap().parse().unwrap(),
        if body.is_empty() {
            Value::Null
        } else {
            serde_json::from_str(body).unwrap()
        },
    )
}
#[tokio::test]
async fn embedded_rest_errors_statuses_and_signing_route() {
    let dir = Directory::new();
    let router = efs::router(dir.0.join("state.sqlite")).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let mut id = String::new();
    for (body,expected) in [(json!({"CreationToken":"wire","Tags":[{"Key":"Name","Value":"wire"},{"Key":"x/y","Value":"other"}]}).to_string(),201),(json!({"CreationToken":"wire"}).to_string(),409),("[]".into(),400)] {
        let (status,value)=http_request(addr,"POST","/2015-02-01/file-systems",&body).await;
        assert_eq!(status,expected,"{value}");
        if expected==201 {id=value["FileSystemId"].as_str().unwrap().to_owned();}
        if expected==409 {assert_eq!(value["ErrorCode"],"FileSystemAlreadyExists");assert_eq!(value["FileSystemId"],id);assert!(value["Message"].as_str().unwrap().contains("wire"));}
    }
    let (status, legacy) = http_request(addr, "GET", &format!("/2015-02-01/tags/{id}/"), "").await;
    assert_eq!(status, 200);
    assert_eq!(legacy["Tags"].as_array().unwrap().len(), 2);
    // The AWS REST model uses lowercase tagKeys, with one query member per key.
    assert_eq!(
        http_request(
            addr,
            "DELETE",
            &format!("/2015-02-01/resource-tags/{id}?tagKeys=Name&tagKeys=x%2Fy"),
            ""
        )
        .await
        .0,
        200
    );
    assert_eq!(
        http_request(addr, "GET", &format!("/2015-02-01/resource-tags/{id}"), "")
            .await
            .1["Tags"],
        json!([])
    );
    assert!(
        http_request(
            addr,
            "GET",
            &format!("/2015-02-01/file-systems?FileSystemId={id}"),
            ""
        )
        .await
        .1["FileSystems"][0]
            .get("Name")
            .is_none()
    );
    let uri = "/2015-02-01/file-systems".parse().unwrap();
    let mut headers = axum::http::HeaderMap::new();
    headers.insert(
        "authorization",
        "AWS4-HMAC-SHA256 Credential=test/20261204/us-east-1/s3/aws4_request"
            .parse()
            .unwrap(),
    );
    assert!(!efs::is_request(&uri, &headers));
    task.abort();
    let _ = task.await;
}
