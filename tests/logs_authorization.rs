#![cfg(all(feature = "iam", feature = "logs"))]
use aws_mock::{Context, Store, iam, logs};
use serde_json::json;

#[test]
fn direct_logs_dispatch_enforces_current_policies_before_mutation() {
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("logs-permissions-{}", uuid::Uuid::new_v4()));
    let store = Store::open(&directory.join("state.sqlite")).unwrap();
    let admin = Context {
        account: "000000000000".into(),
        region: "us-east-1".into(),
        endpoint: "http://localhost".into(),
        identity: None,
        access_key: "test".into(),
    };
    let user =
        iam::handle(&store, &admin, "CreateUser", &json!({"UserName":"writer"})).unwrap()["User"]
            .clone();
    let mut caller = admin.clone();
    caller.identity =
        Some(json!({"Account":admin.account,"Arn":user["Arn"],"UserId":user["UserId"]}));
    let request = json!({"logGroupName":"application"});
    assert_eq!(
        logs::handle(&store, &caller, "CreateLogGroup", &request)
            .unwrap_err()
            .code,
        "AccessDeniedException"
    );
    iam::handle(&store,&admin,"PutUserPolicy",&json!({"UserName":"writer","PolicyName":"logging","PolicyDocument":json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"logs:CreateLogGroup","Resource":"arn:aws:logs:us-east-1:000000000000:log-group:application","Condition":{"StringEquals":{"aws:RequestedRegion":"us-east-1"}}}]}).to_string()})).unwrap();
    logs::handle(&store, &caller, "CreateLogGroup", &request).unwrap();
    assert_eq!(
        logs::dispatch(&store.lock().unwrap(), &caller, "DeleteLogGroup", &request)
            .unwrap_err()
            .code,
        "AccessDeniedException"
    );
    iam::handle(
        &store,
        &admin,
        "DeleteUserPolicy",
        &json!({"UserName":"writer","PolicyName":"logging"}),
    )
    .unwrap();
    assert_eq!(
        logs::handle(&store, &caller, "CreateLogGroup", &request)
            .unwrap_err()
            .code,
        "AccessDeniedException"
    );
    assert_eq!(
        logs::handle(&store, &admin, "DescribeLogGroups", &json!({})).unwrap()["logGroups"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    drop(store);
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test]
async fn embedded_router_uses_socket_metadata_even_without_discovery() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("logs-peer-{}", uuid::Uuid::new_v4()));
    let database = directory.join("state.sqlite");
    let store = Store::open(&database).unwrap();
    let admin = Context {
        account: "000000000000".into(),
        region: "us-east-1".into(),
        endpoint: "http://localhost".into(),
        identity: None,
        access_key: "test".into(),
    };
    iam::handle(&store, &admin, "CreateUser", &json!({"UserName":"writer"})).unwrap();
    let key = iam::handle(
        &store,
        &admin,
        "CreateAccessKey",
        &json!({"UserName":"writer"}),
    )
    .unwrap()["AccessKey"]["AccessKeyId"]
        .as_str()
        .unwrap()
        .to_owned();
    iam::handle(&store,&admin,"PutUserPolicy",&json!({"UserName":"writer","PolicyName":"peer","PolicyDocument":json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"logs:CreateLogGroup","Resource":"*","Condition":{"IpAddress":{"aws:SourceIp":"127.0.0.1/32"}}}]}).to_string()})).unwrap();
    drop(store);
    let router = logs::router(&database).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
        )
        .await
        .unwrap();
    });
    for (peer, forwarded, name, status) in [
        ("127.0.0.1:0", "10.0.0.1", "allowed", 200),
        ("127.0.0.2:0", "127.0.0.1", "denied", 400),
    ] {
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.bind(peer.parse().unwrap()).unwrap();
        let mut stream = socket.connect(address).await.unwrap();
        let body = json!({"logGroupName":name}).to_string();
        stream.write_all(format!("POST / HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nX-Amz-Target: Logs_20140328.CreateLogGroup\r\nAuthorization: AWS4-HMAC-SHA256 Credential={key}/20261204/us-east-1/logs/aws4_request, SignedHeaders=host, Signature=local\r\nX-Forwarded-For: {forwarded}\r\nContent-Type: application/x-amz-json-1.1\r\nContent-Length: {}\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).await.unwrap();
        assert!(
            response.starts_with(&format!("HTTP/1.1 {status}")),
            "{response}"
        );
    }
    server.abort();
    let _ = server.await;
    std::fs::remove_dir_all(directory).unwrap();
}
