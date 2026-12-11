#![cfg(all(feature = "dynamodb", feature = "iam"))]
use aws_mock::{Context, Store, dynamodb, iam};
use serde_json::json;

#[test]
fn embedded_dynamodb_checks_current_policies_before_writes_and_stream_reads() {
    let path = std::env::current_dir().unwrap().join(".work").join(format!("dynamodb-auth-{}",uuid::Uuid::new_v4()));
    let store = Store::open(&path.join("state.sqlite")).unwrap();
    let root = Context { account:"000000000000".into(),region:"us-east-1".into(),endpoint:String::new(),identity:None,access_key:String::new() };
    let user = iam::handle(&store,&root,"CreateUser",&json!({"UserName":"developer"})).unwrap()["User"].clone();
    let mut caller = Context { identity:Some(user.clone()), ..root.clone() };
    let table = dynamodb::handle(&store,&root,"CreateTable",&json!({
        "TableName":"Items","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],
        "AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],"BillingMode":"PAY_PER_REQUEST",
        "StreamSpecification":{"StreamEnabled":true,"StreamViewType":"NEW_IMAGE"}
    })).unwrap()["TableDescription"].clone();
    let put = json!({"TableName":"Items","Item":{"pk":{"S":"key"}}});
    assert_eq!(dynamodb::handle(&store,&caller,"PutItem",&put).unwrap_err().code,"AccessDeniedException");
    let allow = json!({"Statement":[{"Effect":"Allow","Action":"dynamodb:*","Resource":"*"}]});
    iam::handle(&store,&root,"PutUserPolicy",&json!({"UserName":"developer","PolicyName":"items","PolicyDocument":allow.to_string()})).unwrap();
    dynamodb::handle(&store,&caller,"PutItem",&put).unwrap();
    let stream = dynamodb::streams::handle(&store,&root,"DescribeStream",&json!({"StreamArn":table["LatestStreamArn"]})).unwrap();
    let iterator = dynamodb::streams::handle(&store,&root,"GetShardIterator",&json!({"StreamArn":table["LatestStreamArn"],
        "ShardId":stream["StreamDescription"]["Shards"][0]["ShardId"],"ShardIteratorType":"TRIM_HORIZON"})).unwrap();
    iam::handle(&store,&root,"DeleteUserPolicy",&json!({"UserName":"developer","PolicyName":"items"})).unwrap();
    caller.identity.as_mut().unwrap()["_DynamoDbPolicySnapshot"] = json!({"Entity":user,"Policies":[allow],"Boundary":null});
    assert_eq!(dynamodb::streams::handle(&store,&caller,"GetRecords",&iterator).unwrap_err().code,"AccessDeniedException");
    assert_eq!(dynamodb::handle(&store,&caller,"DeleteTable",&json!({"TableName":"Items"})).unwrap_err().code,"AccessDeniedException");
    caller.identity.as_mut().unwrap()["Expiration"] = json!(1);
    assert_eq!(dynamodb::handle(&store,&caller,"ListTables",&json!({})).unwrap_err().code,"ExpiredToken");
    caller.identity = None; caller.access_key = "AKIA0000000000000000".into();
    assert_eq!(dynamodb::handle(&store,&caller,"ListTables",&json!({})).unwrap_err().code,"InvalidClientTokenId");
    drop(store);
    std::fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn embedded_router_checks_actual_peer_and_user_agent() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let directory = std::env::current_dir().unwrap().join(".work")
        .join(format!("dynamodb-peer-{}", uuid::Uuid::new_v4()));
    let database = directory.join("state.sqlite");
    let store = Store::open(&database).unwrap();
    let root = Context { account:"000000000000".into(),region:"us-east-1".into(),endpoint:String::new(),identity:None,access_key:String::new() };
    iam::handle(&store, &root, "CreateUser", &json!({"UserName":"reader"})).unwrap();
    let key = iam::handle(&store, &root, "CreateAccessKey", &json!({"UserName":"reader"})).unwrap()
        ["AccessKey"]["AccessKeyId"].as_str().unwrap().to_owned();
    iam::handle(&store, &root, "PutUserPolicy", &json!({
        "UserName":"reader","PolicyName":"peer","PolicyDocument":json!({
            "Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"dynamodb:ListTables","Resource":"*",
                "Condition":{"IpAddress":{"aws:SourceIp":"127.0.0.1/32"},"StringEquals":{"aws:UserAgent":"local-reader"}}}]
        }).to_string()
    })).unwrap();
    drop(store);
    let router = dynamodb::router(&database).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, router.into_make_service_with_connect_info::<std::net::SocketAddr>())
            .await.unwrap();
    });
    for (peer, forwarded, agent, status) in [
        ("127.0.0.1:0", "10.0.0.1", "local-reader", 200),
        ("127.0.0.2:0", "127.0.0.1", "local-reader", 403),
        ("127.0.0.1:0", "127.0.0.1", "other-reader", 403),
    ] {
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.bind(peer.parse().unwrap()).unwrap();
        let mut stream = socket.connect(address).await.unwrap();
        stream.write_all(format!("POST / HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nX-Amz-Target: DynamoDB_20120810.ListTables\r\nAuthorization: AWS4-HMAC-SHA256 Credential={key}/20261211/us-east-1/dynamodb/aws4_request, SignedHeaders=host, Signature=local\r\nX-Forwarded-For: {forwarded}\r\nUser-Agent: {agent}\r\nContent-Type: application/x-amz-json-1.0\r\nContent-Length: 2\r\n\r\n{{}}").as_bytes()).await.unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).await.unwrap();
        assert!(response.starts_with(&format!("HTTP/1.1 {status}")), "{response}");
    }
    server.abort();
    let _ = server.await;
    std::fs::remove_dir_all(directory).unwrap();
}
