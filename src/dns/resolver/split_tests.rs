use super::*;
use hickory_proto::{op::Query, rr::Name};

#[tokio::test]
async fn remote_resolver_logs_final_local_answers_once() {
    let directory = std::env::current_dir()
        .unwrap()
        .join(".work")
        .join(format!("resolver-split-{}", uuid::Uuid::new_v4()));
    let local = Arc::new(Store::open(&directory.join("local.sqlite")).unwrap());
    let remote_path = directory.join("remote.sqlite");
    let remote = Store::open(&remote_path).unwrap();
    let scope = ("us-east-1".into(), "vpc-one".into());
    let ctx = context("000000000000", &scope);
    {
        let db = local.lock().unwrap();
        db.execute(
            "INSERT INTO dns_resolver_owners(account,region,vpc,owner) VALUES(?1,?2,?3,'remote')",
            params![ctx.account, ctx.region, scope.1],
        )
        .unwrap();
        db.execute("INSERT INTO route53_zones(id,account,name,reference,document,internal) VALUES('ZLOCAL',?1,'private.internal.','split',?2,?3)",
            params![ctx.account,
                json!({"Id":"/hostedzone/ZLOCAL","Name":"private.internal.","Config":{"PrivateZone":true}}).to_string(),
                json!({"VPCs":[{"VPCRegion":ctx.region,"VPCId":scope.1}]}).to_string()]).unwrap();
        for (name, kind, value) in [
            ("app.private.internal.", "A", "192.0.2.81"),
            ("alias.private.internal.", "CNAME", "app.private.internal."),
        ] {
            db.execute("INSERT INTO route53_records(zone,name,kind,identifier,document) VALUES('ZLOCAL',?1,?2,'',?3)",
                params![name, kind, json!({"Name":name,"Type":kind,"TTL":60,"ResourceRecords":[{"Value":value}]}).to_string()]).unwrap();
        }
    }
    crate::ec2_catalog::save(
        &remote.lock().unwrap(),
        &ctx,
        "vpc",
        &scope.1,
        &json!({"vpcId":scope.1}),
    )
    .unwrap();
    crate::logs::dispatch(
        &remote.lock().unwrap(),
        &ctx,
        "CreateLogGroup",
        &json!({"logGroupName":"resolver"}),
    )
    .unwrap();
    let config = crate::route53resolver::handle(&remote, &ctx, "CreateResolverQueryLogConfig",
        &json!({"CreatorRequestId":"split","Name":"resolver","DestinationArn":"arn:aws:logs:us-east-1:000000000000:log-group:resolver:*"}), None).await.unwrap();
    crate::route53resolver::handle(&remote, &ctx, "AssociateResolverQueryLogConfig",
        &json!({"ResolverQueryLogConfigId":config["ResolverQueryLogConfig"]["Id"],"ResourceId":scope.1}), None).await.unwrap();
    drop(remote);
    let router = crate::route53resolver::wire::router(&remote_path, None).unwrap();
    let remote = rusqlite::Connection::open_with_flags(
        &remote_path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let worker = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let publication = directory.join("endpoints.json");
    std::fs::write(
        &publication,
        json!({"services":{"route53resolver":endpoint}}).to_string(),
    )
    .unwrap();
    let server = super::super::bind_scoped(
        local.clone(),
        "127.0.0.1:0".parse().unwrap(),
        ctx.account.clone(),
        Some(scope.clone()),
        false,
        Some(Discovery::new(publication).unwrap()),
    )
    .await
    .unwrap();
    let udp = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    udp.connect(server.address).await.unwrap();
    for (index, (name, tcp, expected_code, expected_answers)) in [
        (
            "app.private.internal.",
            false,
            ResponseCode::NoError,
            json!([{"Rdata":"192.0.2.81","Class":"IN","Type":"A"}]),
        ),
        (
            "missing.private.internal.",
            true,
            ResponseCode::NXDomain,
            json!([]),
        ),
        (
            "alias.private.internal.",
            false,
            ResponseCode::NoError,
            json!([{"Rdata":"app.private.internal.","Class":"IN","Type":"CNAME"},
                {"Rdata":"192.0.2.81","Class":"IN","Type":"A"}]),
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let mut request = Message::new(index as u16, MessageType::Query, OpCode::Query);
        request
            .queries
            .push(Query::query(Name::from_ascii(name).unwrap(), RecordType::A));
        request.metadata.recursion_desired = true;
        let bytes = request.to_vec().unwrap();
        let response = tokio::time::timeout(Duration::from_secs(5), async {
            let mut buffer = vec![0; 65535];
            let length = if tcp {
                let mut socket = TcpStream::connect(server.address).await.unwrap();
                socket.write_u16(bytes.len() as u16).await.unwrap();
                socket.write_all(&bytes).await.unwrap();
                let length = socket.read_u16().await.unwrap() as usize;
                socket.read_exact(&mut buffer[..length]).await.unwrap();
                length
            } else {
                udp.send(&bytes).await.unwrap();
                udp.recv(&mut buffer).await.unwrap()
            };
            Message::from_vec(&buffer[..length]).unwrap()
        })
        .await
        .unwrap();
        assert_eq!(response.metadata.response_code, expected_code);
        assert_eq!(response.metadata.id, request.metadata.id);
        assert_eq!(response.queries, request.queries);
        let answers: Vec<Value> = response.answers.iter().map(|record| json!({
            "Rdata":record.data.to_string(),"Class":record.dns_class.to_string(),"Type":record.record_type().to_string()
        })).collect();
        assert_eq!(json!(answers), expected_answers);
        let db = &remote;
        let mut statement = db
            .prepare("SELECT message FROM logs_events ORDER BY id")
            .unwrap();
        let messages: Vec<String> = statement
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(
            messages.len(),
            index + 1,
            "Each query must emit exactly one event"
        );
        let event: Value = serde_json::from_str(messages.last().unwrap()).unwrap();
        assert_eq!(event["query_name"], name);
        assert_eq!(event["vpc_id"], scope.1);
        assert_eq!(event["srcaddr"], "127.0.0.1");
        assert_eq!(event["transport"], if tcp { "TCP" } else { "UDP" });
        assert_eq!(event["rcode"], if tcp { "NXDOMAIN" } else { "NOERROR" });
        assert_eq!(event["answers"], expected_answers);
    }
    drop(server);
    worker.abort();
    let _ = worker.await;
    drop(remote);
    drop(local);
    std::fs::remove_dir_all(directory).unwrap();
}
