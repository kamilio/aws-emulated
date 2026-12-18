//! Keep a workload's Resolver owner stable through restarts and module changes.
use super::*;
use crate::{Context, Error, discovery::Discovery};
use rusqlite::{OptionalExtension, params};
use serde_json::{Value, json};

fn owner(
    store: &Store,
    services: Option<&Discovery>,
    ctx: &Context,
    vpc: &str,
) -> Result<Option<String>, Error> {
    let db = store.lock()?;
    let old: Option<String> = db
        .query_row(
            "SELECT owner FROM dns_resolver_owners WHERE account=?1 AND region=?2 AND vpc=?3",
            params![ctx.account, ctx.region, vpc],
            |r| r.get(0),
        )
        .optional()?;
    if old.as_deref() == Some("remote") {
        return Ok(old);
    }
    let local: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='resolver_resources')",
        [],
        |r| r.get(0),
    )?;
    if local {
        let associated:bool = db.query_row("SELECT EXISTS(SELECT 1 FROM resolver_resources WHERE account=?1 AND region=?2 AND kind='association' AND json_extract(document,'$.VPCId')=?3)",params![ctx.account,ctx.region,vpc],|r|r.get(0))?;
        if !associated {
            return Ok(None);
        }
    }
    if old.is_some() {
        return Ok(old);
    }
    let source = if local {
        "local"
    } else if let Some(services) = services {
        if services.publication()?["services"]
            .get("route53resolver")
            .is_some()
        {
            "remote"
        } else {
            return Ok(None);
        }
    } else {
        return Ok(None);
    };
    db.execute(
        "INSERT INTO dns_resolver_owners(account,region,vpc,owner) VALUES(?1,?2,?3,?4)",
        params![ctx.account, ctx.region, vpc, source],
    )?;
    Ok(Some(source.into()))
}
fn context(account: &str, vpc: &(String, String)) -> Context {
    Context {
        account: account.into(),
        region: vpc.0.clone(),
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    }
}
async fn call(
    store: &Store,
    services: Option<&Discovery>,
    account: &str,
    vpc: &(String, String),
    action: &str,
    input: &Value,
) -> Result<Option<Value>, Error> {
    let ctx = context(account, vpc);
    let Some(owner) = owner(store, services, &ctx, &vpc.1)? else {
        return Ok(None);
    };
    if owner == "local" {
        #[cfg(feature = "route53resolver")]
        return crate::route53resolver::dns::handle(store, &ctx, action, input)
            .await
            .map(Some);
        #[cfg(not(feature = "route53resolver"))]
        return Err(Error::unsupported(
            "Restore the Resolver module that owns this VPC's DNS rules",
        ));
    }
    services
        .ok_or_else(|| {
            Error::unsupported("Restore service discovery for this VPC's Resolver owner")
        })?
        .json(
            &ctx,
            "route53resolver",
            &format!("AwsEmulatedResolver.{action}"),
            input,
        )
        .await
        .map(Some)
}
pub(super) async fn reply(
    store: &Store,
    services: Option<&Discovery>,
    account: &str,
    vpc: &(String, String),
    request: &Message,
) -> Result<Option<Message>, Error> {
    // EC2's own DNS names must remain local even when a catch-all rule exists.
    let name = request.queries[0].name.to_ascii().to_ascii_lowercase();
    if [
        "localhost",
        "localhost.floci.io",
        "localhost.localstack.cloud",
        "ec2.internal",
        "compute.internal",
    ]
    .iter()
    .any(|suffix| name.trim_end_matches('.') == *suffix || name.ends_with(&format!(".{suffix}.")))
    {
        return Ok(None);
    }
    let packet = request
        .to_vec()
        .map_err(|e| Error::internal(e.to_string()))?;
    let Some(result) = call(
        store,
        services,
        account,
        vpc,
        "ResolveVpcQuery",
        &json!({"VpcId":vpc.1,"Packet":packet}),
    )
    .await?
    else {
        return Ok(None);
    };
    if result.get("Packet").is_some_and(Value::is_null) {
        return Ok(None);
    }
    let packet: Vec<u8> = serde_json::from_value(result["Packet"].clone())?;
    if packet.len() > 65535 {
        return Err(Error::internal("Oversized Resolver DNS response"));
    }
    let reply = Message::from_vec(&packet).map_err(|e| Error::internal(e.to_string()))?;
    if reply.metadata.id != request.metadata.id
        || reply.metadata.message_type != MessageType::Response
        || reply.metadata.op_code != request.metadata.op_code
        || reply.queries != request.queries
    {
        return Err(Error::internal("Mismatched Resolver DNS response"));
    }
    Ok(Some(reply))
}
#[cfg(feature = "ecs")]
pub(super) async fn domains(
    store: &Store,
    services: Option<&Discovery>,
    account: &str,
    vpc: &(String, String),
) -> Result<Vec<String>, Error> {
    let Some(result) = call(
        store,
        services,
        account,
        vpc,
        "GetVpcResolverDomains",
        &json!({"VpcId":vpc.1}),
    )
    .await?
    else {
        return Ok(vec![]);
    };
    let values: Vec<String> = serde_json::from_value(result["Domains"].clone())?;
    if values
        .iter()
        .any(|v| !v.ends_with('.') || v.len() > 254 || v.contains('/') || v.contains('#'))
    {
        return Err(Error::internal("Invalid Resolver DNS domain"));
    }
    Ok(values
        .into_iter()
        .map(|v| {
            if v == "." {
                "#".into()
            } else {
                v.trim_end_matches('.').to_owned()
            }
        })
        .collect())
}

#[cfg(all(feature = "route53resolver", feature = "logs"))]
pub(super) fn log_query(
    store: &Store,
    account: &str,
    vpc: &(String, String),
    query: &hickory_proto::op::Query,
    reply: &Message,
    tcp: bool,
    peer: Option<SocketAddr>,
) {
    // A delivery failure must not change the DNS answer.
    let deliver = || -> Result<(), Error> {
        let db = store.lock()?;
        let Some((id, arn, failed)) = db.prepare_cached(
            "SELECT a.id,json_extract(c.document,'$.DestinationArn'),json_extract(a.document,'$.Status')='FAILED'
             FROM resolver_resources a JOIN resolver_resources c
               ON c.account=a.account AND c.region=a.region AND c.kind='resolver-query-log-config'
              AND c.id=json_extract(a.document,'$.ResolverQueryLogConfigId')
             WHERE a.account=?1 AND a.region=?2 AND a.kind='query-log-config-association'
               AND json_extract(a.document,'$.ResourceId')=?3"
        )?.query_row(params![account,vpc.0,vpc.1], |row| Ok((row.get::<_,String>(0)?,row.get::<_,String>(1)?,row.get::<_,bool>(2)?))).optional()?
        else { return Ok(()) };
        let group = arn.trim_end_matches(":*").rsplit(':').next().unwrap();
        let ctx = context(account, vpc);
        let stream = format!("{}_{}", vpc.1, id);
        let exists = db.prepare_cached(
            "SELECT s.id IS NOT NULL FROM logs_groups g LEFT JOIN logs_streams s ON g.id=s.group_id AND s.name=?4
             WHERE g.account=?1 AND g.region=?2 AND g.name=?3",
        )?.query_row(params![account, vpc.0, group, stream], |row| row.get::<_,bool>(0)).optional()?;
        if failed != exists.is_none() {
            let (status, code, message) = if failed {
                ("ACTIVE", "NONE", "")
            } else {
                (
                    "FAILED",
                    "DESTINATION_NOT_FOUND",
                    "Destination log group was deleted",
                )
            };
            db.execute(
                "UPDATE resolver_resources SET document=json_set(document,'$.Status',?4,'$.Error',?5,'$.ErrorMessage',?6)
                 WHERE account=?1 AND region=?2 AND kind='query-log-config-association' AND id=?3",
                params![account,vpc.0,id,status,code,message],
            )?;
        }
        let Some(exists) = exists else { return Ok(()) };
        if !exists {
            crate::logs::dispatch(
                &db,
                &ctx,
                "CreateLogStream",
                &json!({"logGroupName":group,"logStreamName":stream}),
            )?;
        }
        let now = chrono::Utc::now();
        let answers = reply.answers.iter().map(|r| json!({
            "Rdata":r.data.to_string(),"Type":r.record_type().to_string(),"Class":r.dns_class.to_string()
        })).collect::<Vec<_>>();
        let mut event = json!({
            "version":"1.100000","account_id":account,"region":vpc.0,"vpc_id":vpc.1,
            "query_timestamp":now.to_rfc3339_opts(chrono::SecondsFormat::Millis,true),
            "query_name":query.name.to_ascii(),"query_type":query.query_type.to_string(),
            "query_class":query.query_class.to_string(),"rcode":format!("{:?}",reply.metadata.response_code).to_ascii_uppercase(),
            "answers":answers,"transport":if tcp {"TCP"} else {"UDP"}
        });
        if let Some(peer) = peer {
            event["srcaddr"] = json!(peer.ip().to_string());
            event["srcport"] = json!(peer.port().to_string());
        }
        crate::logs::dispatch(
            &db,
            &ctx,
            "PutLogEvents",
            &json!({
                "logGroupName":group,"logStreamName":stream,
                "logEvents":[{"timestamp":now.timestamp_millis(),"message":event.to_string()}]
            }),
        )?;
        Ok(())
    };
    if let Err(error) = deliver() {
        tracing::warn!(code=%error.code, "Resolver query log delivery failed");
    }
}

#[cfg(all(
    test,
    feature = "ec2",
    feature = "ecs",
    feature = "route53",
    feature = "route53resolver"
))]
mod tests {
    use super::*;
    use hickory_proto::{
        op::Query,
        rr::{Name, RData, Record, rdata::A},
    };

    #[tokio::test]
    async fn scoped_listener_forwards_udp_tcp_and_honors_live_disassociation() {
        let directory = std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("resolver-listener-{}", uuid::Uuid::new_v4()));
        let store = Arc::new(Store::open(&directory.join("state.sqlite")).unwrap());
        let ctx = context("000000000000", &("us-east-1".into(), "vpc-one".into()));
        {
            let db = store.lock().unwrap();
            crate::ec2_catalog::save(&db, &ctx, "vpc", "vpc-one", &json!({"vpcId":"vpc-one"}))
                .unwrap();
        }
        #[cfg(feature = "logs")]
        let (config, association) = {
            crate::logs::dispatch(
                &store.lock().unwrap(),
                &ctx,
                "CreateLogGroup",
                &json!({"logGroupName":"resolver"}),
            )
            .unwrap();
            let config = crate::route53resolver::handle(
                &store,
                &ctx,
                "CreateResolverQueryLogConfig",
                &json!({"CreatorRequestId":"local","Name":"resolver","DestinationArn":
                    "arn:aws:logs:us-east-1:000000000000:log-group:resolver:*"}),
                None,
            )
            .await
            .unwrap();
            let id = config["ResolverQueryLogConfig"]["Id"].clone();
            let association = crate::route53resolver::handle(
                &store,
                &ctx,
                "AssociateResolverQueryLogConfig",
                &json!({"ResolverQueryLogConfigId":id,"ResourceId":"vpc-one"}),
                None,
            )
            .await
            .unwrap();
            (
                id,
                association["ResolverQueryLogConfigAssociation"]["Id"].clone(),
            )
        };
        let target = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let port = target.local_addr().unwrap().port();
        let worker = tokio::spawn(async move {
            let mut buffer = vec![0; 65535];
            loop {
                let (length, peer) = target.recv_from(&mut buffer).await.unwrap();
                let request = Message::from_vec(&buffer[..length]).unwrap();
                let mut reply =
                    Message::new(request.metadata.id, MessageType::Response, OpCode::Query);
                reply.queries = request.queries.clone();
                reply.answers.push(Record::from_rdata(
                    request.queries[0].name.clone(),
                    0,
                    RData::A(A("192.0.2.80".parse().unwrap())),
                ));
                target
                    .send_to(&reply.to_vec().unwrap(), peer)
                    .await
                    .unwrap();
            }
        });
        let created=crate::route53resolver::handle(&store,&ctx,"CreateResolverRule",&json!({"RuleType":"FORWARD","DomainName":"scoped.internal","ResolverEndpointId":"rslvr-out-test","TargetIps":[{"Ip":"127.0.0.1","Port":port}]}),None).await.unwrap();
        let id = created["ResolverRule"]["Id"].as_str().unwrap();
        crate::route53resolver::handle(
            &store,
            &ctx,
            "AssociateResolverRule",
            &json!({"ResolverRuleId":id,"VPCId":"vpc-one"}),
            None,
        )
        .await
        .unwrap();
        let server = super::super::bind_scoped(
            store.clone(),
            "127.0.0.1:0".parse().unwrap(),
            ctx.account.clone(),
            Some((ctx.region.clone(), "vpc-one".into())),
            false,
            None,
        )
        .await
        .unwrap();
        let mut request = Message::new(42, MessageType::Query, OpCode::Query);
        request.queries.push(Query::query(
            Name::from_ascii("app.scoped.internal.").unwrap(),
            RecordType::A,
        ));
        request.metadata.recursion_desired = true;
        let bytes = request.to_vec().unwrap();
        let udp = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        udp.connect(server.address).await.unwrap();
        udp.send(&bytes).await.unwrap();
        let mut buffer = vec![0; 65535];
        let length = tokio::time::timeout(Duration::from_secs(3), udp.recv(&mut buffer))
            .await
            .unwrap()
            .unwrap();
        let reply = Message::from_vec(&buffer[..length]).unwrap();
        assert_eq!(
            reply.answers[0].data,
            RData::A(A("192.0.2.80".parse().unwrap()))
        );
        assert_eq!(reply.metadata.id, 42);
        let mut tcp = TcpStream::connect(server.address).await.unwrap();
        tcp.write_u16(bytes.len() as u16).await.unwrap();
        tcp.write_all(&bytes).await.unwrap();
        let length = tcp.read_u16().await.unwrap() as usize;
        tcp.read_exact(&mut buffer[..length]).await.unwrap();
        assert_eq!(
            Message::from_vec(&buffer[..length]).unwrap().answers,
            reply.answers
        );
        #[cfg(feature = "logs")]
        {
            let logs = |action, input: Value| {
                crate::logs::dispatch(&store.lock().unwrap(), &ctx, action, &input).unwrap()
            };
            let events =
                || logs("FilterLogEvents", json!({"logGroupName":"resolver"}))["events"].clone();
            let received = events();
            assert_eq!(received.as_array().unwrap().len(), 2);
            let mut transports = Vec::new();
            for event in received.as_array().unwrap() {
                let message: Value =
                    serde_json::from_str(event["message"].as_str().unwrap()).unwrap();
                assert_eq!(message["query_name"], "app.scoped.internal.");
                assert_eq!(message["vpc_id"], "vpc-one");
                assert_eq!(message["srcaddr"], "127.0.0.1");
                assert_eq!(message["rcode"], "NOERROR");
                assert_eq!(
                    message["answers"][0],
                    json!({"Rdata":"192.0.2.80","Class":"IN","Type":"A"})
                );
                transports.push(message["transport"].as_str().unwrap().to_owned());
            }
            transports.sort();
            assert_eq!(transports, ["TCP", "UDP"]);
            logs("DeleteLogGroup", json!({"logGroupName":"resolver"}));
            for expected in ["DESTINATION_NOT_FOUND", "NONE"] {
                udp.send(&bytes).await.unwrap();
                let length = tokio::time::timeout(Duration::from_secs(3), udp.recv(&mut buffer))
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    Message::from_vec(&buffer[..length]).unwrap().answers,
                    reply.answers
                );
                let result = crate::route53resolver::handle(
                    &store,
                    &ctx,
                    "GetResolverQueryLogConfigAssociation",
                    &json!({"ResolverQueryLogConfigAssociationId":association}),
                    None,
                )
                .await
                .unwrap();
                assert_eq!(
                    result["ResolverQueryLogConfigAssociation"]["Error"],
                    expected
                );
                if expected != "NONE" {
                    logs("CreateLogGroup", json!({"logGroupName":"resolver"}));
                }
            }
            assert_eq!(events().as_array().unwrap().len(), 1);
            crate::route53resolver::handle(
                &store,
                &ctx,
                "DisassociateResolverQueryLogConfig",
                &json!({"ResolverQueryLogConfigId":config,"ResourceId":"vpc-one"}),
                None,
            )
            .await
            .unwrap();
            udp.send(&bytes).await.unwrap();
            tokio::time::timeout(Duration::from_secs(3), udp.recv(&mut buffer))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(events().as_array().unwrap().len(), 1);
        }
        assert_eq!(
            domains(
                &store,
                None,
                &ctx.account,
                &(ctx.region.clone(), "vpc-one".into())
            )
            .await
            .unwrap(),
            vec!["scoped.internal"]
        );
        crate::route53resolver::handle(
            &store,
            &ctx,
            "DisassociateResolverRule",
            &json!({"ResolverRuleId":id,"VPCId":"vpc-one"}),
            None,
        )
        .await
        .unwrap();
        assert!(
            super::reply(
                &store,
                None,
                &ctx.account,
                &(ctx.region.clone(), "vpc-one".into()),
                &request
            )
            .await
            .unwrap()
            .is_none()
        );
        // Another VPC never borrows the first one's rule ownership or response.
        assert!(
            super::reply(
                &store,
                None,
                &ctx.account,
                &(ctx.region.clone(), "vpc-two".into()),
                &request
            )
            .await
            .unwrap()
            .is_none()
        );
        let root = crate::route53resolver::handle(
            &store,
            &ctx,
            "CreateResolverRule",
            &json!({"RuleType":"FORWARD","DomainName":".","ResolverEndpointId":"rslvr-out-test","TargetIps":[{"Ip":"127.0.0.1","Port":port}]}),
            None,
        ).await.unwrap();
        crate::route53resolver::handle(
            &store,
            &ctx,
            "AssociateResolverRule",
            &json!({"ResolverRuleId":root["ResolverRule"]["Id"],"VPCId":"vpc-one"}),
            None,
        )
        .await
        .unwrap();
        // Exercise the domain list actually used to configure ECS dnsmasq.
        assert_eq!(
            super::super::discovered::zones(
                &store,
                None,
                &ctx.account,
                &(ctx.region.clone(), "vpc-one".into())
            )
            .await
            .unwrap(),
            vec!["#"]
        );
        drop(tcp);
        drop(server);
        worker.abort();
        let _ = worker.await;
        drop(store);
        std::fs::remove_dir_all(directory).unwrap();
    }
}
