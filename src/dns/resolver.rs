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
