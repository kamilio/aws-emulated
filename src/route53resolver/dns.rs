//! VPC-scoped Resolver rules and real forwarding to their configured DNS targets.
use super::*;
use hickory_proto::{
    op::{Message, MessageType, OpCode, ResponseCode},
    rr::{DNSClass, RecordType},
};
use std::{net::SocketAddr, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpStream, UdpSocket},
};

pub(crate) fn protected(name: &str) -> bool {
    let name = name.trim_end_matches('.');
    [
        "localhost",
        "localhost.floci.io",
        "localhost.localstack.cloud",
        "ec2.internal",
        "compute.internal",
    ]
    .iter()
    .any(|suffix| name == *suffix || name.ends_with(&format!(".{suffix}")))
}

fn rules(store: &Store, ctx: &Context, vpc: &str) -> Result<Vec<Value>, Error> {
    let db = store.lock()?;
    let mut stmt = db.prepare("SELECT r.document FROM resolver_resources r JOIN resolver_resources a ON a.account=r.account AND a.region=r.region AND a.kind='association' AND json_extract(a.document,'$.ResolverRuleId')=r.id WHERE r.account=?1 AND r.region=?2 AND r.kind='resolver-rule' AND json_extract(a.document,'$.VPCId')=?3 AND json_extract(a.document,'$.Status')='COMPLETE' ORDER BY r.id")?;
    stmt.query_map(params![ctx.account, ctx.region, vpc], |r| {
        r.get::<_, String>(0)
    })?
    .map(|v| Ok(serde_json::from_str(&v?)?))
    .collect()
}

pub fn domains(store: &Store, ctx: &Context, vpc: &str) -> Result<Vec<String>, Error> {
    let mut names = rules(store, ctx, vpc)?
        .iter()
        .filter(|v| {
            matches!(
                v["RuleType"].as_str(),
                Some("FORWARD" | "SYSTEM" | "RECURSIVE")
            )
        })
        .map(|v| domain(required(v, "DomainName")?))
        .collect::<Result<Vec<_>, _>>()?;
    names.sort();
    names.dedup();
    Ok(names)
}

fn valid(request: &Message) -> bool {
    request.metadata.message_type == MessageType::Query
        && request.metadata.op_code == OpCode::Query
        && request.queries.len() == 1
        && request.queries[0].query_class == DNSClass::IN
        && !matches!(
            request.queries[0].query_type,
            RecordType::AXFR | RecordType::IXFR
        )
        && request.signature.is_none()
        && request.version() == 0
}
fn matches(request: &Message, reply: &Message) -> bool {
    reply.metadata.message_type == MessageType::Response
        && reply.metadata.op_code == request.metadata.op_code
        && reply.metadata.id == request.metadata.id
        && reply.queries == request.queries
        && reply.signature.is_none()
}
async fn exchange(request: &Message, target: SocketAddr) -> Option<Message> {
    let bytes = request.to_vec().ok()?;
    let socket = UdpSocket::bind(if target.is_ipv4() {
        "0.0.0.0:0"
    } else {
        "[::]:0"
    })
    .await
    .ok()?;
    socket.connect(target).await.ok()?;
    socket.send(&bytes).await.ok()?;
    let mut buffer = vec![0; 65535];
    loop {
        let length = socket.recv(&mut buffer).await.ok()?;
        let Ok(mut reply) = Message::from_vec(&buffer[..length]) else {
            continue;
        };
        if !matches(request, &reply) {
            continue;
        }
        if reply.metadata.truncation {
            let mut tcp = TcpStream::connect(target).await.ok()?;
            tcp.write_u16(bytes.len() as u16).await.ok()?;
            tcp.write_all(&bytes).await.ok()?;
            let length = tcp.read_u16().await.ok()? as usize;
            tcp.read_exact(&mut buffer[..length]).await.ok()?;
            reply = Message::from_vec(&buffer[..length]).ok()?;
            if !matches(request, &reply) || reply.metadata.truncation {
                return None;
            }
        }
        return (!matches!(
            reply.metadata.response_code,
            ResponseCode::ServFail | ResponseCode::Refused
        ))
        .then_some(reply);
    }
}

pub async fn resolve(
    store: &Store,
    ctx: &Context,
    vpc: &str,
    request: &Message,
    services: Option<&Discovery>,
) -> Result<Option<Message>, Error> {
    if !valid(request) {
        return Err(invalid("DNS packet must contain one ordinary IN query"));
    }
    let name = request.queries[0].name.to_ascii().to_ascii_lowercase();
    if protected(&name) {
        return Ok(None);
    }
    let mut selected = None;
    let mut specificity = 0;
    for rule in rules(store, ctx, vpc)? {
        if !matches!(
            rule["RuleType"].as_str(),
            Some("FORWARD" | "SYSTEM" | "RECURSIVE")
        ) {
            continue;
        }
        let suffix = domain(required(&rule, "DomainName")?)?;
        if (suffix == "." || name == suffix || name.ends_with(&format!(".{suffix}")))
            && (selected.is_none() || suffix.len() > specificity)
        {
            specificity = suffix.len();
            selected = Some(rule);
        }
    }
    let question = &request.queries[0];
    if question.query_type == RecordType::PTR
        && let Ok(net) = question.name.parse_arpa_name()
        && net.addr().is_ipv4()
        && net.prefix_len() == 32
        && {
            let db = store.lock()?;
            config::autodefined_reverse_enabled(&db, ctx, vpc)?
        }
    {
        let data = endpoints::call(
            store,
            ctx,
            services,
            &endpoints::source(store, services)?,
            "ReadResolverVpc",
            &json!({"VpcId":vpc,"ReverseAddress":net.addr()}),
        )
        .await?;
        // A /20 network has one reverse zone per /24. Explicit rules
        // at the same zone or a more specific name take precedence.
        if let Some(prefix) = data["PrefixLength"].as_u64()
            && selected.as_ref().is_none_or(|rule| {
                text(rule, "DomainName")
                    .trim_end_matches('.')
                    .split('.')
                    .count()
                    < 2 + prefix.div_ceil(8) as usize
            })
        {
            use hickory_proto::rr::{Name, RData, Record, rdata::PTR};
            let mut reply = Message::new(request.metadata.id, MessageType::Response, OpCode::Query);
            reply.queries = request.queries.clone();
            reply.metadata.recursion_desired = request.metadata.recursion_desired;
            reply.metadata.recursion_available = true;
            if let Some(host) = data["Hostname"].as_str() {
                let target = Name::from_ascii(format!("{host}."))
                    .map_err(|e| Error::internal(e.to_string()))?;
                reply.answers.push(Record::from_rdata(
                    question.name.clone(),
                    60,
                    RData::PTR(PTR(target)),
                ));
            } else {
                reply.metadata.response_code = ResponseCode::NXDomain;
            }
            return Ok(Some(reply));
        }
    }
    let Some(rule) = selected.filter(|r| r["RuleType"] == "FORWARD") else {
        return Ok(None);
    };
    let targets = rule["TargetIps"]
        .as_array()
        .ok_or_else(|| Error::internal("Missing Resolver targets"))?;
    let mut addresses = Vec::new();
    for target in targets {
        let port = target["Port"].as_u64().unwrap_or(53) as u16;
        for field in ["Ip", "Ipv6"] {
            if let Some(ip) = target[field].as_str().and_then(|v| v.parse().ok()) {
                addresses.push(SocketAddr::new(ip, port));
            }
        }
    }
    if !addresses.is_empty() {
        let offset = uuid::Uuid::new_v4().as_u128() as usize % addresses.len();
        addresses.rotate_left(offset);
    }
    // Bound the whole request even when every target is unreachable. The caller's
    // discovery HTTP timeout is five seconds; leave time for its error response.
    for address in addresses {
        if let Ok(Some(reply)) =
            tokio::time::timeout(Duration::from_millis(250), exchange(request, address)).await
        {
            return Ok(Some(reply));
        }
    }
    Err(Error::internal("Every Resolver forwarding target failed"))
}

pub async fn handle(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    services: Option<&Discovery>,
) -> Result<Value, Error> {
    dispatch(store, ctx, action, input, true, services).await
}

pub(crate) async fn dispatch(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    forwarded: bool,
    services: Option<&Discovery>,
) -> Result<Value, Error> {
    let vpc = required(input, "VpcId")?;
    match action {
        "GetVpcResolverDomains" => Ok(json!({"Domains":domains(store,ctx,vpc)?})),
        "ResolveVpcQuery" | "RecordVpcAnswer" => {
            let packet: Vec<u8> = serde_json::from_value(input["Packet"].clone())
                .map_err(|_| invalid("Invalid DNS packet"))?;
            if packet.len() > 65535 {
                return Err(invalid("DNS packet exceeds 65535 bytes"));
            }
            let request = Message::from_vec(&packet).map_err(|_| invalid("Invalid DNS packet"))?;
            if action == "RecordVpcAnswer" {
                if request.metadata.message_type != MessageType::Response
                    || request.metadata.op_code != OpCode::Query
                    || request.queries.len() != 1
                    || request.queries[0].query_class != DNSClass::IN
                {
                    return Err(invalid("Expected one DNS answer"));
                }
                let peer = input["Peer"]
                    .as_str()
                    .map(str::parse)
                    .transpose()
                    .map_err(|_| invalid("Invalid query peer"))?;
                log_query(
                    store,
                    ctx,
                    vpc,
                    &request,
                    input["Tcp"] == true,
                    peer,
                    Some(required(input, "AssociationId")?),
                );
                return Ok(json!({}));
            }
            let deferred = input["DeferLog"] == true;
            let association: Option<String> = if forwarded && deferred {
                store.lock()?.prepare_cached(
                    "SELECT id FROM resolver_resources WHERE account=?1 AND region=?2
                     AND kind='query-log-config-association' AND json_extract(document,'$.ResourceId')=?3"
                )?.query_row(params![ctx.account,ctx.region,vpc], |row|row.get(0)).optional()?
            } else {
                None
            };
            let reply = match resolve(store, ctx, vpc, &request, services).await {
                Ok(reply) => reply,
                Err(_) if association.is_some() && valid(&request) => {
                    let mut failed = Message::error_msg(
                        request.metadata.id,
                        OpCode::Query,
                        ResponseCode::ServFail,
                    );
                    failed.queries = request.queries.clone();
                    Some(failed)
                }
                Err(error) => return Err(error),
            };
            if forwarded
                && !deferred
                && let Some(answer) = &reply
            {
                log_query(store, ctx, vpc, answer, input["Tcp"] == true, None, None);
            }
            let reply = reply
                .map(|v| v.to_vec().map_err(|e| Error::internal(e.to_string())))
                .transpose()?;
            let mut output = json!({"Packet":reply});
            if let Some(id) = association {
                output["LogAssociationId"] = json!(id);
            }
            Ok(output)
        }
        _ => Err(Error::unsupported(action)),
    }
}

pub(crate) fn log_query(
    store: &Store,
    ctx: &Context,
    vpc: &str,
    reply: &Message,
    tcp: bool,
    peer: Option<SocketAddr>,
    association: Option<&str>,
) {
    let Some(query) = reply.queries.first() else {
        return;
    };
    // A delivery failure must not change the DNS answer.
    let deliver = || -> Result<(), Error> {
        let account = &ctx.account;
        let db = store.lock()?;
        let Some((id, arn, failed, remote)) = db.prepare_cached(
            "SELECT a.id,json_extract(c.document,'$.DestinationArn'),json_extract(a.document,'$.Status')='FAILED',c.network_owner='remote'
             FROM resolver_resources a JOIN resolver_resources c
               ON c.account=a.account AND c.region=a.region AND c.kind='resolver-query-log-config'
              AND c.id=json_extract(a.document,'$.ResolverQueryLogConfigId')
             WHERE a.account=?1 AND a.region=?2 AND a.kind='query-log-config-association'
               AND json_extract(a.document,'$.ResourceId')=?3"
        )?.query_row(params![account,ctx.region,vpc], |row| Ok((row.get::<_,String>(0)?,row.get::<_,String>(1)?,row.get::<_,bool>(2)?,row.get::<_,bool>(3)?))).optional()?
        else { return Ok(()) };
        // A VPC may have been rebound while the listener was resolving a CNAME.
        if association.is_some_and(|expected| expected != id) {
            return Ok(());
        }
        let now = chrono::Utc::now();
        let answers = reply.answers.iter().map(|r| json!({
            "Rdata":r.data.to_string(),"Type":r.record_type().to_string(),"Class":r.dns_class.to_string()
        })).collect::<Vec<_>>();
        let mut event = json!({
            "version":"1.100000","account_id":account,"region":ctx.region,"vpc_id":vpc,
            "query_timestamp":now.to_rfc3339_opts(chrono::SecondsFormat::Millis,true),
            "query_name":query.name.to_ascii(),"query_type":query.query_type.to_string(),
            "query_class":query.query_class.to_string(),"rcode":format!("{:?}",reply.metadata.response_code).to_ascii_uppercase(),
            "answers":answers,"transport":if tcp {"TCP"} else {"UDP"}
        });
        if let Some(peer) = peer {
            event["srcaddr"] = json!(peer.ip().to_string());
            event["srcport"] = json!(peer.port().to_string());
        }
        let result = (|| -> Result<(), Error> {
            match arn.split(':').nth(2) {
                Some("s3") => {
                    let bucket = arn.rsplit(':').next().unwrap();
                    if !remote {
                        #[cfg(feature = "s3")]
                        crate::s3::destination_bucket(&db, ctx, bucket)?;
                        #[cfg(not(feature = "s3"))]
                        return Err(Error::unsupported(
                            "Restore local S3 for this query logging configuration",
                        ));
                    }
                    let prefix = format!(
                        "AWSLogs/{account}/vpcdnsquerylogs/{}/{}/",
                        vpc,
                        now.format("%Y/%m/%d")
                    );
                    db.execute("INSERT INTO resolver_query_batches(account,region,bucket,prefix,message,remote) VALUES(?1,?2,?3,?4,?5,?6)",
                        params![account,ctx.region,bucket,prefix,event.to_string(),remote])?;
                }
                Some("logs") if remote => {
                    let group = arn.trim_end_matches(":*").rsplit(':').next().unwrap();
                    let stream = format!("{vpc}_{id}");
                    let events =
                        json!([{"timestamp":now.timestamp_millis(),"message":event.to_string()}]);
                    db.execute("INSERT INTO native_log_deliveries(account,region,log_group,log_stream,events,recreate_destination,create_stream)
                        VALUES(?1,?2,?3,?4,?5,0,1)",params![account,ctx.region,group,stream,events.to_string()])?;
                }
                Some("firehose") if remote => {
                    return query_firehose::enqueue(&db, ctx, &arn, &event);
                }
                #[cfg(feature = "firehose")]
                Some("firehose") => {
                    crate::firehose::put_to_arn(&db, ctx, &arn, format!("{event}\n").as_bytes())?;
                }
                #[cfg(feature = "logs")]
                Some("logs") => {
                    let group = arn.trim_end_matches(":*").rsplit(':').next().unwrap();
                    let stream = format!("{}_{}", vpc, id);
                    let exists = db.prepare_cached(
                        "SELECT s.id IS NOT NULL FROM logs_groups g LEFT JOIN logs_streams s ON g.id=s.group_id AND s.name=?4
                         WHERE g.account=?1 AND g.region=?2 AND g.name=?3",
                    )?.query_row(params![account, ctx.region, group, stream], |row| row.get::<_,bool>(0)).optional()?
                        .ok_or_else(|| Error::new("ResourceNotFoundException","Missing log group"))?;
                    if !exists {
                        crate::logs::dispatch(
                            &db,
                            ctx,
                            "CreateLogStream",
                            &json!({"logGroupName":group,"logStreamName":stream}),
                        )?;
                    }
                    crate::logs::dispatch(
                        &db,
                        ctx,
                        "PutLogEvents",
                        &json!({
                            "logGroupName":group,"logStreamName":stream,
                            "logEvents":[{"timestamp":now.timestamp_millis(),"message":event.to_string()}]
                        }),
                    )?;
                }
                _ => {
                    return Err(Error::unsupported(
                        "Query logging destination module missing",
                    ));
                }
            }
            Ok(())
        })();
        if failed != result.is_err() {
            let (status, code, message) = match &result {
                Ok(()) => ("ACTIVE", "NONE", ""),
                Err(e) => (
                    "FAILED",
                    match e.code.as_str() {
                        "ResourceNotFoundException" | "NoSuchBucket" => "DESTINATION_NOT_FOUND",
                        "AccessDenied" => "ACCESS_DENIED",
                        _ => "INTERNAL_SERVICE_ERROR",
                    },
                    e.message.as_str(),
                ),
            };
            db.execute(
                "UPDATE resolver_resources SET document=json_set(document,'$.Status',?4,'$.Error',?5,'$.ErrorMessage',?6)
                 WHERE account=?1 AND region=?2 AND kind='query-log-config-association' AND id=?3",
                params![account,ctx.region,id,status,code,message],
            )?;
        }
        result
    };
    if let Err(error) = deliver() {
        tracing::warn!(code=%error.code, "Resolver query log delivery failed");
    }
}
