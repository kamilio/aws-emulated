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
) -> Result<Value, Error> {
    let vpc = required(input, "VpcId")?;
    match action {
        "GetVpcResolverDomains" => Ok(json!({"Domains":domains(store,ctx,vpc)?})),
        "ResolveVpcQuery" => {
            let packet: Vec<u8> = serde_json::from_value(input["Packet"].clone())
                .map_err(|_| invalid("Invalid DNS packet"))?;
            if packet.len() > 65535 {
                return Err(invalid("DNS packet exceeds 65535 bytes"));
            }
            let request = Message::from_vec(&packet).map_err(|_| invalid("Invalid DNS packet"))?;
            let reply = resolve(store, ctx, vpc, &request)
                .await?
                .map(|v| v.to_vec().map_err(|e| Error::internal(e.to_string())))
                .transpose()?;
            Ok(json!({"Packet":reply}))
        }
        _ => Err(Error::unsupported(action)),
    }
}
