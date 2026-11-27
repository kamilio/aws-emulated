use super::*;
use tokio::net::TcpStream;

async fn upstream(request: &Message) -> Option<Message> {
    let packet = request.to_vec().ok()?;
    let configuration = std::fs::read_to_string("/etc/resolv.conf").ok()?;
    for address in configuration.lines().filter_map(|line| {
        let mut fields = line.split_whitespace();
        (fields.next()? == "nameserver")
            .then(|| fields.next()?.parse::<std::net::IpAddr>().ok())
            .flatten()
    }) {
        let exchange = async {
            let bind = if address.is_ipv4() {
                "0.0.0.0:0"
            } else {
                "[::]:0"
            };
            let socket = UdpSocket::bind(bind).await.ok()?;
            socket.connect((address, 53)).await.ok()?;
            socket.send(&packet).await.ok()?;
            let mut bytes = vec![0; 65535];
            let length = socket.recv(&mut bytes).await.ok()?;
            let mut reply = Message::from_vec(&bytes[..length]).ok()?;
            if reply.metadata.truncation {
                let mut stream = TcpStream::connect((address, 53)).await.ok()?;
                stream.write_u16(packet.len() as u16).await.ok()?;
                stream.write_all(&packet).await.ok()?;
                let length = stream.read_u16().await.ok()? as usize;
                stream.read_exact(&mut bytes[..length]).await.ok()?;
                reply = Message::from_vec(&bytes[..length]).ok()?;
            }
            (reply.metadata.id == request.metadata.id
                && reply.metadata.message_type == MessageType::Response
                && reply.queries == request.queries
                && reply.metadata.response_code != ResponseCode::ServFail
                && reply.metadata.response_code != ResponseCode::Refused)
                .then_some(reply)
        };
        if let Ok(Some(reply)) = tokio::time::timeout(Duration::from_secs(2), exchange).await {
            return Some(reply);
        }
    }
    None
}

async fn query(
    store: &Store,
    account: &str,
    vpc: &(String, String),
    private_zones: bool,
    request: &Message,
    depth: u8,
) -> Option<Message> {
    if depth > 16 {
        return None;
    }
    let bytes = answer(
        store,
        account,
        Some(vpc),
        private_zones,
        &request.to_vec().ok()?,
        true,
    )?;
    let mut reply = Message::from_vec(&bytes).ok()?;
    if reply.metadata.response_code == ResponseCode::Refused {
        reply = upstream(request).await?;
    }
    // Re-evaluate every CNAME target in the VPC before trusting an upstream's
    // remaining answers. Public aliases can point into a local private zone.
    if !matches!(
        request.queries[0].query_type,
        RecordType::CNAME | RecordType::ANY
    ) && let Some(record) = reply
        .answers
        .iter()
        .find(|record| {
            record.name.to_lowercase() == request.queries[0].name.to_lowercase()
                && matches!(record.data, RData::CNAME(_))
        })
        .cloned()
        && let RData::CNAME(target) = &record.data
    {
        let mut next = request.clone();
        next.queries[0].name = target.0.clone();
        let tail = Box::pin(query(store, account, vpc, private_zones, &next, depth + 1)).await?;
        reply.answers = vec![record];
        reply.answers.extend(tail.answers);
        reply.authorities = tail.authorities;
        reply.additionals = tail.additionals;
        reply.metadata.response_code = tail.metadata.response_code;
    }
    Some(reply)
}

/// Resolve in a VPC, using the host's DNS servers only outside visible zones.
/// Private negative answers never fall back to public DNS. No answers are cached.
pub async fn resolve(
    store: &Store,
    account: &str,
    vpc: &(String, String),
    private_zones: bool,
    packet: &[u8],
    tcp: bool,
) -> Option<Vec<u8>> {
    let request = Message::from_vec(packet).ok();
    let Some(request) = request.filter(|request| {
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
    }) else {
        return answer(store, account, Some(vpc), private_zones, packet, tcp);
    };
    let mut reply = match tokio::time::timeout(
        Duration::from_secs(8),
        query(store, account, vpc, private_zones, &request, 0),
    )
    .await
    {
        Ok(Some(reply)) => reply,
        _ => {
            let mut reply =
                Message::error_msg(request.metadata.id, OpCode::Query, ResponseCode::ServFail);
            reply.queries = request.queries.clone();
            reply
        }
    };
    reply.metadata.authoritative = false;
    reply.metadata.recursion_available = true;
    reply.metadata.recursion_desired = request.metadata.recursion_desired;
    let limit = if tcp {
        65535
    } else {
        request.max_payload().clamp(512, 4096) as usize
    };
    if let Ok(bytes) = reply.to_vec()
        && bytes.len() <= limit
    {
        return Some(bytes);
    }
    reply.answers.clear();
    reply.authorities.clear();
    reply.additionals.clear();
    if tcp {
        reply.metadata.response_code = ResponseCode::ServFail;
    } else {
        reply.metadata.truncation = true;
    }
    reply.to_vec().ok()
}
