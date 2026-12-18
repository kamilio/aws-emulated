//! DNS packet handling and VPC recursive resolution, shared by EC2 and Route 53.
use crate::Store;
#[cfg(feature = "discovery")]
pub(crate) mod discovered;
#[cfg(feature = "discovery")]
mod resolver;
use hickory_proto::{
    op::{Edns, Message, MessageType, OpCode, ResponseCode},
    rr::{DNSClass, RData, RecordType},
};
use std::{net::SocketAddr, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream, UdpSocket},
    task::JoinHandle,
};

/// Owns the bound DNS sockets and stops their workers when dropped.
pub struct Server {
    pub address: SocketAddr,
    tasks: Vec<JoinHandle<()>>,
}
impl Drop for Server {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}
/// Bind authoritative DNS; Route 53 zones use the selected account.
/// No recursive upstream requests are made.
pub async fn bind(
    store: Arc<Store>,
    address: SocketAddr,
    account: String,
) -> Result<Server, Box<dyn std::error::Error>> {
    bind_scoped(
        store,
        address,
        account,
        None,
        false,
        #[cfg(feature = "discovery")]
        None,
    )
    .await
}
pub(crate) async fn bind_scoped(
    store: Arc<Store>,
    address: SocketAddr,
    account: String,
    vpc: Option<(String, String)>,
    recursive: bool,
    #[cfg(feature = "discovery")] services: Option<crate::discovery::Discovery>,
) -> Result<Server, Box<dyn std::error::Error>> {
    let tcp = TcpListener::bind(address).await?;
    let address = tcp.local_addr()?;
    let udp = UdpSocket::bind(address).await?;
    let udp_store = store.clone();
    let udp_account = account.clone();
    let udp_vpc = vpc.clone();
    #[cfg(feature = "discovery")]
    let udp_services = services.clone();
    let udp_task = tokio::spawn(async move {
        let udp = Arc::new(udp);
        let mut requests = tokio::task::JoinSet::new();
        let mut packet = vec![0; 65535];
        loop {
            tokio::select! {
                _ = requests.join_next(), if !requests.is_empty() => {},
                received = udp.recv_from(&mut packet) => {
                    let (length, peer) = match received {
                        Ok(value) => value,
                        Err(error) => { tracing::error!(%error,"DNS receive failed"); break; }
                    };
                    if requests.len() >= 256 { continue; }
                    let packet = packet[..length].to_vec();
                    let udp = udp.clone(); let store = udp_store.clone(); let account = udp_account.clone(); let vpc = udp_vpc.clone();
                    #[cfg(feature = "discovery")]
                    let services = udp_services.clone();
                    requests.spawn(async move {
                        if let Some(reply) = bound_answer(&store, &account, vpc.as_ref(), recursive, &packet, false, peer, #[cfg(feature = "discovery")] services.as_ref()).await {
                            let _ = udp.send_to(&reply, peer).await;
                        }
                    });
                }
            }
        }
    });
    let tcp_task = tokio::spawn(async move {
        let mut connections = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                _=connections.join_next(),if !connections.is_empty()=>{},
                accepted=tcp.accept()=>{
                    let (mut stream,peer)=match accepted{Ok(value)=>value,Err(error)=>{tracing::error!(%error,"DNS accept failed");tokio::time::sleep(Duration::from_millis(100)).await;continue}};
                    let store=store.clone();let account=account.clone();let vpc=vpc.clone();
                    #[cfg(feature = "discovery")] let services=services.clone();
                    connections.spawn(async move{
                        loop{
                            let read=async{
                                let length=stream.read_u16().await?;let mut packet=vec![0;length as usize];stream.read_exact(&mut packet).await?;Ok::<_,std::io::Error>(packet)
                            };
                            let packet=match tokio::time::timeout(Duration::from_secs(30),read).await{Ok(Ok(packet))=>packet,_=>break};
                            let Some(reply)=bound_answer(&store,&account,vpc.as_ref(),recursive,&packet,true,peer,#[cfg(feature = "discovery")] services.as_ref()).await else{break};
                            let write=async{stream.write_u16(reply.len() as u16).await?;stream.write_all(&reply).await};
                            if !matches!(tokio::time::timeout(Duration::from_secs(30),write).await,Ok(Ok(()))){break}
                        }
                    });
                }
            }
        }
    });
    Ok(Server {
        address,
        tasks: vec![udp_task, tcp_task],
    })
}

async fn bound_answer(
    store: &Store,
    account: &str,
    vpc: Option<&(String, String)>,
    recursive: bool,
    packet: &[u8],
    tcp: bool,
    _peer: SocketAddr,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Option<Vec<u8>> {
    if recursive && let Some(vpc) = vpc {
        return resolve_discovered(
            store,
            account,
            vpc,
            true,
            packet,
            tcp,
            #[cfg(feature = "discovery")]
            services,
        )
        .await;
    }
    #[cfg(feature = "discovery")]
    if let Some(vpc) = vpc {
        return discovered::answer(store, services, account, vpc, packet, tcp, _peer).await;
    }
    answer(store, account, vpc, true, packet, tcp)
}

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
    #[cfg(feature = "discovery")] log: &mut Option<String>,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Option<Message> {
    if depth > 16 {
        return None;
    }
    #[cfg(feature = "discovery")]
    let forwarded = match resolver::reply(store, services, account, vpc, request, log)
        .await
        .ok()?
    {
        Some(reply) => Some(reply),
        None => discovered::guest_answer(store, services, account, vpc, private_zones, request)
            .await
            .ok()?,
    };
    #[cfg(not(feature = "discovery"))]
    let forwarded: Option<Message> = {
        let db = store.lock().ok()?;
        let saved: bool = db
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='dns_route53_bindings')",
                [],
                |r| r.get(0),
            )
            .ok()?;
        if saved && db.query_row(
            "SELECT EXISTS(SELECT 1 FROM dns_route53_bindings WHERE account=?1 AND region=?2 AND vpc=?3)",
            rusqlite::params![account,vpc.0,vpc.1], |r| r.get::<_,bool>(0),
        ).ok()? { return None; }
        None
    };
    let mut reply = if let Some(reply) = forwarded {
        reply
    } else {
        let bytes = answer(
            store,
            account,
            Some(vpc),
            private_zones,
            &request.to_vec().ok()?,
            true,
        )?;
        Message::from_vec(&bytes).ok()?
    };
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
        let tail = Box::pin(query(
            store,
            account,
            vpc,
            private_zones,
            &next,
            depth + 1,
            #[cfg(feature = "discovery")]
            log,
            #[cfg(feature = "discovery")]
            services,
        ))
        .await?;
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
    resolve_discovered(
        store,
        account,
        vpc,
        private_zones,
        packet,
        tcp,
        #[cfg(feature = "discovery")]
        None,
    )
    .await
}

/// Resolve VPC queries with independently owned Route 53 zones and Resolver rules.
pub async fn resolve_discovered(
    store: &Store,
    account: &str,
    vpc: &(String, String),
    private_zones: bool,
    packet: &[u8],
    tcp: bool,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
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
    #[cfg(feature = "discovery")]
    let mut log = None;
    let mut reply = match tokio::time::timeout(
        Duration::from_secs(8),
        query(
            store,
            account,
            vpc,
            private_zones,
            &request,
            0,
            #[cfg(feature = "discovery")]
            &mut log,
            #[cfg(feature = "discovery")]
            services,
        ),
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
    let bytes = encode_reply(&request, &mut reply, tcp)?;
    #[cfg(feature = "discovery")]
    resolver::record(store, services, account, vpc, log, &reply, &bytes, tcp, None).await;
    Some(bytes)
}

fn encode_reply(request: &Message, reply: &mut Message, tcp: bool) -> Option<Vec<u8>> {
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

pub(crate) fn answer(
    store: &Store,
    account: &str,
    vpc: Option<&(String, String)>,
    private_zones: bool,
    packet: &[u8],
    tcp: bool,
) -> Option<Vec<u8>> {
    let db = store.lock().ok()?;
    answer_db(&db, account, vpc, private_zones, packet, tcp)
}

pub(crate) fn answer_db(
    db: &rusqlite::Connection,
    account: &str,
    vpc: Option<&(String, String)>,
    private_zones: bool,
    packet: &[u8],
    tcp: bool,
) -> Option<Vec<u8>> {
    if packet.len() < 2 {
        return None;
    }
    let request = match Message::from_vec(packet) {
        Ok(request) => request,
        Err(_) => {
            return Message::error_msg(
                u16::from_be_bytes([packet[0], packet[1]]),
                OpCode::Query,
                ResponseCode::FormErr,
            )
            .to_vec()
            .ok();
        }
    };
    let mut response = Message::new(
        request.metadata.id,
        MessageType::Response,
        request.metadata.op_code,
    );
    response.metadata.recursion_desired = request.metadata.recursion_desired;
    if request.queries.len() == 1 {
        response.queries = request.queries.clone();
    }
    if request.edns.is_some() {
        let mut edns = Edns::new();
        edns.set_max_payload(4096);
        response.edns = Some(edns);
    }
    if request.metadata.message_type != MessageType::Query {
        return None;
    }
    if request.metadata.op_code != OpCode::Query {
        response.metadata.response_code = ResponseCode::NotImp;
    } else if request.queries.len() != 1 {
        response.metadata.response_code = ResponseCode::FormErr;
    } else if request.queries[0].query_class != DNSClass::IN
        || request.signature.is_some()
        || matches!(
            request.queries[0].query_type,
            RecordType::AXFR | RecordType::IXFR
        )
    {
        response.metadata.response_code = ResponseCode::Refused;
    } else if request.version() != 0 {
        response.metadata.response_code = ResponseCode::BADVERS;
    } else {
        #[cfg(feature = "route53")]
        let result =
            crate::route53::dns::lookup(tcp, db, account, vpc, private_zones, &request, &mut response);
        #[cfg(not(feature = "route53"))]
        let result: Result<(), crate::Error> = {
            let _ = (db, account, vpc, private_zones);
            response.metadata.response_code = ResponseCode::Refused;
            Ok(())
        };
        #[cfg(feature = "ec2")]
        let result = result.and_then(|()| {
            if response.metadata.response_code == ResponseCode::Refused
                && let Some(answer) = crate::ec2_dns::lookup(db, account, vpc, &request)?
            {
                response = answer;
            }
            Ok(())
        });
        if let Err(error) = result {
            tracing::debug!(%error,"DNS lookup failed");
            response.answers.clear();
            response.authorities.clear();
            response.metadata.authoritative = false;
            response.metadata.response_code = ResponseCode::ServFail;
        }
    }
    let limit = if tcp {
        65535
    } else {
        request.max_payload().clamp(512, 4096) as usize
    };
    if let Ok(bytes) = response.to_vec()
        && bytes.len() <= limit
    {
        return Some(bytes);
    }
    response.answers.clear();
    response.authorities.clear();
    response.additionals.clear();
    if tcp {
        response.metadata.response_code = ResponseCode::ServFail;
    } else {
        response.metadata.truncation = true;
    }
    response.to_vec().ok()
}

#[cfg(all(test, feature = "ec2", not(feature = "discovery")))]
mod tests {
    use super::*;
    use hickory_proto::{op::Query, rr::Name};

    #[tokio::test]
    async fn removing_discovery_preserves_remote_zone_ownership() {
        let directory = std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("dns-without-discovery-{}", uuid::Uuid::new_v4()));
        let store = Store::open(&directory.join("state.sqlite")).unwrap();
        store.lock().unwrap().execute_batch("CREATE TABLE dns_route53_bindings(account TEXT,region TEXT,vpc TEXT,PRIMARY KEY(account,region,vpc));
            INSERT INTO dns_route53_bindings VALUES('000000000000','us-east-1','vpc-00000000000000001');").unwrap();
        let mut request = Message::new(42, MessageType::Query, OpCode::Query);
        request.queries.push(Query::query(
            Name::from_ascii("localhost.").unwrap(),
            RecordType::A,
        ));
        let bytes = resolve(
            &store,
            "000000000000",
            &("us-east-1".into(), "vpc-00000000000000001".into()),
            true,
            &request.to_vec().unwrap(),
            false,
        )
        .await
        .unwrap();
        let reply = Message::from_vec(&bytes).unwrap();
        assert_eq!(reply.metadata.response_code, ResponseCode::ServFail);
        assert!(reply.answers.is_empty());
        drop(store);
        std::fs::remove_dir_all(directory).unwrap();
    }
}
