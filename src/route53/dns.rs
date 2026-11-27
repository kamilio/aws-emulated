//! Authoritative UDP and TCP DNS over the same persisted Route 53 records.
use super::*;
mod resolver;
use hickory_proto::{
    op::{Edns, Message, MessageType, OpCode, ResponseCode},
    rr::{DNSClass, Record, rdata::A},
};
pub use resolver::resolve;
use std::{net::SocketAddr, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, UdpSocket},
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
/// Bind authoritative DNS for one account; no recursive upstream requests are made.
pub async fn bind(
    store: Arc<Store>,
    address: SocketAddr,
    account: String,
) -> Result<Server, Box<dyn std::error::Error>> {
    bind_scoped(store, address, account, None).await
}
pub(crate) async fn bind_scoped(
    store: Arc<Store>,
    address: SocketAddr,
    account: String,
    vpc: Option<(String, String)>,
) -> Result<Server, Box<dyn std::error::Error>> {
    let tcp = TcpListener::bind(address).await?;
    let address = tcp.local_addr()?;
    let udp = UdpSocket::bind(address).await?;
    let udp_store = store.clone();
    let udp_account = account.clone();
    let udp_vpc = vpc.clone();
    let udp_task = tokio::spawn(async move {
        let mut packet = vec![0; 65535];
        loop {
            let (length, peer) = match udp.recv_from(&mut packet).await {
                Ok(value) => value,
                Err(error) => {
                    tracing::error!(%error,"DNS receive failed");
                    break;
                }
            };
            if let Some(reply) = answer(
                &udp_store,
                &udp_account,
                udp_vpc.as_ref(),
                true,
                &packet[..length],
                false,
            ) {
                let _ = udp.send_to(&reply, peer).await;
            }
        }
    });
    let tcp_task = tokio::spawn(async move {
        let mut connections = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                _=connections.join_next(),if !connections.is_empty()=>{},
                accepted=tcp.accept()=>{
                    let (mut stream,_)=match accepted{Ok(value)=>value,Err(error)=>{tracing::error!(%error,"DNS accept failed");tokio::time::sleep(Duration::from_millis(100)).await;continue}};
                    let store=store.clone();let account=account.clone();let vpc=vpc.clone();
                    connections.spawn(async move{
                        loop{
                            let read=async{
                                let length=stream.read_u16().await?;let mut packet=vec![0;length as usize];stream.read_exact(&mut packet).await?;Ok::<_,std::io::Error>(packet)
                            };
                            let packet=match tokio::time::timeout(Duration::from_secs(30),read).await{Ok(Ok(packet))=>packet,_=>break};
                            let Some(reply)=answer(&store,&account,vpc.as_ref(),true,&packet,true)else{break};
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
fn wire_record(owner: &Name, value: &Value) -> Result<Vec<Record>, Error> {
    let kind = RecordType::from_str(required(value, "Type")?)
        .map_err(|_| Error::internal("Invalid stored DNS type"))?;
    let ttl = value["TTL"]
        .as_u64()
        .ok_or_else(|| Error::internal("Invalid stored DNS TTL"))? as u32;
    list(value, "ResourceRecords")
        .iter()
        .map(|v| {
            let data = RData::try_from_str(kind, required(v, "Value")?)
                .map_err(|_| Error::internal("Invalid stored DNS value"))?;
            Ok(Record::from_rdata(owner.clone(), ttl, data))
        })
        .collect()
}
pub(crate) fn visible_zones(
    db: &Connection,
    account: &str,
    vpc: Option<&(String, String)>,
) -> Result<Vec<(String, String, Value)>, Error> {
    let mut stmt = db.prepare("SELECT id,name,document FROM route53_zones WHERE account=?1 AND (?2 IS NULL OR json_extract(document,'$.Config.PrivateZone')=0 OR EXISTS(SELECT 1 FROM json_each(internal,'$.VPCs') WHERE json_extract(value,'$.VPCRegion')=?2 AND json_extract(value,'$.VPCId')=?3))")?;
    stmt.query_map(
        params![
            account,
            vpc.map(|v| v.0.as_str()),
            vpc.map(|v| v.1.as_str())
        ],
        |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        },
    )?
    .map(|row| {
        let (id, name, doc) = row?;
        Ok((id, name, serde_json::from_str(&doc)?))
    })
    .collect()
}
struct Resolver<'a> {
    db: &'a Connection,
    account: &'a str,
    vpc: Option<&'a (String, String)>,
    private_zones: bool,
}
impl Resolver<'_> {
    fn zone(
        &self,
        name: &str,
        forced: Option<&str>,
    ) -> Result<Option<(String, Vec<Value>)>, Error> {
        let mut zones = vec![];
        for (id, zone, doc) in visible_zones(self.db, self.account, self.vpc)? {
            if (self.private_zones || doc["Config"]["PrivateZone"] != true)
                && (name == zone || name.ends_with(&format!(".{zone}")))
                && forced.is_none_or(|f| f == id)
            {
                zones.push((id, zone, doc))
            }
        }
        zones.sort_by_key(|(_, name, doc)| {
            (
                std::cmp::Reverse(self.vpc.is_some() && doc["Config"]["PrivateZone"] == true),
                std::cmp::Reverse(name.len()),
                std::cmp::Reverse(doc["Config"]["PrivateZone"] == true),
            )
        });
        let Some((id, name, doc)) = zones.first() else {
            return Ok(None);
        };
        if zones.iter().skip(1).any(|(_, other, private)| {
            other == name && private["Config"]["PrivateZone"] == doc["Config"]["PrivateZone"]
        }) {
            return Err(Error::internal("DNS zone selection is ambiguous"));
        }
        let mut records = records(self.db, id)?;
        for (policy, group) in discovery_records(self.db, id)? {
            let group = group
                .as_array()
                .ok_or_else(|| Error::internal("Invalid Cloud Map DNS records"))?;
            let Some(first) = group.first() else {
                continue;
            };
            records.retain(|record| {
                record["Name"] != first["record"]["Name"]
                    || record["Type"] != first["record"]["Type"]
            });
            let healthy = group.iter().any(|v| v["health"] != "UNHEALTHY");
            let mut selected = group
                .iter()
                .filter(|v| !healthy || v["health"] != "UNHEALTHY")
                .collect::<Vec<_>>();
            selected.sort_by_cached_key(|_| uuid::Uuid::new_v4());
            selected.truncate(if policy == "MULTIVALUE" { 8 } else { 1 });
            records.extend(selected.into_iter().map(|v| v["record"].clone()));
        }
        Ok(Some((name.clone(), records)))
    }
    fn negative(&self, zone: &str, records: &[Value], response: &mut Message) -> Result<(), Error> {
        if let Some(soa) = records
            .iter()
            .find(|r| r["Name"] == zone && r["Type"] == "SOA")
        {
            for mut record in wire_record(
                &Name::from_ascii(zone).map_err(|_| Error::internal("Invalid zone name"))?,
                soa,
            )? {
                if let RData::SOA(soa) = &record.data {
                    record.ttl = record.ttl.min(soa.minimum)
                }
                response.authorities.push(record);
            }
        }
        Ok(())
    }
    fn alias(
        &self,
        owner: &Name,
        kind: RecordType,
        target: &Value,
        response: &mut Message,
        depth: u8,
    ) -> Result<(), Error> {
        let target_name = required(target, "DNSName")?;
        let zone = required(target, "HostedZoneId")?;
        let local: bool = self.db.query_row(
            "SELECT EXISTS(SELECT 1 FROM route53_zones WHERE account=?1 AND id=?2)",
            params![self.account, zone],
            |r| r.get(0),
        )?;
        if local {
            let start = response.answers.len();
            self.resolve(
                &Name::from_ascii(target_name)
                    .map_err(|_| Error::internal("Invalid alias target"))?,
                kind,
                Some(zone),
                response,
                depth + 1,
            )?;
            for record in &mut response.answers[start..] {
                record.name = owner.clone();
            }
            return Ok(());
        }
        let exists:bool=self.db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='elbv2_resources' AND type='table')",[],|r|r.get(0))?;
        if exists {
            let mut stmt = self.db.prepare(
                "SELECT document FROM elbv2_resources WHERE account=?1 AND kind='loadbalancer'",
            )?;
            let mut addresses = vec![];
            for row in stmt.query_map([self.account], |r| r.get::<_, String>(0))? {
                let lb: Value = serde_json::from_str(&row?)?;
                if lb["CanonicalHostedZoneId"] == zone
                    && dns_name(text(&lb, "DNSName"))?
                        == target_name
                            .strip_prefix("dualstack.")
                            .unwrap_or(target_name)
                    && let Ok(ip) = text(&lb, "DNSName").parse::<std::net::Ipv4Addr>()
                {
                    addresses.push(ip)
                }
            }
            if addresses.len() == 1 {
                if kind == RecordType::A {
                    response.answers.push(Record::from_rdata(
                        owner.clone(),
                        60,
                        RData::A(A(addresses[0])),
                    ))
                }
                return Ok(());
            }
        }
        Err(Error::internal("Unsupported or missing DNS alias target"))
    }
    fn resolve(
        &self,
        name: &Name,
        kind: RecordType,
        forced: Option<&str>,
        response: &mut Message,
        depth: u8,
    ) -> Result<(), Error> {
        if depth > 16 {
            return Err(Error::internal("DNS alias or CNAME chain exceeds 16 links"));
        }
        let query = name.to_lowercase().to_ascii();
        let Some((zone, records)) = self.zone(&query, forced)? else {
            if forced.is_some() {
                return Err(Error::internal("Missing alias target zone"));
            }
            if response.answers.is_empty() {
                response.metadata.response_code = ResponseCode::Refused;
                response.metadata.authoritative = false;
            }
            return Ok(());
        };
        response.metadata.authoritative = true;
        // An NS set below the apex delegates its subtree when no more-specific local zone exists.
        if let Some(delegation) = records
            .iter()
            .filter(|r| r["Type"] == "NS" && r["Name"] != zone)
            .filter(|r| {
                query == text(r, "Name") || query.ends_with(&format!(".{}", text(r, "Name")))
            })
            .max_by_key(|r| text(r, "Name").len())
        {
            response.metadata.authoritative = false;
            let nameservers = wire_record(
                &Name::from_ascii(text(delegation, "Name"))
                    .map_err(|_| Error::internal("Invalid delegation"))?,
                delegation,
            )?;
            for server in &nameservers {
                if let RData::NS(target) = &server.data {
                    let target_name = target.0.to_lowercase().to_ascii();
                    for glue in records.iter().filter(|r| {
                        r["Name"] == target_name
                            && ["A", "AAAA"].contains(&text(r, "Type"))
                            && r.get("AliasTarget").is_none()
                    }) {
                        response.additionals.extend(wire_record(&target.0, glue)?);
                    }
                }
            }
            response.authorities.extend(nameservers);
            return Ok(());
        }
        let exists = |owner: &str| {
            records.iter().any(|r| {
                text(r, "Name") == owner || text(r, "Name").ends_with(&format!(".{owner}"))
            })
        };
        let owner = if exists(&query) {
            query.clone()
        } else {
            let mut parent = query.as_str();
            loop {
                let Some((_, rest)) = parent.split_once('.') else {
                    break String::new();
                };
                parent = rest;
                if exists(parent) {
                    break format!("*.{parent}");
                }
                if parent.is_empty() {
                    break String::new();
                }
            }
        };
        let owned = records
            .iter()
            .filter(|r| r["Name"] == owner)
            .collect::<Vec<_>>();
        let selected = owned
            .iter()
            .filter(|r| kind == RecordType::ANY || text(r, "Type") == kind.to_string())
            .copied()
            .collect::<Vec<_>>();
        if !selected.is_empty() {
            for value in selected {
                if let Some(target) = value.get("AliasTarget") {
                    let kind = RecordType::from_str(required(value, "Type")?)
                        .map_err(|_| Error::internal("Invalid alias type"))?;
                    self.alias(name, kind, target, response, depth)?;
                } else {
                    let answers = wire_record(name, value)?;
                    for answer in &answers {
                        if let RData::SRV(srv) = &answer.data {
                            let target = srv.target.to_lowercase().to_ascii();
                            for glue in records.iter().filter(|r| {
                                r["Name"] == target
                                    && matches!(r["Type"].as_str(), Some("A" | "AAAA"))
                                    && r.get("AliasTarget").is_none()
                            }) {
                                response.additionals.extend(wire_record(&srv.target, glue)?);
                            }
                        }
                    }
                    response.answers.extend(answers)
                }
            }
            if response.answers.is_empty() {
                self.negative(&zone, &records, response)?
            }
            return Ok(());
        }
        if forced.is_some() {
            return Err(Error::internal("Alias target has no matching record type"));
        }
        if kind != RecordType::CNAME
            && let Some(cname) = owned.iter().find(|r| r["Type"] == "CNAME")
        {
            let cname = wire_record(name, cname)?;
            let target = match &cname[0].data {
                RData::CNAME(c) => c.0.clone(),
                _ => return Err(Error::internal("Invalid CNAME")),
            };
            response.answers.extend(cname);
            self.resolve(&target, kind, None, response, depth + 1)?;
            return Ok(());
        }
        if !exists(&query) && owned.is_empty() {
            response.metadata.response_code = ResponseCode::NXDomain;
        }
        self.negative(&zone, &records, response)
    }
}
fn answer(
    store: &Store,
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
        let result = (|| {
            let db = store.lock()?;
            let resolver = Resolver {
                db: &db,
                account,
                vpc,
                private_zones,
            };
            let query = &request.queries[0];
            resolver.resolve(&query.name, query.query_type, None, &mut response, 0)
        })();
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
