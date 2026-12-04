use super::{
    Peer,
    packet::{Fragments, Ip, Packet, Transport},
};
use crate::ec2::{list, load, peering};
use aws_mock::{Context, Error, Store};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    net::IpAddr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use uuid::Uuid;

#[derive(Clone, Copy, Eq, Hash, PartialEq)]
struct Key {
    local: Uuid,
    endpoints: [Option<Uuid>; 2],
    addresses: [IpAddr; 2],
    transport: Transport,
}
impl Key {
    fn packet(
        local: Uuid,
        endpoints: [Option<Uuid>; 2],
        packet: &Packet<'_>,
        egress: bool,
    ) -> Self {
        Self {
            local,
            endpoints: if egress {
                endpoints
            } else {
                [endpoints[1], endpoints[0]]
            },
            addresses: if egress {
                [packet.ip.source, packet.ip.destination]
            } else {
                [packet.ip.destination, packet.ip.source]
            },
            transport: if egress {
                packet.transport
            } else {
                packet.transport.reverse()
            },
        }
    }
}
#[derive(Clone, Copy, Eq, Hash, PartialEq)]
struct FragmentKey {
    source: Uuid,
    target: Uuid,
    endpoints: [Option<Uuid>; 2],
    addresses: [IpAddr; 2],
    protocol: u8,
    id: u32,
}
struct Flow {
    tracked: bool,
    first_egress: bool,
    expires: Instant,
    syn: Option<(bool, u32)>,
    established: bool,
    closing: bool,
    udp: [u8; 2],
}
struct State {
    active: HashSet<Uuid>,
    flows: HashMap<Key, Flow>,
    backend: HashMap<Key, (String, Instant)>,
    host: HashMap<Key, (Option<String>, u32, bool, Instant)>,
    fragments: HashMap<FragmentKey, Fragments>,
    swept: Instant,
}
impl State {
    fn new() -> Self {
        Self {
            active: HashSet::new(),
            flows: HashMap::new(),
            backend: HashMap::new(),
            host: HashMap::new(),
            fragments: HashMap::new(),
            swept: Instant::now(),
        }
    }
    fn sweep(&mut self, now: Instant) {
        if now.saturating_duration_since(self.swept) >= Duration::from_secs(1) {
            self.flows.retain(|_, flow| flow.expires > now);
            self.backend.retain(|_, (_, expires)| *expires > now);
            self.host.retain(|_, (_, _, _, expires)| *expires > now);
            self.fragments.retain(|_, parts| parts.expires > now);
            self.swept = now;
        }
    }
    fn admit(
        &mut self,
        peers: [&Peer; 2],
        egress: bool,
        packet: &Packet<'_>,
        live: &Live,
        index: usize,
        now: Instant,
    ) -> bool {
        let key = Key::packet(peers[index].connection, live.endpoints, packet, egress);
        if let Some(quoted) = packet.quoted() {
            let related = Key {
                transport: if egress { quoted.reverse() } else { quoted },
                ..key
            };
            if self
                .flows
                .get(&related)
                .is_some_and(|flow| flow.tracked && flow.expires > now)
            {
                return true;
            }
        }
        let mut flow = self.flows.remove(&key).filter(|flow| flow.expires > now);
        let syn = packet.transport.protocol == 6 && packet.tcp_flags & 0x12 == 2;
        if syn
            && flow
                .as_ref()
                .is_some_and(|flow| flow.syn != Some((egress, packet.sequence)))
        {
            flow = None;
        }
        if !flow.as_ref().is_some_and(|flow| flow.tracked) && !live.sg(index, egress, packet) {
            if let Some(flow) = flow {
                self.flows.insert(key, flow);
            }
            return false;
        }
        if !packet.trackable() {
            return true;
        }
        if flow.is_none() && self.flows.len() >= 131072 {
            return false;
        }
        let mut flow = flow.unwrap_or(Flow {
            tracked: false,
            first_egress: egress,
            expires: now,
            syn: if syn {
                Some((egress, packet.sequence))
            } else {
                None
            },
            established: false,
            closing: false,
            udp: [0, 0],
        });
        if !flow.tracked && flow.first_egress == egress {
            flow.tracked = !live.untracked(index, egress, packet);
        }
        let seconds = match packet.transport.protocol {
            6 => {
                if packet.tcp_flags & 4 != 0 {
                    return true;
                }
                flow.established |= packet.tcp_flags & 0x12 == 0x10;
                flow.closing |= packet.tcp_flags & 1 != 0;
                if flow.closing || !flow.established {
                    120
                } else {
                    live.tracking[index]["tcpEstablishedTimeout"]
                        .as_u64()
                        .unwrap_or(432000)
                }
            }
            17 => {
                let direction = usize::from(egress);
                flow.udp[direction] = flow.udp[direction].saturating_add(1).min(2);
                if flow.udp == [2, 2] {
                    live.tracking[index]["udpStreamTimeout"]
                        .as_u64()
                        .unwrap_or(180)
                } else {
                    live.tracking[index]["udpTimeout"].as_u64().unwrap_or(30)
                }
            }
            1 | 58 => 30,
            _ => 600,
        };
        flow.expires = now + Duration::from_secs(seconds);
        self.flows.insert(key, flow);
        true
    }
}

pub(super) struct Policy {
    pub(super) store: Arc<Store>,
    state: Mutex<State>,
    pub(super) flow_logs: Arc<super::super::flow_logs::Recorder>,
}
impl Policy {
    pub fn new(store: Arc<Store>) -> Self {
        Self {
            store,
            state: Mutex::new(State::new()),
            flow_logs: Arc::default(),
        }
    }
    pub fn add(&self, connection: Uuid) {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .active
            .insert(connection);
    }
    pub fn remove(&self, connection: Uuid) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.active.remove(&connection);
        state
            .flows
            .retain(|key, _| key.local != connection && !key.endpoints.contains(&Some(connection)));
        state
            .backend
            .retain(|key, _| key.local != connection && !key.endpoints.contains(&Some(connection)));
        state.host.retain(|key, _| key.local != connection);
        state.fragments.retain(|key, _| {
            key.source != connection
                && key.target != connection
                && !key.endpoints.contains(&Some(connection))
        });
    }
    pub fn invalidate_address(&self, connection: Uuid, address: IpAddr) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let affected = |key: &Key| {
            (key.local == connection || key.endpoints.contains(&Some(connection)))
                && key.addresses.contains(&address)
        };
        state.flows.retain(|key, _| !affected(key));
        state.backend.retain(|key, _| !affected(key));
        state.host.retain(|key, _| !affected(key));
        state.fragments.retain(|key, _| {
            !(key.addresses.contains(&address)
                && (key.source == connection
                    || key.target == connection
                    || key.endpoints.contains(&Some(connection))))
        });
    }
    // Address assignment changes do not require replacing the guest's NIC or link.
    pub fn addresses(&self, peers: &[Peer]) -> Result<Vec<Peer>, Error> {
        let db = self.store.lock()?;
        let mut result = Vec::new();
        for peer in peers {
            let ctx = Context {
                account: peer.scope.0.clone(),
                region: peer.scope.1.clone(),
                endpoint: String::new(),
                access_key: String::new(),
                identity: None,
            };
            let interface = match load(&db, &ctx, "network-interface", &peer.interface) {
                Ok(interface) => interface,
                Err(error) if error.code == "InvalidNetworkInterfaceID.NotFound" => continue,
                Err(error) => return Err(error),
            };
            for address in assigned(&interface, peer) {
                result.push(Peer {
                    address,
                    ..peer.clone()
                });
            }
        }
        Ok(result)
    }
    pub fn host_address_allowed(
        &self,
        peer: &Peer,
        ip: &Ip<'_>,
        egress: bool,
    ) -> Result<bool, Error> {
        let ctx = Context {
            account: peer.scope.0.clone(),
            region: peer.scope.1.clone(),
            endpoint: String::new(),
            access_key: String::new(),
            identity: None,
        };
        let db = self.store.lock()?;
        let interface = load(&db, &ctx, "network-interface", &peer.interface)?;
        let local = if egress { ip.source } else { ip.destination };
        if !assigned(&interface, peer).contains(&local) {
            return Ok(interface["sourceDestCheck"] == false);
        }
        if ip.protocol != 6 || ip.offset != 0 {
            return Ok(true);
        }
        let Some(transport) =
            Transport::parse(ip.protocol, ip.body).filter(|_| ip.body.len() >= 20)
        else {
            return Ok(false);
        };
        let local_ip = local.to_string();
        let binding = if local == peer.address {
            // Primary host forwards also serve private guests for other local
            // services. Their runtime listener address is the binding identity.
            interface["attachment"]["instanceId"]
                .as_str()
                .map(|id| aws_mock::ec2_catalog::instance_attributes(&db, &ctx, id))
                .transpose()?
                .and_then(|attrs| {
                    attrs["localAddress"].as_str().map(|address| {
                        json!([address, interface["association"]["associationId"]]).to_string()
                    })
                })
        } else {
            interface["privateIpAddressesSet"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|address| address["privateIpAddress"].as_str() == Some(local_ip.as_str()))
                .and_then(|address| address["association"]["associationId"].as_str())
                .map(str::to_owned)
        };
        let key = Key {
            local: peer.connection,
            endpoints: [Some(peer.connection), None],
            addresses: if egress {
                [ip.source, ip.destination]
            } else {
                [ip.destination, ip.source]
            },
            transport: if egress {
                transport
            } else {
                transport.reverse()
            },
        };
        let now = Instant::now();
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.sweep(now);
        if !state.active.contains(&peer.connection) {
            return Ok(false);
        }
        let sequence = u32::from_be_bytes(ip.body[4..8].try_into().expect("TCP sequence"));
        if ip.body[13] & 0x12 == 0x02
            && state
                .host
                .get(&key)
                .is_none_or(|(_, initial, _, _)| *initial != sequence)
        {
            // Guest-originated AWS/metadata connections do not need a public IP.
            // Host forwards retain the exact EIP association that admitted SYN.
            if (!egress && binding.is_none())
                || (!state.host.contains_key(&key) && state.host.len() >= 131072)
            {
                return Ok(false);
            }
            state.host.insert(
                key,
                (
                    if egress { None } else { binding.clone() },
                    sequence,
                    false,
                    now,
                ),
            );
        }
        let Some((original, _, closing, expires)) = state.host.get_mut(&key) else {
            return Ok(false);
        };
        if original.is_some() && *original != binding {
            return Ok(false);
        }
        *closing |= ip.body[13] & 0x05 != 0;
        *expires = now + Duration::from_secs(if *closing { 60 } else { 432000 });
        Ok(true)
    }
    pub fn target(
        &self,
        source: &Peer,
        peers: &[Peer],
        destination: IpAddr,
    ) -> Result<Option<Peer>, Error> {
        let direct = peers
            .iter()
            .find(|peer| peer.scope == source.scope && peer.address == destination);
        // AWS does not route traffic within a subnet through an appliance.
        if direct.is_some_and(|peer| peer.subnet == source.subnet) {
            return Ok(direct.cloned());
        }
        let ctx = Context {
            account: source.scope.0.clone(),
            region: source.scope.1.clone(),
            endpoint: String::new(),
            access_key: String::new(),
            identity: None,
        };
        let db = self.store.lock()?;
        let route = route(&db, &ctx, &source.scope.2, &source.subnet, destination)?;
        let target = match route.as_ref() {
            Some(route) if route["state"] != "blackhole" && route["gatewayId"] == "local" => direct,
            Some(route)
                if route["state"] != "blackhole" && route["vpcPeeringConnectionId"].is_string() =>
            {
                let connection = load(
                    &db,
                    &ctx,
                    "vpc-peering-connection",
                    route["vpcPeeringConnectionId"]
                        .as_str()
                        .expect("peering ID"),
                )?;
                let remote = peering::remote(&ctx, &connection, &source.scope.2)?;
                peers.iter().find(|peer| {
                    connection["status"]["code"] == "active"
                        && peer.address == destination
                        && remote["ownerId"] == peer.scope.0
                        && remote["region"] == peer.scope.1
                        && remote["vpcId"] == peer.scope.2
                })
            }
            Some(route) if route["state"] != "blackhole" => peers.iter().find(|peer| {
                peer.scope == source.scope && route["networkInterfaceId"] == peer.interface
            }),
            _ => None,
        };
        Ok(target
            .filter(|peer| peer.connection != source.connection)
            .cloned())
    }
    fn external_route(
        &self,
        source: &Peer,
        packet: &Packet<'_>,
        egress: bool,
        previous: Option<&str>,
    ) -> Result<Option<String>, Error> {
        let ctx = Context {
            account: source.scope.0.clone(),
            region: source.scope.1.clone(),
            endpoint: String::new(),
            access_key: String::new(),
            identity: None,
        };
        let db = self.store.lock()?;
        let remote = if egress {
            packet.ip.destination
        } else {
            packet.ip.source
        };
        let gateways = list(&db, &ctx, "internet-gateway")?;
        let attached = |gateway: &&Value| {
            gateway["attachmentSet"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|a| a["vpcId"] == source.scope.2)
        };
        let internet = |selected: &Value| {
            selected["state"] != "blackhole"
                && gateways
                    .iter()
                    .filter(attached)
                    .any(|gateway| gateway["internetGatewayId"] == selected["gatewayId"])
        };
        let id = if egress {
            let Some(selected) = route(&db, &ctx, &source.scope.2, &source.subnet, remote)? else {
                return Ok(None);
            };
            if selected["state"] == "blackhole" {
                return Ok(None);
            }
            selected["natGatewayId"]
                .as_str()
                .or_else(|| selected["gatewayId"].as_str())
                .unwrap_or_default()
                .to_owned()
        } else if let Some(previous) = previous {
            previous.to_owned()
        } else {
            // The backend only supplies return traffic here. Locally published
            // ports and virtual host services are handled before this path.
            return Ok(None);
        };
        if remote.is_ipv6() {
            return Ok(None);
        }
        if internet(&json!({"gatewayId":id})) {
            // Internet-gateway translation belongs to this exact private IP.
            let local = if egress {
                packet.ip.source
            } else {
                packet.ip.destination
            };
            let interface = load(&db, &ctx, "network-interface", &source.interface)?;
            let local_ip = local.to_string();
            let associated = interface["privateIpAddressesSet"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|ip| {
                    ip["privateIpAddress"].as_str() == Some(local_ip.as_str())
                        && ip["association"]["publicIp"].is_string()
                })
                || (local == source.address && interface["association"]["publicIp"].is_string());
            return Ok(associated.then_some(id));
        }
        let nat = list(&db, &ctx, "natgateway")?
            .into_iter()
            .find(|nat| nat["natGatewayId"] == id);
        let Some(nat) = nat.filter(|nat| {
            nat["vpcId"] == source.scope.2
                && nat["state"] == "available"
                && nat["connectivityType"] == "public"
        }) else {
            return Ok(None);
        };
        let Some(subnet) = nat["subnetId"].as_str() else {
            return Ok(None);
        };
        if egress {
            if !route(&db, &ctx, &source.scope.2, subnet, remote)?
                .as_ref()
                .is_some_and(internet)
            {
                return Ok(None);
            }
        } else {
            // De-NAT return traffic follows the NAT subnet's route to the guest.
            // Private NAT/appliance return paths are not delegated to the backend.
            if !gateways.iter().any(|gateway| attached(&gateway))
                || !route(&db, &ctx, &source.scope.2, subnet, packet.ip.destination)?
                    .is_some_and(|r| r["state"] != "blackhole" && r["gatewayId"] == "local")
            {
                return Ok(None);
            }
        }
        let rows = list(&db, &ctx, "network-acl")?;
        let nat_acl = rows.iter().find(|acl| {
            acl["vpcId"] == source.scope.2
                && acl["associationSet"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|a| a["subnetId"] == subnet)
        });
        // NAT ACLs use the original guest ports in this userspace backend.
        Ok((acl(nat_acl, false, packet.ip.source, packet)
            && acl(nat_acl, true, packet.ip.destination, packet))
        .then_some(id))
    }
    pub fn frames(
        &self,
        source: &Peer,
        target: Option<&Peer>,
        egress: bool,
        frame: &[u8],
        peers: &[Peer],
    ) -> Vec<Vec<u8>> {
        let now = Instant::now();
        let Some(ip) = Ip::parse(frame) else {
            return vec![];
        };
        let endpoints = [ip.source, ip.destination].map(|address| {
            peers
                .iter()
                .find(|peer| peer.address == address)
                .map(|peer| peer.connection)
        });
        let active = |state: &State| {
            [Some(source.connection), target.map(|peer| peer.connection)]
                .into_iter()
                .chain(endpoints)
                .flatten()
                .all(|connection| state.active.contains(&connection))
        };
        let (assembled, frames) = if ip.fragmented() && ip.offset == 0 && !ip.more {
            // Atomic IPv6 fragments do not share reassembly state with ordinary fragments.
            let Ok(Some(complete)) = Fragments::new(now).insert(frame) else {
                return vec![];
            };
            (complete.packet, complete.frames)
        } else if ip.fragmented() {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !active(&state) {
                return vec![];
            }
            state.sweep(now);
            let key = FragmentKey {
                source: source.connection,
                target: target.unwrap_or(source).connection,
                endpoints,
                addresses: [ip.source, ip.destination],
                protocol: ip.protocol,
                id: ip.id,
            };
            if state.fragments.len() >= 256 && !state.fragments.contains_key(&key) {
                return vec![];
            }
            match state
                .fragments
                .entry(key)
                .or_insert_with(|| Fragments::new(now))
                .insert(frame)
            {
                Ok(Some(complete)) => {
                    state.fragments.remove(&key);
                    (complete.packet, complete.frames)
                }
                Ok(None) => return vec![],
                // Retain rejected datagram IDs until expiry; later fragments cannot revive an overlap.
                Err(()) => return vec![],
            }
        } else {
            (
                frame[..14 + ip.header.len() + ip.body.len()].to_vec(),
                vec![],
            )
        };
        let Some(packet) = Packet::parse(&assembled) else {
            return vec![];
        };
        // Never hold the packet-state lock while reading SQLite. Instance image
        // capture can drop a network link while holding the EC2 transaction.
        let live = match Live::load(&self.store, source, target, endpoints) {
            Ok(live) => live,
            Err(error) => {
                tracing::error!(%error,"Cannot read EC2 packet policy");
                return vec![];
            }
        };
        // Peering cannot transit a third VPC or carry traffic to its gateways.
        if target.is_some_and(|target| {
            target.scope != source.scope
                && ((if packet.ip.source.is_ipv4() {
                    !source.range.contains(&packet.ip.source)
                } else {
                    !peers
                        .iter()
                        .any(|peer| peer.scope == source.scope && peer.address == packet.ip.source)
                }) || packet.ip.destination != target.address)
        }) {
            return vec![];
        }
        if (live.checks[0]
            && if egress {
                !live.addresses[0].contains(&packet.ip.source)
            } else {
                !live.addresses[0].contains(&packet.ip.destination)
            })
            || target.is_some_and(|_| {
                live.checks[1] && !live.addresses[1].contains(&packet.ip.destination)
            })
        {
            return vec![];
        }
        let key = Key::packet(source.connection, endpoints, &packet, egress);
        let external_path = if target.is_none() {
            let previous = if egress {
                None
            } else {
                let state = self
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let related = packet.quoted().map(|transport| Key { transport, ..key });
                state
                    .backend
                    .get(&key)
                    .or_else(|| related.and_then(|key| state.backend.get(&key)))
                    .filter(|(_, expires)| *expires > now)
                    .map(|(id, _)| id.clone())
            };
            match self.external_route(source, &packet, egress, previous.as_deref()) {
                Ok(path) => path,
                Err(error) => {
                    tracing::error!(%error, "Cannot read EC2 external route");
                    None
                }
            }
        } else {
            None
        };
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // A peer cloned before link teardown must not recreate the old state.
        if !active(&state) {
            return vec![];
        }
        state.sweep(now);
        // Each ENI observes only packets that reach it. An outgoing packet can
        // be tracked at its source even when an ACL or destination group drops it.
        let allowed = if let Some(target) = target {
            state.admit([source, target], true, &packet, &live, 0, now)
                && live.acls(&packet)
                && state.admit([source, target], false, &packet, &live, 1, now)
        } else {
            let remote = if egress {
                packet.ip.destination
            } else {
                packet.ip.source
            };
            // An incoming ACL drop must not create security-group tracking state.
            if egress {
                state.admit([source, source], true, &packet, &live, 0, now)
                    && external_path.is_some()
                    && acl(live.acl[0].as_ref(), true, remote, &packet)
            } else {
                external_path.is_some()
                    && acl(live.acl[0].as_ref(), false, remote, &packet)
                    && state.admit([source, source], false, &packet, &live, 0, now)
            }
        };
        if self.flow_logs.enabled() {
            for (peer, direction) in std::iter::once((source, egress)).chain(target.map(|p| (p, false))) {
                self.flow_logs.record(super::super::flow_logs::Flow {
                    account: peer.scope.0.clone(), region: peer.scope.1.clone(),
                    vpc: peer.scope.2.clone(), subnet: peer.subnet.clone(), interface: peer.interface.clone(),
                    source: packet.ip.source, destination: packet.ip.destination,
                    source_port: packet.transport.source_port, destination_port: packet.transport.destination_port,
                    protocol: packet.ip.protocol, accepted: allowed, egress: direction,
                }, (packet.ip.header.len() + packet.ip.body.len()) as u64, frames.len().max(1) as u64);
            }
        }
        if !allowed {
            return vec![];
        }
        if let Some(id) = external_path {
            if state.backend.len() >= 131072 && !state.backend.contains_key(&key) {
                return vec![];
            }
            let seconds = if id.starts_with("nat-") { 350 } else { 432000 };
            state
                .backend
                .insert(key, (id, now + Duration::from_secs(seconds)));
        }
        if frames.is_empty() {
            vec![assembled]
        } else {
            frames
        }
    }
}

fn route(
    db: &rusqlite::Connection,
    ctx: &Context,
    vpc: &str,
    subnet: &str,
    destination: IpAddr,
) -> Result<Option<Value>, Error> {
    let tables = list(db, ctx, "route-table")?
        .into_iter()
        .filter(|table| table["vpcId"] == vpc)
        .collect::<Vec<_>>();
    let associated = |table: &Value, main: bool| {
        table["associationSet"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|association| {
                if main {
                    association["main"] == true
                } else {
                    association["subnetId"] == subnet
                }
            })
    };
    let table = tables
        .iter()
        .find(|table| associated(table, false))
        .or_else(|| tables.iter().find(|table| associated(table, true)));
    let mut selected = None;
    let mut priority = None;
    for route in table
        .into_iter()
        .flat_map(|table| table["routeSet"].as_array().into_iter().flatten())
    {
        let explicit = route[if destination.is_ipv6() {
            "destinationIpv6CidrBlock"
        } else {
            "destinationCidrBlock"
        }]
        .as_str();
        let prefix = route["destinationPrefixListId"]
            .as_str()
            .unwrap_or_default();
        let cidrs = if let Some(cidr) = explicit {
            vec![Value::String(cidr.to_owned())]
        } else if !prefix.is_empty() {
            super::super::prefix_lists::cidrs(db, ctx, prefix)?
        } else {
            continue;
        };
        for cidr in cidrs {
            let Some(network) = cidr
                .as_str()
                .and_then(|cidr| cidr.parse::<ipnet::IpNet>().ok())
            else {
                continue;
            };
            // Equal-length explicit routes win; prefix IDs keep overlapping list choices stable.
            let candidate = (network.prefix_len(), explicit.is_some(), prefix);
            if network.contains(&destination)
                && priority.is_none_or(|previous| candidate > previous)
            {
                priority = Some(candidate);
                selected = Some(route.clone());
            }
        }
    }
    if let Some(route) = &mut selected
        && route["instanceId"].is_string()
    {
        route["state"] = json!(if crate::ec2::instance_route_active(db, ctx, route)? {
            "active"
        } else {
            "blackhole"
        });
    }
    Ok(selected)
}

fn assigned(interface: &Value, peer: &Peer) -> Vec<IpAddr> {
    let mut addresses = interface["privateIpAddressesSet"]
        .as_array()
        .map(|addresses| {
            addresses
                .iter()
                .filter_map(|entry| entry["privateIpAddress"].as_str()?.parse().ok())
                .collect()
        })
        .unwrap_or_else(|| vec![peer.address]);
    addresses.extend(
        interface["ipv6AddressesSet"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|entry| entry["ipv6Address"].as_str()?.parse::<IpAddr>().ok()),
    );
    addresses
}

struct Live {
    rules: [Vec<Value>; 2],
    groups: [Vec<String>; 2],
    acl: [Option<Value>; 2],
    same_subnet: bool,
    addresses: [Vec<IpAddr>; 2],
    checks: [bool; 2],
    tracking: [Value; 2],
    endpoints: [Option<Uuid>; 2],
    prefixes: [Vec<Value>; 2],
    scopes: [(String, String, String); 2],
}
impl Live {
    fn load(
        store: &Store,
        source: &Peer,
        target: Option<&Peer>,
        endpoints: [Option<Uuid>; 2],
    ) -> Result<Self, Error> {
        let db = store.lock()?;
        let mut groups = [vec![], vec![]];
        let mut addresses = [vec![], vec![]];
        let mut checks = [true; 2];
        let mut tracking = [Value::Null, Value::Null];
        let mut rules = [vec![], vec![]];
        let mut prefixes = [vec![], vec![]];
        let mut acl = [None, None];
        let same_subnet = target
            .is_some_and(|target| source.scope == target.scope && source.subnet == target.subnet);
        for (index, peer) in std::iter::once(source).chain(target).enumerate() {
            let ctx = Context {
                account: peer.scope.0.clone(),
                region: peer.scope.1.clone(),
                endpoint: String::new(),
                access_key: String::new(),
                identity: None,
            };
            let interface = load(&db, &ctx, "network-interface", &peer.interface)?;
            addresses[index] = assigned(&interface, peer);
            checks[index] = interface["sourceDestCheck"] != false;
            tracking[index] = interface["connectionTrackingConfiguration"].clone();
            groups[index] = interface["groupSet"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|group| group["groupId"].as_str().map(str::to_owned))
                .collect();
            // Equality lookups use ec2_rules_by_group; an IN subquery can scan all scoped rules.
            let mut statement = db.prepare(
                "SELECT document FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='security-group-rule'
                 AND json_extract(document,'$.groupId')=?3 ORDER BY id",
            )?;
            for group in &groups[index] {
                let rows = statement.query_map(
                    rusqlite::params![ctx.account, ctx.region, group],
                    |row| row.get::<_, String>(0),
                )?;
                for row in rows {
                    let mut rule = serde_json::from_str(&row?)?;
                    aws_mock::ec2_catalog::normalize_security_group_rule(&mut rule);
                    rules[index].push(rule);
                }
            }
            for rule in &mut rules[index] {
                if rule["referencedGroupInfo"].is_object()
                    && !peering::refresh_reference(
                        &db,
                        &ctx,
                        &peer.scope.2,
                        &mut rule["referencedGroupInfo"],
                    )?
                {
                    rule["referencedGroupInfo"] = Value::Null;
                }
            }
            if rules[index]
                .iter()
                .any(|rule| rule.get("prefixListId").is_some())
            {
                let ids = rules[index]
                    .iter()
                    .filter_map(|rule| rule["prefixListId"].as_str())
                    .collect::<std::collections::BTreeSet<_>>();
                for id in ids {
                    prefixes[index].push(json!({"prefixListId":id,"cidrSet":super::super::prefix_lists::cidrs(&db, &ctx, id)?}));
                }
            }
            if !same_subnet {
                acl[index] = list(&db, &ctx, "network-acl")?.into_iter().find(|acl| {
                    acl["vpcId"] == peer.scope.2
                        && acl["associationSet"]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .any(|association| association["subnetId"] == peer.subnet)
                });
            }
        }
        Ok(Self {
            rules,
            groups,
            acl,
            same_subnet,
            addresses,
            checks,
            tracking,
            endpoints,
            prefixes,
            scopes: [source.scope.clone(), target.unwrap_or(source).scope.clone()],
        })
    }
    fn sg(&self, index: usize, egress: bool, packet: &Packet<'_>) -> bool {
        let address = if egress {
            packet.ip.destination
        } else {
            packet.ip.source
        };
        self.rules[index].iter().any(|rule| {
            self.groups[index].iter().any(|id| rule["groupId"] == *id)
                && rule["isEgress"] == egress
                && transport_rule(rule, "ipProtocol", packet)
                && ((contains(&rule["cidrIpv4"], address) || contains(&rule["cidrIpv6"], address))
                    || (self.addresses[0].contains(&packet.ip.source)
                        && self.addresses[1].contains(&packet.ip.destination)
                        && self.scopes[0].1 == self.scopes[1].1
                        && (self.scopes[0] == self.scopes[1]
                            || rule["referencedGroupInfo"]["peeringStatus"] == "active")
                        && rule["referencedGroupInfo"].is_object()
                        && rule["referencedGroupInfo"]["userId"]
                            .as_str()
                            .is_none_or(|id| id == self.scopes[1 - index].0)
                        && rule["referencedGroupInfo"]["vpcId"]
                            .as_str()
                            .is_none_or(|id| id == self.scopes[1 - index].2)
                        && self.groups[1 - index]
                            .iter()
                            .any(|id| rule["referencedGroupInfo"]["groupId"] == *id))
                    || self.prefixes[index].iter().any(|prefix| {
                        prefix["prefixListId"] == rule["prefixListId"]
                            && prefix["cidrSet"]
                                .as_array()
                                .into_iter()
                                .flatten()
                                .any(|cidr| contains(cidr, address))
                    }))
        })
    }
    fn untracked(&self, index: usize, egress: bool, packet: &Packet<'_>) -> bool {
        if !matches!(packet.transport.protocol, 6 | 17) {
            return false;
        }
        let world = |direction, all_ports| {
            self.rules[index].iter().any(|rule| {
                self.groups[index].iter().any(|id| rule["groupId"] == *id)
                    && rule["isEgress"] == direction
                    && rule[if packet.ip.source.is_ipv6() {
                        "cidrIpv6"
                    } else {
                        "cidrIpv4"
                    }]
                    .as_str()
                    .and_then(|value| value.parse::<ipnet::IpNet>().ok())
                    .is_some_and(|range| range.prefix_len() == 0)
                    && protocol(&rule["ipProtocol"])
                        .is_some_and(|kind| kind == -1 || kind == packet.transport.protocol as i16)
                    && (protocol(&rule["ipProtocol"]) == Some(-1)
                        || if all_ports {
                            rule["fromPort"] == 0 && rule["toPort"] == 65535
                        } else {
                            ports(
                                &rule["fromPort"],
                                &rule["toPort"],
                                packet.transport.destination_port,
                            )
                        })
            })
        };
        world(egress, false) && world(!egress, true)
    }
    fn acls(&self, packet: &Packet<'_>) -> bool {
        self.same_subnet
            || (acl(self.acl[0].as_ref(), true, packet.ip.destination, packet)
                && acl(self.acl[1].as_ref(), false, packet.ip.source, packet))
    }
}
fn contains(value: &Value, address: IpAddr) -> bool {
    value
        .as_str()
        .and_then(|value| value.parse::<ipnet::IpNet>().ok())
        .is_some_and(|range| range.contains(&address))
}
fn protocol(value: &Value) -> Option<i16> {
    value
        .as_str()
        .and_then(aws_mock::ec2_catalog::security_group_protocol)
}
fn ports(from: &Value, to: &Value, port: u16) -> bool {
    matches!((from.as_u64(),to.as_u64()),(Some(from),Some(to)) if from <= port as u64 && port as u64 <= to)
}
fn transport_rule(rule: &Value, field: &str, packet: &Packet<'_>) -> bool {
    let Some(kind) = protocol(&rule[field]) else {
        return false;
    };
    if kind == -1 {
        return true;
    }
    if kind != packet.transport.protocol as i16 {
        return false;
    }
    match kind {
        6 | 17 => {
            if field == "protocol" {
                ports(
                    &rule["portRange"]["from"],
                    &rule["portRange"]["to"],
                    packet.transport.destination_port,
                )
            } else {
                ports(
                    &rule["fromPort"],
                    &rule["toPort"],
                    packet.transport.destination_port,
                )
            }
        }
        1 | 58 => {
            let Some((kind, code)) = packet.icmp else {
                return false;
            };
            let (allowed_kind, allowed_code) = if field == "protocol" {
                (&rule["icmpTypeCode"]["type"], &rule["icmpTypeCode"]["code"])
            } else {
                (&rule["fromPort"], &rule["toPort"])
            };
            (allowed_kind == -1 || allowed_kind == kind)
                && (allowed_code == -1 || allowed_code == code)
        }
        _ => true,
    }
}
fn acl(acl: Option<&Value>, egress: bool, address: IpAddr, packet: &Packet<'_>) -> bool {
    let Some(acl) = acl else {
        return false;
    };
    acl["entrySet"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|rule| {
            rule["egress"] == egress
                && (contains(&rule["cidrBlock"], address)
                    || contains(&rule["ipv6CidrBlock"], address))
                && transport_rule(rule, "protocol", packet)
        })
        .min_by_key(|rule| rule["ruleNumber"].as_u64().unwrap_or(32767))
        .is_some_and(|rule| rule["ruleAction"] == "allow")
}

#[cfg(test)]
mod tests {
    use super::super::{
        packet::tests::{frame, udp},
        tests::peer,
    };
    use super::*;

    fn peers() -> [Peer; 2] {
        [
            peer("10.96.0.4", [2, 0, 0, 0, 0, 1]).0,
            peer("10.96.1.4", [2, 0, 0, 0, 0, 2]).0,
        ]
    }
    #[test]
    fn live_rules_select_current_groups_and_keep_scopes_and_normalization() {
        use super::super::tests::policy;
        let peers = peers();
        let (policy, root) = policy(&[&peers[0], &peers[1]]);
        let ctx = Context {
            account: peers[0].scope.0.clone(), region: peers[0].scope.1.clone(),
            endpoint: String::new(), access_key: String::new(), identity: None,
        };
        let mut rule = json!({"groupId":"sg-selected","ipProtocol":"17","fromPort":8081,"toPort":8081,"cidrIpv4":"10.96.0.17/24","isEgress":false});
        {
            let mut db = policy.store.lock().unwrap();
            let tx = db.transaction().unwrap();
            for n in 0..1_000 {
                crate::ec2::save(&tx, &ctx, "security-group-rule", &format!("unrelated-{n}"),
                    &json!({"groupId":format!("sg-unused-{n}"),"ipProtocol":"-1","cidrIpv4":"0.0.0.0/0","isEgress":false})).unwrap();
            }
            for other in [Context { account:"999999999999".into(), ..ctx.clone() }, Context { region:"us-west-2".into(), ..ctx.clone() }] {
                crate::ec2::save(&tx, &other, "security-group-rule", "foreign", &rule).unwrap();
            }
            crate::ec2::save(&tx, &ctx, "security-group-rule", "selected", &rule).unwrap();
            tx.commit().unwrap();
        }
        let assign = |groups: &[&str]| {
            let db = policy.store.lock().unwrap();
            let mut interface = load(&db, &ctx, "network-interface", &peers[1].interface).unwrap();
            interface["groupSet"] = json!(groups.iter().map(|id| json!({"groupId":id})).collect::<Vec<_>>());
            crate::ec2::save(&db, &ctx, "network-interface", &peers[1].interface, &interface).unwrap();
        };
        let current = || Live::load(&policy.store, &peers[0], Some(&peers[1]), [None, None]).unwrap();
        assert_eq!(current().rules[1].len(), 2);
        assign(&["sg-selected", "sg-all"]);
        assert_eq!(current().rules[1].len(), 3);
        assign(&["sg-selected"]);
        let live = current();
        assert_eq!(live.rules[1].len(), 1);
        assert_eq!(live.rules[1][0]["ipProtocol"], "udp");
        assert_eq!(live.rules[1][0]["cidrIpv4"], "10.96.0.0/24");
        let bytes = request(&peers, 40000);
        let packet = Packet::parse(&bytes).unwrap();
        assert!(live.sg(1, false, &packet));
        rule["fromPort"] = json!(80); rule["toPort"] = json!(80);
        crate::ec2::save(&policy.store.lock().unwrap(), &ctx, "security-group-rule", "selected", &rule).unwrap();
        assert!(!current().sg(1, false, &packet));
        crate::ec2::remove(&policy.store.lock().unwrap(), &ctx, "security-group-rule", "selected").unwrap();
        assert!(current().rules[1].is_empty());
        assign(&["sg-all"]);
        assert!(current().sg(1, false, &packet));
        assign(&[]);
        assert!(current().rules[1].is_empty());
        drop(policy);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn peering_routes_select_the_remote_scope_and_enforce_its_policy() {
        use super::super::{
            forward,
            tests::{ipv4, peer, policy},
        };
        use crate::ec2::{remove, save};
        let (source, _) = peer("10.96.0.4", [2, 0, 0, 0, 0, 1]);
        let (mut target, mut received) = peer("10.97.0.4", [2, 0, 0, 0, 0, 2]);
        target.scope = ("234567890123".into(), "us-west-2".into(), "vpc-two".into());
        target.range = "10.97.0.0/16".parse().unwrap();
        target.subnet = "subnet-other".into();
        let (mut outsider, mut leaked) = peer("10.97.0.4", [2, 0, 0, 0, 0, 3]);
        outsider.scope.2 = "vpc-unrelated".into();
        let (policy, root) = policy(&[&source]);
        policy.add(target.connection);
        // An inactive, unrelated endpoint with the same address must not enter
        // the tracked tuple or prevent delivery to the selected peering scope.
        let peers = Mutex::new(HashMap::from([
            ("source".into(), source.clone()),
            ("target".into(), target.clone()),
            ("unrelated".into(), outsider),
        ]));
        let ctx = |peer: &Peer| Context {
            account: peer.scope.0.clone(),
            region: peer.scope.1.clone(),
            endpoint: String::new(),
            access_key: String::new(),
            identity: None,
        };
        let a = ctx(&source);
        let b = ctx(&target);
        let mut connection = json!({"status":{"code":"pending-acceptance"},"requesterVpcInfo":{"ownerId":source.scope.0,"region":source.scope.1,"vpcId":source.scope.2},"accepterVpcInfo":{"ownerId":target.scope.0,"region":target.scope.1,"vpcId":target.scope.2}});
        {
            let db = policy.store.lock().unwrap();
            save(
                &db,
                &b,
                "network-interface",
                &target.interface,
                &json!({"groupSet":[{"groupId":"sg-all"}]}),
            )
            .unwrap();
            save(&db,&b,"security-group-rule","in",&json!({"groupId":"sg-all","ipProtocol":"-1","cidrIpv4":"0.0.0.0/0","isEgress":false})).unwrap();
            save(&db,&b,"security-group-rule","out",&json!({"groupId":"sg-all","ipProtocol":"-1","cidrIpv4":"0.0.0.0/0","isEgress":true})).unwrap();
            for (scope, peer) in [(&a, &source), (&b, &target)] {
                save(&db,scope,"network-acl","acl-all",&json!({"vpcId":peer.scope.2,"associationSet":[{"subnetId":peer.subnet}],"entrySet":[{"ruleNumber":100,"protocol":"-1","ruleAction":"allow","egress":true,"cidrBlock":"0.0.0.0/0"},{"ruleNumber":100,"protocol":"-1","ruleAction":"allow","egress":false,"cidrBlock":"0.0.0.0/0"}]})).unwrap();
            }
            save(&db,&a,"route-table","rtb-peer",&json!({"vpcId":source.scope.2,"associationSet":[{"main":true}],"routeSet":[{"destinationCidrBlock":"10.97.0.0/16","vpcPeeringConnectionId":"pcx-test","state":"active"}]})).unwrap();
            save(&db, &a, "vpc-peering-connection", "pcx-test", &connection).unwrap();
        }
        let packet = ipv4(&source, target.address);
        forward(&peers, &policy, &source, &packet);
        assert!(received.try_recv().is_err());
        connection["status"]["code"] = json!("active");
        save(
            &policy.store.lock().unwrap(),
            &a,
            "vpc-peering-connection",
            "pcx-test",
            &connection,
        )
        .unwrap();
        assert!(forward(&peers, &policy, &source, &packet));
        assert_eq!(received.try_recv().unwrap()[14..], packet[14..]);
        assert!(leaked.try_recv().is_err());
        // Identically named groups in the source scope cannot grant ingress.
        remove(
            &policy.store.lock().unwrap(),
            &b,
            "security-group-rule",
            "in",
        )
        .unwrap();
        assert!(forward(&peers, &policy, &source, &packet));
        assert!(received.try_recv().is_err());
        save(
            &policy.store.lock().unwrap(),
            &b,
            "security-group-rule",
            "in",
            &json!({"groupId":"sg-all","ipProtocol":"-1","cidrIpv4":"0.0.0.0/0","isEgress":false}),
        )
        .unwrap();
        // A disabled source/destination check does not authorize transit peering.
        save(
            &policy.store.lock().unwrap(),
            &a,
            "network-interface",
            &source.interface,
            &json!({"sourceDestCheck":false,"groupSet":[{"groupId":"sg-all"}]}),
        )
        .unwrap();
        let mut transit = source.clone();
        transit.address = "10.98.0.4".parse().unwrap();
        assert!(forward(
            &peers,
            &policy,
            &source,
            &ipv4(&transit, target.address)
        ));
        assert!(received.try_recv().is_err());
        // The remote ACL is loaded from its owner, even if its ID is reused.
        save(&policy.store.lock().unwrap(),&b,"network-acl","acl-all",&json!({"vpcId":target.scope.2,"associationSet":[{"subnetId":target.subnet}],"entrySet":[]})).unwrap();
        assert!(forward(&peers, &policy, &source, &packet));
        assert!(received.try_recv().is_err());
        connection["status"]["code"] = json!("deleted");
        save(
            &policy.store.lock().unwrap(),
            &a,
            "vpc-peering-connection",
            "pcx-test",
            &connection,
        )
        .unwrap();
        forward(&peers, &policy, &source, &packet);
        assert!(received.try_recv().is_err() && leaked.try_recv().is_err());
        drop(policy);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn secondary_addresses_require_live_ownership_even_for_tracked_flows() {
        use super::super::{
            forward,
            tests::{ipv4, peer, policy},
        };
        use crate::ec2::save;
        let (source, mut replies) = peer("10.96.0.4", [2, 0, 0, 0, 0, 1]);
        let (target, mut received) = peer("10.96.0.5", [2, 0, 0, 0, 0, 2]);
        let (policy, root) = policy(&[&source, &target]);
        let peers = Mutex::new(HashMap::from([
            ("source".into(), source.clone()),
            ("target".into(), target.clone()),
        ]));
        let alias = Peer {
            address: "10.96.0.90".parse().unwrap(),
            ..source.clone()
        };
        let target_alias = Peer {
            address: "10.96.0.91".parse().unwrap(),
            ..target.clone()
        };
        let ctx = Context {
            account: source.scope.0.clone(),
            region: source.scope.1.clone(),
            endpoint: String::new(),
            access_key: String::new(),
            identity: None,
        };
        let assign = |peer: &Peer, secondary: Option<IpAddr>| {
            let db = policy.store.lock().unwrap();
            let mut interface = load(&db, &ctx, "network-interface", &peer.interface).unwrap();
            interface["privateIpAddressesSet"] = json!(
                std::iter::once(peer.address)
                    .chain(secondary)
                    .map(|ip| json!({"privateIpAddress":ip.to_string()}))
                    .collect::<Vec<_>>()
            );
            save(&db, &ctx, "network-interface", &peer.interface, &interface).unwrap();
        };
        let packet = ipv4(&alias, target_alias.address);
        forward(&peers, &policy, &source, &packet);
        assert!(received.try_recv().is_err());
        assign(&source, Some(alias.address));
        assign(&target, Some(target_alias.address));
        // A group reference must identify either assigned address, but not spoofed addresses.
        save(
            &policy.store.lock().unwrap(),
            &ctx,
            "security-group",
            "sg-all",
            &json!({"groupId":"sg-all","vpcId":source.scope.2}),
        )
        .unwrap();
        save(&policy.store.lock().unwrap(),&ctx,"security-group-rule","in",&json!({"groupId":"sg-all","ipProtocol":"-1","isEgress":false,"referencedGroupInfo":{"groupId":"sg-all"}})).unwrap();
        forward(&peers, &policy, &source, &packet);
        assert_eq!(received.try_recv().unwrap()[26..34], packet[26..34]);
        let mut arp = vec![0; 42];
        arp[..6].fill(255);
        arp[6..12].copy_from_slice(&source.mac);
        arp[12..22].copy_from_slice(&[8, 6, 0, 1, 8, 0, 6, 4, 0, 1]);
        arp[22..28].copy_from_slice(&source.mac);
        arp[28..32].copy_from_slice(&super::super::tests::v4(alias.address).octets());
        arp[38..42].copy_from_slice(&super::super::tests::v4(target_alias.address).octets());
        forward(&peers, &policy, &source, &arp);
        let reply = replies.try_recv().unwrap();
        assert_eq!(reply[22..28], target.mac);
        assert_eq!(
            reply[28..32],
            super::super::tests::v4(target_alias.address).octets()
        );
        assign(&source, None);
        forward(&peers, &policy, &source, &packet);
        forward(&peers, &policy, &source, &arp);
        assert!(received.try_recv().is_err() && replies.try_recv().is_err());
        assign(&source, Some(alias.address));
        assign(&target, None);
        // Assignment can disappear after route selection and before policy evaluation.
        assert!(
            policy
                .frames(
                    &source,
                    Some(&target_alias),
                    true,
                    &packet,
                    &[alias, target_alias.clone()]
                )
                .is_empty()
        );
        forward(&peers, &policy, &source, &packet);
        assert!(received.try_recv().is_err());
        drop(policy);
        std::fs::remove_dir_all(root).unwrap();
    }

    fn live() -> Live {
        Live {
            rules: [
                vec![
                    json!({"groupId":"sg-source", "isEgress":true, "ipProtocol":"-1", "cidrIpv4":"0.0.0.0/0"}),
                ],
                vec![
                    json!({"groupId":"sg-target", "isEgress":false, "ipProtocol":"17", "fromPort":8081, "toPort":8081, "cidrIpv4":"10.96.0.0/24"}),
                ],
            ],
            groups: [vec!["sg-source".into()], vec!["sg-target".into()]],
            acl: [None, None],
            same_subnet: true,
            addresses: [
                vec!["10.96.0.4".parse().unwrap()],
                vec!["10.96.1.4".parse().unwrap()],
            ],
            checks: [true; 2],
            tracking: [Value::Null, Value::Null],
            endpoints: [None; 2],
            prefixes: [vec![], vec![]],
            scopes: std::array::from_fn(|_| {
                ("123456789012".into(), "us-east-1".into(), "vpc-one".into())
            }),
        }
    }
    fn request(peers: &[Peer; 2], port: u16) -> Vec<u8> {
        frame(peers[0].address, peers[1].address, 17, &udp(port, 8081, 8))
    }
    #[test]
    fn tracked_replies_and_revocation_are_per_interface() {
        let peers = peers();
        let pair = [&peers[0], &peers[1]];
        let now = Instant::now();
        let mut state = State::new();
        let mut live = live();
        let bytes = request(&peers, 40000);
        let packet = Packet::parse(&bytes).unwrap();
        assert!(state.admit(pair, true, &packet, &live, 0, now));
        assert!(state.admit(pair, false, &packet, &live, 1, now));
        live.rules.iter_mut().for_each(Vec::clear);
        let bytes = frame(peers[1].address, peers[0].address, 17, &udp(8081, 40000, 8));
        let reply = Packet::parse(&bytes).unwrap();
        assert!(!live.sg(1, true, &reply));
        assert!(state.admit(pair, true, &reply, &live, 1, now));
        assert!(state.admit(pair, false, &reply, &live, 0, now));
        assert!(state.admit(pair, true, &packet, &live, 0, now));
        assert!(state.admit(pair, false, &packet, &live, 1, now));
        let bytes = request(&peers, 40001);
        let new = Packet::parse(&bytes).unwrap();
        assert!(!state.admit(pair, true, &new, &live, 0, now));
        assert!(!state.admit(pair, false, &new, &live, 1, now));
        // A previously unseen destination ENI cannot borrow the source ENI's state.
        let mut state = State::new();
        assert!(state.admit(pair, true, &packet, &self::live(), 0, now));
        assert!(!state.admit(pair, false, &packet, &live, 1, now));
    }
    #[test]
    fn worldwide_untracked_rules_revoke_immediately() {
        let peers = peers();
        let pair = [&peers[0], &peers[1]];
        let now = Instant::now();
        let mut state = State::new();
        let mut live = live();
        live.rules[1][0]["cidrIpv4"] = json!("0.0.0.0/0");
        live.rules[1].push(json!({"groupId":"sg-target","isEgress":true,"ipProtocol":"udp","fromPort":0,"toPort":65535,"cidrIpv4":"0.0.0.0/0"}));
        let bytes = request(&peers, 40000);
        let packet = Packet::parse(&bytes).unwrap();
        assert!(state.admit(pair, true, &packet, &live, 0, now));
        assert!(state.admit(pair, false, &packet, &live, 1, now));
        assert!(state.flows.values().any(|flow| !flow.tracked));
        live.rules[1].remove(0);
        assert!(state.admit(pair, true, &packet, &live, 0, now));
        assert!(!state.admit(pair, false, &packet, &live, 1, now));
    }
    #[test]
    fn udp_timeouts_and_fragment_expiry() {
        let peers = peers();
        let pair = [&peers[0], &peers[1]];
        let now = Instant::now();
        let mut state = State::new();
        let mut live = live();
        let bytes = request(&peers, 40000);
        let packet = Packet::parse(&bytes).unwrap();
        state.admit(pair, true, &packet, &live, 0, now);
        live.rules.iter_mut().for_each(Vec::clear);
        assert!(!state.admit(pair, true, &packet, &live, 0, now + Duration::from_secs(31)));
        let mut live = self::live();
        let bytes = frame(peers[1].address, peers[0].address, 17, &udp(8081, 40000, 8));
        let reply = Packet::parse(&bytes).unwrap();
        for _ in 0..2 {
            assert!(state.admit(pair, true, &packet, &live, 0, now));
            assert!(state.admit(pair, false, &reply, &live, 0, now));
        }
        live.rules.iter_mut().for_each(Vec::clear);
        state.sweep(now + Duration::from_secs(31));
        assert_eq!(state.flows.len(), 1);
        assert!(state.admit(pair, true, &packet, &live, 0, now + Duration::from_secs(31)));
        assert!(!state.admit(
            pair,
            true,
            &packet,
            &live,
            0,
            now + Duration::from_secs(212)
        ));
        state.fragments.insert(
            FragmentKey {
                source: peers[0].connection,
                target: peers[1].connection,
                endpoints: [Some(peers[0].connection), Some(peers[1].connection)],
                addresses: [peers[0].address, peers[1].address],
                protocol: 17,
                id: 1,
            },
            Fragments::new(now),
        );
        state.sweep(now + Duration::from_secs(213));
        assert!(state.flows.is_empty() && state.fragments.is_empty());
    }
    #[test]
    fn configured_udp_deadlines_are_per_interface_and_require_two_exchanges() {
        let peers = peers();
        let pair = [&peers[0], &peers[1]];
        let now = Instant::now();
        let bytes = request(&peers, 40000);
        let packet = Packet::parse(&bytes).unwrap();
        let bytes = frame(peers[1].address, peers[0].address, 17, &udp(8081, 40000, 8));
        let reply = Packet::parse(&bytes).unwrap();
        for exchanges in [1, 2] {
            let mut state = State::new();
            let mut live = live();
            live.tracking = [
                json!({"udpTimeout":30,"udpStreamTimeout":60}),
                json!({"udpTimeout":60,"udpStreamTimeout":180}),
            ];
            for _ in 0..exchanges {
                for index in 0..2 {
                    assert!(state.admit(pair, index == 0, &packet, &live, index, now));
                    assert!(state.admit(pair, index == 1, &reply, &live, index, now));
                }
            }
            live.rules.iter_mut().for_each(Vec::clear);
            let deadline = now + Duration::from_secs(if exchanges == 1 { 30 } else { 60 });
            assert!(!state.admit(pair, true, &packet, &live, 0, deadline));
            assert!(state.admit(pair, false, &packet, &live, 1, deadline));
            let deadline = deadline + Duration::from_secs(if exchanges == 1 { 60 } else { 180 });
            assert!(!state.admit(pair, false, &packet, &live, 1, deadline));
        }
    }
    #[test]
    fn configured_tcp_deadline_refreshes_with_live_setting() {
        use super::super::packet::tests::tcp;
        let peers = peers();
        let pair = [&peers[0], &peers[1]];
        let now = Instant::now();
        let mut state = State::new();
        let mut live = live();
        live.tracking[0] = json!({"tcpEstablishedTimeout":60});
        let bytes = tcp(peers[0].address, peers[1].address, [40000, 8080], 10, 2);
        let syn = Packet::parse(&bytes).unwrap();
        assert!(state.admit(pair, true, &syn, &live, 0, now));
        live.rules.iter_mut().for_each(Vec::clear);
        let bytes = tcp(peers[0].address, peers[1].address, [40000, 8080], 11, 16);
        let ack = Packet::parse(&bytes).unwrap();
        // Incomplete TCP still uses its fixed 120-second timeout.
        let established = now + Duration::from_secs(119);
        assert!(state.admit(pair, true, &ack, &live, 0, established));
        live.tracking[0]["tcpEstablishedTimeout"] = json!(90);
        let refreshed = established + Duration::from_secs(59);
        assert!(state.admit(pair, true, &ack, &live, 0, refreshed));
        live.tracking[0]["tcpEstablishedTimeout"] = json!(432000);
        // A setting update does not resurrect an already expired flow.
        assert!(!state.admit(
            pair,
            true,
            &ack,
            &live,
            0,
            refreshed + Duration::from_secs(90)
        ));
    }
    #[test]
    fn rules_match_ports_cidrs_groups_prefixes_and_protocols() {
        let peers = peers();
        let bytes = request(&peers, 40000);
        let packet = Packet::parse(&bytes).unwrap();
        let mut live = live();
        assert!(live.sg(1, false, &packet));
        live.rules[1][0]["fromPort"] = json!(8082);
        assert!(!live.sg(1, false, &packet));
        live.rules[1][0]["fromPort"] = json!(8081);
        live.rules[1][0]["cidrIpv4"] = json!("10.97.0.0/16");
        assert!(!live.sg(1, false, &packet));
        live.rules[1][0]["referencedGroupInfo"] =
            json!({"groupId":"sg-source","userId":live.scopes[0].0,"vpcId":live.scopes[0].2});
        assert!(live.sg(1, false, &packet));
        live.scopes[1] = ("234567890123".into(), "us-east-1".into(), "vpc-two".into());
        assert!(!live.sg(1, false, &packet));
        live.rules[1][0]["referencedGroupInfo"]["peeringStatus"] = json!("active");
        assert!(live.sg(1, false, &packet));
        live.scopes[1].1 = "us-west-2".into();
        assert!(!live.sg(1, false, &packet));
        live.scopes[1].1 = "us-east-1".into();
        live.rules[1][0]["referencedGroupInfo"]["userId"] = json!("234567890123");
        assert!(!live.sg(1, false, &packet));
        live.rules[1][0]["referencedGroupInfo"]["userId"] = json!("123456789012");
        live.rules[1][0]["referencedGroupInfo"]["vpcId"] = json!("vpc-two");
        assert!(!live.sg(1, false, &packet));
        live.rules[1][0]["referencedGroupInfo"]["vpcId"] = json!("vpc-one");
        assert!(live.sg(1, false, &packet));
        live.groups[0] = vec!["sg-other".into()];
        assert!(!live.sg(1, false, &packet));
        live.rules[1][0]["prefixListId"] = json!("pl-one");
        live.prefixes[1].push(json!({"prefixListId":"pl-one","cidrSet":["10.96.0.0/24"]}));
        assert!(live.sg(1, false, &packet));
        live.rules[1][0]["ipProtocol"] = json!("tcp");
        assert!(!live.sg(1, false, &packet));
        live.rules[1][0]["ipProtocol"] = json!("udp");
        assert!(live.sg(1, false, &packet));
    }
    #[test]
    fn acl_order_direction_return_ports_and_same_subnet() {
        let peers = peers();
        let bytes = request(&peers, 40000);
        let packet = Packet::parse(&bytes).unwrap();
        let mut live = live();
        live.same_subnet = false;
        assert!(!live.acls(&packet));
        let allow = |egress| json!({"ruleNumber":100,"protocol":"17","ruleAction":"allow","egress":egress,"cidrBlock":"10.96.0.0/16","portRange":{"from":8081,"to":8081}});
        live.acl = [
            Some(json!({"entrySet":[allow(true)]})),
            Some(json!({"entrySet":[allow(false)]})),
        ];
        assert!(live.acls(&packet));
        let deny = json!({"ruleNumber":50,"protocol":"-1","ruleAction":"deny","egress":false,"cidrBlock":"10.96.0.0/24"});
        live.acl[1].as_mut().unwrap()["entrySet"]
            .as_array_mut()
            .unwrap()
            .push(deny);
        assert!(!live.acls(&packet));
        live.acl[1].as_mut().unwrap()["entrySet"][1]["ruleNumber"] = json!(150);
        assert!(live.acls(&packet));
        let bytes = frame(peers[1].address, peers[0].address, 17, &udp(8081, 40000, 8));
        let reply = Packet::parse(&bytes).unwrap();
        live.acl.swap(0, 1);
        assert!(!live.acls(&reply));
        live.same_subnet = true;
        assert!(live.acls(&reply));
    }
    #[test]
    fn tcp_establishment_new_syn_reset_and_closing_timeouts() {
        use super::super::packet::tests::tcp;
        let peers = peers();
        let pair = [&peers[0], &peers[1]];
        let now = Instant::now();
        let mut state = State::new();
        let mut live = live();
        let syn = tcp(peers[0].address, peers[1].address, [40000, 8080], 10, 2);
        let syn = Packet::parse(&syn).unwrap();
        assert!(state.admit(pair, true, &syn, &live, 0, now));
        live.rules.iter_mut().for_each(Vec::clear);
        assert!(state.admit(pair, true, &syn, &live, 0, now));
        let ack = tcp(peers[0].address, peers[1].address, [40000, 8080], 11, 16);
        let ack = Packet::parse(&ack).unwrap();
        assert!(state.admit(pair, true, &ack, &live, 0, now));
        let later = now + Duration::from_secs(4000);
        assert!(state.admit(pair, true, &ack, &live, 0, later));
        let fin = tcp(peers[0].address, peers[1].address, [40000, 8080], 12, 17);
        let fin = Packet::parse(&fin).unwrap();
        assert!(state.admit(pair, true, &fin, &live, 0, later));
        assert!(!state.admit(pair, true, &ack, &live, 0, later + Duration::from_secs(121)));
        assert!(state.admit(pair, true, &syn, &self::live(), 0, now));
        let new_syn = tcp(peers[0].address, peers[1].address, [40000, 8080], 999, 2);
        assert!(!state.admit(pair, true, &Packet::parse(&new_syn).unwrap(), &live, 0, now));
        assert!(state.admit(pair, true, &syn, &self::live(), 0, now));
        let reset = tcp(peers[1].address, peers[0].address, [8080, 40000], 0, 4);
        assert!(state.admit(pair, false, &Packet::parse(&reset).unwrap(), &live, 0, now));
        assert!(state.flows.is_empty());
        let mut invalid = reset;
        invalid[38] ^= 1;
        assert!(Packet::parse(&invalid).is_none());
    }
    #[test]
    fn icmp_replies_and_errors_follow_tracked_tuples() {
        use super::super::packet::tests::icmp;
        let peers = peers();
        let pair = [&peers[0], &peers[1]];
        let now = Instant::now();
        let mut state = State::new();
        let mut live = live();
        let bytes = icmp(peers[0].address, peers[1].address, 8, 0, b"echo");
        let echo = Packet::parse(&bytes).unwrap();
        assert!(state.admit(pair, true, &echo, &live, 0, now));
        live.rules.iter_mut().for_each(Vec::clear);
        let bytes = icmp(peers[1].address, peers[0].address, 0, 0, b"echo");
        assert!(state.admit(pair, false, &Packet::parse(&bytes).unwrap(), &live, 0, now));
        let original = request(&peers, 40000);
        let packet = Packet::parse(&original).unwrap();
        assert!(state.admit(pair, true, &packet, &self::live(), 0, now));
        let bytes = icmp(peers[1].address, peers[0].address, 3, 3, &original[14..42]);
        let error = Packet::parse(&bytes).unwrap();
        assert!(state.admit(pair, false, &error, &live, 0, now));
        let other = request(&peers, 40001);
        let bytes = icmp(peers[1].address, peers[0].address, 3, 3, &other[14..42]);
        assert!(!state.admit(pair, false, &Packet::parse(&bytes).unwrap(), &live, 0, now));
        assert!(!state.admit(pair, false, &error, &live, 0, now + Duration::from_secs(31)));
    }
    #[test]
    fn acl_drops_do_not_authorize_the_destination_and_link_drop_cleans_state() {
        use super::super::{packet::tests::fragment, tests::policy};
        let mut peers = peers();
        peers[1].subnet = "subnet-other".into();
        let (policy, root) = policy(&[&peers[0], &peers[1]]);
        let bytes = request(&peers, 40000);
        assert!(
            policy
                .frames(&peers[0], Some(&peers[1]), true, &bytes, &peers)
                .is_empty()
        );
        {
            let state = policy.state.lock().unwrap();
            assert_eq!(state.flows.len(), 1);
            assert_eq!(
                state.flows.keys().next().unwrap().local,
                peers[0].connection
            );
        }
        let ctx = Context {
            account: peers[0].scope.0.clone(),
            region: peers[0].scope.1.clone(),
            endpoint: String::new(),
            access_key: String::new(),
            identity: None,
        };
        {
            let db = policy.store.lock().unwrap();
            crate::ec2::save(&db, &ctx, "network-acl", "acl-allow", &json!({
                "vpcId":peers[0].scope.2,
                "associationSet":[{"subnetId":peers[0].subnet},{"subnetId":peers[1].subnet}],
                "entrySet":[
                    {"ruleNumber":100,"protocol":"-1","ruleAction":"allow","egress":true,"cidrBlock":"0.0.0.0/0"},
                    {"ruleNumber":100,"protocol":"-1","ruleAction":"allow","egress":false,"cidrBlock":"0.0.0.0/0"}
                ]
            })).unwrap();
            crate::ec2::remove(&db, &ctx, "security-group-rule", "in").unwrap();
        }
        assert!(
            policy
                .frames(&peers[0], Some(&peers[1]), true, &bytes, &peers)
                .is_empty()
        );
        {
            let db = policy.store.lock().unwrap();
            crate::ec2::save(&db, &ctx, "security-group-rule", "in", &json!({"groupId":"sg-all", "isEgress":false, "ipProtocol":"17", "fromPort":8081,"toPort":8081,"cidrIpv4":"10.96.0.0/16"})).unwrap();
        }
        assert_eq!(
            policy.frames(&peers[0], Some(&peers[1]), true, &bytes, &peers),
            vec![bytes.clone()]
        );
        let first = fragment(&bytes, 0, 8);
        assert!(
            policy
                .frames(&peers[0], Some(&peers[1]), true, &first, &peers)
                .is_empty()
        );
        assert_eq!(policy.state.lock().unwrap().fragments.len(), 1);
        // AMI capture can release a link while it owns the SQLite transaction.
        {
            let _db = policy.store.lock().unwrap();
            policy.remove(peers[0].connection);
        }
        assert!(
            policy
                .frames(&peers[0], Some(&peers[1]), true, &bytes, &peers)
                .is_empty()
        );
        assert!(
            policy
                .frames(&peers[0], Some(&peers[1]), true, &first, &peers)
                .is_empty()
        );
        let state = policy.state.lock().unwrap();
        assert!(state.flows.is_empty() && state.fragments.is_empty());
        drop(state);
        drop(policy);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn external_paths_check_live_targets_and_both_packet_directions() {
        use super::super::{packet::tests::fragment, tests::policy};
        let peers = peers();
        let source = &peers[0];
        let (policy, root) = policy(&[source]);
        let ctx = Context {
            account: source.scope.0.clone(),
            region: source.scope.1.clone(),
            endpoint: String::new(),
            access_key: String::new(),
            identity: None,
        };
        let save = |kind: &str, id: &str, value: &Value| {
            crate::ec2::save(&policy.store.lock().unwrap(), &ctx, kind, id, value).unwrap();
        };
        let mut interface = json!({"groupSet":[{"groupId":"sg-all"}]});
        let mut table = json!({"vpcId":source.scope.2,"associationSet":[{"subnetId":source.subnet}],"routeSet":[{"destinationCidrBlock":"0.0.0.0/0","gatewayId":"igw-one"}]});
        let gateway =
            json!({"internetGatewayId":"igw-one","attachmentSet":[{"vpcId":source.scope.2}]});
        let allow = |egress| json!({"ruleNumber":100,"protocol":"-1","ruleAction":"allow","egress":egress,"cidrBlock":"0.0.0.0/0"});
        let mut acl = json!({"vpcId":source.scope.2,"associationSet":[{"subnetId":source.subnet},{"subnetId":"subnet-nat"}],"entrySet":[allow(false),allow(true)]});
        save("network-interface", &source.interface, &interface);
        save("route-table", "rtb-source", &table);
        save("internet-gateway", "igw-one", &gateway);
        save("network-acl", "acl-one", &acl);
        // Replies need tracking: no reverse-direction group rule exists.
        save(
            "security-group-rule",
            "in",
            &json!({"groupId":"sg-unrelated"}),
        );
        let remote: IpAddr = "192.0.2.10".parse().unwrap();
        let outgoing = frame(source.address, remote, 17, &udp(40000, 8081, 24));
        let incoming = frame(remote, source.address, 17, &udp(8081, 40000, 24));
        let send = |bytes: &[u8], egress| policy.frames(source, None, egress, bytes, &peers);
        assert!(send(&outgoing, true).is_empty()); // IGW cannot serve a private ENI.
        interface["association"] = json!({"publicIp":"127.64.0.1"});
        save("network-interface", &source.interface, &interface);
        assert_eq!(send(&outgoing, true), vec![outgoing.clone()]);
        assert_eq!(send(&incoming, false), vec![incoming.clone()]);
        save(
            "security-group-rule",
            "out",
            &json!({"groupId":"sg-unrelated"}),
        );
        assert_eq!(send(&outgoing, true), vec![outgoing.clone()]);
        let new = frame(source.address, remote, 17, &udp(40001, 8081, 24));
        assert!(send(&new, true).is_empty());
        // ACL and route changes apply even to a tracked connection.
        acl["entrySet"][0]["ruleAction"] = json!("deny");
        save("network-acl", "acl-one", &acl);
        assert!(send(&incoming, false).is_empty());
        acl["entrySet"][0]["ruleAction"] = json!("allow");
        save("network-acl", "acl-one", &acl);
        save(
            "internet-gateway",
            "igw-one",
            &json!({"internetGatewayId":"igw-one","attachmentSet":[]}),
        );
        assert!(send(&outgoing, true).is_empty());
        assert!(send(&incoming, false).is_empty());
        save("internet-gateway", "igw-one", &gateway);
        assert_eq!(send(&incoming, false), vec![incoming.clone()]);
        // Fragment reassembly and checksum validation also apply to backend traffic.
        assert!(send(&fragment(&incoming, 0, 8), false).is_empty());
        assert_eq!(send(&fragment(&incoming, 8, 32), false).len(), 2);
        let mut corrupt = outgoing.clone();
        corrupt[24] ^= 1;
        assert!(send(&corrupt, true).is_empty());
        interface.as_object_mut().unwrap().remove("association");
        save("network-interface", &source.interface, &interface);
        table["routeSet"][0] = json!({"destinationCidrBlock":"0.0.0.0/0","natGatewayId":"nat-one"});
        save("route-table", "rtb-source", &table);
        let mut nat = json!({"natGatewayId":"nat-one","vpcId":source.scope.2,"subnetId":"subnet-nat","state":"available","connectivityType":"public"});
        save("natgateway", "nat-one", &nat);
        assert!(send(&outgoing, true).is_empty()); // NAT subnet still lacks an IGW route.
        let mut nat_table = json!({"vpcId":source.scope.2,"associationSet":[{"subnetId":"subnet-nat"}],"routeSet":[{"destinationCidrBlock":"0.0.0.0/0","gatewayId":"igw-one"},{"destinationCidrBlock":"10.96.0.0/16","gatewayId":"local"}]});
        save("route-table", "rtb-nat", &nat_table);
        assert_eq!(send(&outgoing, true), vec![outgoing.clone()]);
        assert_eq!(send(&incoming, false), vec![incoming.clone()]);
        // A response requires its original NAT mapping, even when SG tracking lives longer.
        interface["association"] = json!({"publicIp":"127.64.0.1"});
        save("network-interface", &source.interface, &interface);
        let key = Key::packet(
            source.connection,
            [Some(source.connection), None],
            &Packet::parse(&outgoing).unwrap(),
            true,
        );
        policy
            .state
            .lock()
            .unwrap()
            .backend
            .get_mut(&key)
            .unwrap()
            .1 = Instant::now() - Duration::from_secs(1);
        assert!(send(&incoming, false).is_empty());
        assert_eq!(send(&outgoing, true), vec![outgoing.clone()]);
        assert_eq!(send(&incoming, false), vec![incoming.clone()]);
        // Return traffic consults the NAT subnet route toward the guest.
        nat_table["routeSet"].as_array_mut().unwrap().push(
            json!({"destinationCidrBlock":"10.96.0.0/24","networkInterfaceId":"eni-missing"}),
        );
        save("route-table", "rtb-nat", &nat_table);
        assert_eq!(send(&outgoing, true), vec![outgoing.clone()]);
        assert!(send(&incoming, false).is_empty());
        nat_table["routeSet"].as_array_mut().unwrap().pop();
        save("route-table", "rtb-nat", &nat_table);
        let mut other_nat = nat.clone();
        other_nat["natGatewayId"] = json!("nat-other");
        save("natgateway", "nat-other", &other_nat);
        for (field, value) in [
            ("state", "deleted"),
            ("connectivityType", "private"),
            ("vpcId", "vpc-other"),
        ] {
            let old = nat[field].clone();
            nat[field] = json!(value);
            save("natgateway", "nat-one", &nat);
            assert!(send(&outgoing, true).is_empty());
            assert!(send(&incoming, false).is_empty());
            nat[field] = old;
        }
        save("natgateway", "nat-one", &nat);
        table["routeSet"].as_array_mut().unwrap().push(
            json!({"destinationCidrBlock":"192.0.2.10/32","networkInterfaceId":"eni-missing"}),
        );
        save("route-table", "rtb-source", &table);
        assert!(send(&outgoing, true).is_empty());
        assert_eq!(send(&incoming, false), vec![incoming.clone()]);
        table["routeSet"].as_array_mut().unwrap().pop();
        save("route-table", "rtb-source", &table);
        assert_eq!(send(&incoming, false), vec![incoming.clone()]);
        policy.remove(source.connection);
        assert!(send(&outgoing, true).is_empty());
        assert!(send(&incoming, false).is_empty());
        drop(policy);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn route_lookup_reads_associations_longest_prefix_and_unavailable_targets() {
        use super::super::tests::policy;
        let mut peers = vec![
            peer("10.96.0.4", [2, 0, 0, 0, 0, 1]).0,
            peer("10.96.1.4", [2, 0, 0, 0, 0, 2]).0,
            peer("10.96.2.4", [2, 0, 0, 0, 0, 3]).0,
        ];
        for (index, peer) in peers.iter_mut().enumerate() {
            peer.subnet = format!("subnet-{index}");
        }
        let (policy, root) = policy(&peers.iter().collect::<Vec<_>>());
        let ctx = Context {
            account: peers[0].scope.0.clone(),
            region: peers[0].scope.1.clone(),
            endpoint: String::new(),
            access_key: String::new(),
            identity: None,
        };
        let save = |id: &str, table: &Value| {
            crate::ec2::save(
                &policy.store.lock().unwrap(),
                &ctx,
                "route-table",
                id,
                table,
            )
            .unwrap()
        };
        let target = || {
            policy
                .target(&peers[0], &peers, peers[1].address)
                .unwrap()
                .map(|peer| peer.interface)
        };
        assert_eq!(target(), None);
        let mut main = json!({"vpcId":peers[0].scope.2,"associationSet":[{"main":true}],"routeSet":[{"destinationCidrBlock":"10.96.0.0/16","gatewayId":"local","state":"active"}]});
        save("main", &main);
        assert_eq!(target(), Some(peers[1].interface.clone()));
        let mut custom = json!({"vpcId":peers[0].scope.2,"associationSet":[{"subnetId":peers[0].subnet}],"routeSet":[{"destinationCidrBlock":"10.96.0.0/16","networkInterfaceId":peers[2].interface,"state":"active"}]});
        save("custom", &custom);
        assert_eq!(target(), Some(peers[2].interface.clone()));
        custom["routeSet"].as_array_mut().unwrap().push(json!({"destinationCidrBlock":"10.96.1.0/24","networkInterfaceId":"eni-unavailable","state":"active"}));
        save("custom", &custom);
        assert_eq!(target(), None); // Never fall back to the less-specific local route.
        custom["routeSet"][1]["networkInterfaceId"] = json!(peers[1].interface);
        save("custom", &custom);
        assert_eq!(target(), Some(peers[1].interface.clone()));
        custom["routeSet"][1]["state"] = json!("blackhole");
        save("custom", &custom);
        assert_eq!(target(), None);
        let mut same_subnet = peers.clone();
        same_subnet[1].subnet = peers[0].subnet.clone();
        assert_eq!(
            policy
                .target(&peers[0], &same_subnet, peers[1].address)
                .unwrap()
                .unwrap()
                .interface,
            peers[1].interface
        );
        custom["associationSet"] = json!([]);
        save("custom", &custom);
        assert_eq!(target(), Some(peers[1].interface.clone()));
        main["associationSet"] = json!([]);
        save("main", &main);
        custom["associationSet"] = json!([{"main":true}]);
        save("custom", &custom);
        assert_eq!(target(), None);
        custom["routeSet"] = json!([{"destinationCidrBlock":"10.96.0.0/16","networkInterfaceId":peers[2].interface}]);
        save("custom", &custom);
        assert_eq!(target(), Some(peers[2].interface.clone()));
        assert!(
            policy
                .target(&peers[0], &peers[..2], peers[1].address)
                .unwrap()
                .is_none()
        );
        // An instance target must still own the resolved interface and be running.
        custom["routeSet"][0]["instanceId"] = json!("i-appliance");
        save("custom", &custom);
        let instance = |state: &str| {
            crate::ec2::save(&policy.store.lock().unwrap(), &ctx, "instance", "i-appliance",
                &json!({"instanceId":"i-appliance","vpcId":peers[2].scope.2,"instanceState":{"name":state}})).unwrap();
        };
        let attach = |id: &str, state: &str| {
            let db = policy.store.lock().unwrap();
            let mut interface = load(&db, &ctx, "network-interface", &peers[2].interface).unwrap();
            interface["vpcId"] = json!(peers[2].scope.2);
            interface["attachment"] = json!({"instanceId":id,"status":state});
            crate::ec2::save(&db, &ctx, "network-interface", &peers[2].interface, &interface).unwrap();
        };
        attach("i-appliance", "attached");
        for state in ["running", "stopped", "stopping", "terminated", "running"] {
            instance(state);
            assert_eq!(target(), (state == "running").then(|| peers[2].interface.clone()));
        }
        attach("i-appliance", "detached");
        assert_eq!(target(), None);
        attach("i-replacement", "attached");
        assert_eq!(target(), None); // Retained/reused ENIs cannot revive old instance routes.
        attach("i-appliance", "attached");
        assert_eq!(target(), Some(peers[2].interface.clone()));
        custom["vpcId"] = json!("vpc-other");
        save("custom", &custom);
        assert_eq!(target(), None);
        drop(policy);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn appliance_packets_obey_live_checks_and_keep_fragment_addresses_separate() {
        use super::super::{packet::tests::fragment, tests::policy};
        let peers = peers();
        let (policy, root) = policy(&[&peers[0], &peers[1]]);
        let ctx = Context {
            account: peers[0].scope.0.clone(),
            region: peers[0].scope.1.clone(),
            endpoint: String::new(),
            access_key: String::new(),
            identity: None,
        };
        let set_check = |index: usize, enabled: bool| {
            let db = policy.store.lock().unwrap();
            let mut interface =
                load(&db, &ctx, "network-interface", &peers[index].interface).unwrap();
            interface["sourceDestCheck"] = json!(enabled);
            crate::ec2::save(
                &db,
                &ctx,
                "network-interface",
                &peers[index].interface,
                &interface,
            )
            .unwrap();
        };
        let first = frame(
            "10.96.3.4".parse().unwrap(),
            peers[1].address,
            17,
            &udp(40000, 8081, 8),
        );
        assert!(
            policy
                .frames(&peers[0], Some(&peers[1]), true, &first, &peers)
                .is_empty()
        );
        set_check(0, false);
        assert_eq!(
            policy.frames(&peers[0], Some(&peers[1]), true, &first, &peers),
            vec![first.clone()]
        );
        set_check(0, true); // Source/dest checks take precedence over tracked state.
        assert!(
            policy
                .frames(&peers[0], Some(&peers[1]), true, &first, &peers)
                .is_empty()
        );
        set_check(0, false);
        let second = frame(
            "10.96.4.4".parse().unwrap(),
            peers[1].address,
            17,
            &udp(40000, 8081, 8),
        );
        for bytes in [&first, &second] {
            assert!(
                policy
                    .frames(
                        &peers[0],
                        Some(&peers[1]),
                        true,
                        &fragment(bytes, 0, 8),
                        &peers
                    )
                    .is_empty()
            );
        }
        assert_eq!(policy.state.lock().unwrap().fragments.len(), 2);
        for bytes in [&second, &first] {
            assert_eq!(
                policy.frames(
                    &peers[0],
                    Some(&peers[1]),
                    true,
                    &fragment(bytes, 8, 16),
                    &peers
                ),
                vec![fragment(bytes, 0, 8), fragment(bytes, 8, 16)]
            );
        }
        let transit = frame(
            peers[0].address,
            "10.96.5.4".parse().unwrap(),
            17,
            &udp(40000, 8081, 8),
        );
        assert!(
            policy
                .frames(&peers[0], Some(&peers[1]), true, &transit, &peers)
                .is_empty()
        );
        set_check(1, false);
        assert_eq!(
            policy.frames(&peers[0], Some(&peers[1]), true, &transit, &peers),
            vec![transit]
        );
        drop(policy);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn tracked_flows_keep_endpoint_identity_across_next_hop_changes() {
        let peers = peers();
        let appliance = peer("10.96.2.4", [2, 0, 0, 0, 0, 3]).0;
        let mut state = State::new();
        let mut live = live();
        let now = Instant::now();
        live.endpoints = [Some(peers[0].connection), Some(peers[1].connection)];
        let bytes = request(&peers, 40000);
        let packet = Packet::parse(&bytes).unwrap();
        assert!(state.admit([&peers[0], &peers[1]], true, &packet, &live, 0, now));
        live.rules.iter_mut().for_each(Vec::clear);
        assert!(state.admit([&peers[0], &appliance], true, &packet, &live, 0, now));
        let different = frame(
            peers[0].address,
            "10.96.3.4".parse().unwrap(),
            17,
            &udp(40000, 8081, 8),
        );
        assert!(!state.admit(
            [&peers[0], &appliance],
            true,
            &Packet::parse(&different).unwrap(),
            &live,
            0,
            now
        ));
        live.endpoints[1] = Some(Uuid::new_v4()); // A restarted endpoint cannot borrow old authorization.
        assert!(!state.admit([&peers[0], &appliance], true, &packet, &live, 0, now));
    }
    #[test]
    fn endpoint_teardown_removes_appliance_state_and_rejects_stale_peer_snapshots() {
        use super::super::{packet::tests::fragment, tests::policy};
        let mut peers = peers().to_vec();
        peers.push(peer("10.96.2.4", [2, 0, 0, 0, 0, 3]).0);
        let (policy, root) = policy(&peers.iter().collect::<Vec<_>>());
        let ctx = Context {
            account: peers[0].scope.0.clone(),
            region: peers[0].scope.1.clone(),
            endpoint: String::new(),
            access_key: String::new(),
            identity: None,
        };
        {
            let db = policy.store.lock().unwrap();
            let mut interface = load(&db, &ctx, "network-interface", &peers[2].interface).unwrap();
            interface["sourceDestCheck"] = json!(false);
            crate::ec2::save(
                &db,
                &ctx,
                "network-interface",
                &peers[2].interface,
                &interface,
            )
            .unwrap();
        }
        let bytes = frame(peers[0].address, peers[1].address, 17, &udp(40000, 8081, 8));
        assert_eq!(
            policy.frames(&peers[2], Some(&peers[1]), true, &bytes, &peers),
            vec![bytes.clone()]
        );
        let part = fragment(&bytes, 0, 8);
        assert!(
            policy
                .frames(&peers[2], Some(&peers[1]), true, &part, &peers)
                .is_empty()
        );
        assert_eq!(policy.state.lock().unwrap().fragments.len(), 1);
        policy.remove(peers[0].connection);
        assert!(
            policy
                .frames(&peers[2], Some(&peers[1]), true, &bytes, &peers)
                .is_empty()
        );
        assert!(
            policy
                .frames(&peers[2], Some(&peers[1]), true, &part, &peers)
                .is_empty()
        );
        let state = policy.state.lock().unwrap();
        assert!(state.flows.is_empty() && state.fragments.is_empty());
        drop(state);
        drop(policy);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn secondary_host_connections_retain_their_original_elastic_ip_binding() {
        use super::super::{packet::tests::tcp, tests::policy};
        let peer = &peers()[0];
        let (policy, root) = policy(&[peer]);
        let ctx = Context {
            account: peer.scope.0.clone(),
            region: peer.scope.1.clone(),
            endpoint: String::new(),
            access_key: String::new(),
            identity: None,
        };
        let local: IpAddr = "10.96.0.99".parse().unwrap();
        let mut interface = json!({"privateIpAddressesSet":[{"privateIpAddress":peer.address.to_string()},{"privateIpAddress":local.to_string(),"association":{"associationId":"first"}}]});
        let save = |interface: &Value| {
            crate::ec2::save(
                &policy.store.lock().unwrap(),
                &ctx,
                "network-interface",
                &peer.interface,
                interface,
            )
            .unwrap()
        };
        let allow = |frame: &[u8], egress| {
            policy
                .host_address_allowed(peer, &Ip::parse(frame).unwrap(), egress)
                .unwrap()
        };
        let syn = tcp(peer.gateway.into(), local, [40000, 8080], 10, 0x02);
        let data = tcp(peer.gateway.into(), local, [40000, 8080], 11, 0x18);
        let reply = tcp(local, peer.gateway.into(), [8080, 40000], 100, 0x12);
        save(&interface);
        assert!(!allow(&data, false));
        assert!(allow(&syn, false));
        assert!(allow(&reply, true));
        assert!(allow(&data, false));
        assert!(allow(
            &tcp(peer.gateway.into(), local, [40000, 8080], 12, 0x11),
            false
        ));
        assert!(allow(
            &tcp(local, peer.gateway.into(), [8080, 40000], 101, 0x10),
            true
        ));
        assert!(
            policy
                .state
                .lock()
                .unwrap()
                .host
                .values()
                .all(|(_, _, closing, expiry)| *closing
                    && *expiry <= Instant::now() + Duration::from_secs(60))
        );
        interface["privateIpAddressesSet"][1]["association"]["associationId"] =
            json!("replacement");
        save(&interface);
        assert!(!allow(&syn, false)); // A retransmission cannot adopt the new binding.
        assert!(!allow(&data, false));
        assert!(!allow(&reply, true));
        assert!(allow(
            &tcp(peer.gateway.into(), local, [40000, 8080], 200, 0x02),
            false
        ));
        assert!(allow(&data, false));
        interface["privateIpAddressesSet"][1]
            .as_object_mut()
            .unwrap()
            .remove("association");
        save(&interface);
        assert!(!allow(&data, false));
        assert!(!allow(
            &tcp(peer.gateway.into(), local, [40001, 8080], 200, 0x02),
            false
        ));
        // SDK/metadata TCP initiated inside the guest remains available without EIPs.
        assert!(allow(
            &tcp(local, peer.gateway.into(), [45000, 4566], 20, 0x02),
            true
        ));
        assert!(allow(
            &tcp(peer.gateway.into(), local, [4566, 45000], 30, 0x12),
            false
        ));
        policy.remove(peer.connection);
        assert!(policy.state.lock().unwrap().host.is_empty());
        assert!(!allow(
            &tcp(local, peer.gateway.into(), [45000, 4566], 40, 0x02),
            true
        ));
        drop(policy);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn primary_host_connections_follow_public_and_private_listener_bindings() {
        use super::super::{packet::tests::tcp, tests::policy};
        use aws_mock::ec2_catalog::save_instance_attributes;
        let peer = &peers()[0];
        let (policy, root) = policy(&[peer]);
        let ctx = Context {
            account: peer.scope.0.clone(),
            region: peer.scope.1.clone(),
            endpoint: String::new(),
            access_key: String::new(),
            identity: None,
        };
        let mut interface = json!({"privateIpAddressesSet":[{"privateIpAddress":peer.address.to_string()}],"attachment":{"instanceId":"i-host"}});
        let save = |interface: &Value, local: &str| {
            let db = policy.store.lock().unwrap();
            crate::ec2::save(&db, &ctx, "network-interface", &peer.interface, interface).unwrap();
            crate::ec2::save(&db, &ctx, "instance", "i-host", &json!({})).unwrap();
            save_instance_attributes(&db, &ctx, "i-host", &json!({"localAddress":local})).unwrap();
        };
        let allow = |frame: &[u8], egress| {
            policy
                .host_address_allowed(peer, &Ip::parse(frame).unwrap(), egress)
                .unwrap()
        };
        let syn = tcp(peer.gateway.into(), peer.address, [40000, 8080], 10, 0x02);
        let data = tcp(peer.gateway.into(), peer.address, [40000, 8080], 11, 0x18);
        let sdk_syn = tcp(peer.address, peer.gateway.into(), [45000, 4566], 20, 0x02);
        let sdk_reply = tcp(peer.gateway.into(), peer.address, [4566, 45000], 30, 0x12);
        // Local services can reach a private primary interface with no public IP.
        save(&interface, "127.64.0.1");
        assert!(allow(&syn, false));
        assert!(allow(&data, false));
        assert!(allow(&sdk_syn, true));
        assert!(allow(&sdk_reply, false));
        interface["association"] = json!({"associationId":"eipassoc-first"});
        save(&interface, "127.32.0.1");
        assert!(!allow(&data, false));
        assert!(!allow(&syn, false));
        assert!(allow(&sdk_reply, false));
        assert!(allow(
            &tcp(peer.gateway.into(), peer.address, [40000, 8080], 40, 0x02),
            false
        ));
        assert!(allow(&data, false));
        // Rebinding the same public IP still creates a distinct association.
        interface["association"]["associationId"] = json!("eipassoc-replacement");
        save(&interface, "127.32.0.1");
        assert!(!allow(&data, false));
        assert!(allow(
            &tcp(peer.gateway.into(), peer.address, [40000, 8080], 50, 0x02),
            false
        ));
        policy.invalidate_address(peer.connection, "10.96.0.99".parse().unwrap());
        assert!(allow(&data, false));
        policy.invalidate_address(peer.connection, peer.address);
        assert!(!allow(&data, false));
        assert!(!allow(&sdk_reply, false));
        drop(policy);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn returned_secondary_address_does_not_recover_revoked_group_permissions() {
        use super::super::{
            forward,
            tests::{ipv4, peer, policy},
        };
        let (source, _) = peer("10.96.0.4", [2, 0, 0, 0, 0, 1]);
        let (target, mut received) = peer("10.96.0.5", [2, 0, 0, 0, 0, 2]);
        let (policy, root) = policy(&[&source, &target]);
        let peers = Mutex::new(HashMap::from([
            ("source".into(), source.clone()),
            ("target".into(), target.clone()),
        ]));
        let alias = Peer {
            address: "10.96.0.99".parse().unwrap(),
            ..source.clone()
        };
        let ctx = Context {
            account: source.scope.0.clone(),
            region: source.scope.1.clone(),
            endpoint: String::new(),
            access_key: String::new(),
            identity: None,
        };
        let db = policy.store.lock().unwrap();
        let mut interface = load(&db, &ctx, "network-interface", &source.interface).unwrap();
        interface["privateIpAddressesSet"] = json!([{"privateIpAddress":source.address.to_string()},{"privateIpAddress":alias.address.to_string()}]);
        crate::ec2::save(
            &db,
            &ctx,
            "network-interface",
            &source.interface,
            &interface,
        )
        .unwrap();
        drop(db);
        crate::ec2::save(&policy.store.lock().unwrap(), &ctx, "security-group-rule", "in", &json!({"groupId":"sg-all","ipProtocol":"-1","cidrIpv4":"10.96.0.0/16","isEgress":false})).unwrap();
        let secondary = ipv4(&alias, target.address);
        let primary = ipv4(&source, target.address);
        for packet in [&secondary, &primary] {
            forward(&peers, &policy, &source, packet);
            assert!(received.try_recv().is_ok());
        }
        crate::ec2::remove(
            &policy.store.lock().unwrap(),
            &ctx,
            "security-group-rule",
            "in",
        )
        .unwrap();
        forward(&peers, &policy, &source, &secondary);
        assert!(received.try_recv().is_ok()); // Still tracked before ownership changes.
        policy.invalidate_address(source.connection, alias.address);
        forward(&peers, &policy, &source, &secondary);
        assert!(received.try_recv().is_err());
        forward(&peers, &policy, &source, &primary);
        assert!(received.try_recv().is_ok()); // An unrelated primary flow survives.
        drop(policy);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn ipv6_policies_keep_families_distinct_and_match_icmp_types_and_prefixes() {
        use super::super::packet::tests::{icmp6, ipv6_udp};
        let a = "2001:db8::4".parse().unwrap();
        let b = "2001:db8:1::4".parse().unwrap();
        let bytes = ipv6_udp(a, b, 32);
        let packet = Packet::parse(&bytes).unwrap();
        let mut live = live();
        live.addresses = [vec![a], vec![b]];
        assert!(!live.sg(0, true, &packet));
        assert!(!live.sg(1, false, &packet));
        live.rules[0][0]["cidrIpv6"] = json!("::/0");
        live.rules[1][0]["cidrIpv6"] = json!("2001:db8::/64");
        assert!(live.sg(0, true, &packet));
        assert!(live.sg(1, false, &packet));
        live.rules[1][0]["cidrIpv6"] = Value::Null;
        live.rules[1][0]["prefixListId"] = json!("pl-six");
        live.prefixes[1] = vec![json!({"prefixListId":"pl-six","cidrSet":["2001:db8::/64"]})];
        assert!(live.sg(1, false, &packet));
        live.prefixes[1][0]["cidrSet"] = json!(["2001:db8:9::/64"]);
        assert!(!live.sg(1, false, &packet));
        let acl_rules = json!({"entrySet":[
            {"ruleNumber":10,"egress":false,"protocol":"-1","ruleAction":"deny","cidrBlock":"0.0.0.0/0"},
            {"ruleNumber":100,"egress":false,"protocol":"17","ruleAction":"allow","ipv6CidrBlock":"::/0","portRange":{"from":8081,"to":8081}}
        ]});
        assert!(acl(Some(&acl_rules), false, a, &packet));
        assert!(!acl(Some(&acl_rules), true, b, &packet));
        let echo = icmp6(a, b, 128, 0, b"echo");
        let echo = Packet::parse(&echo).unwrap();
        let rule = json!({"ipProtocol":"58","fromPort":128,"toPort":0});
        assert!(transport_rule(&rule, "ipProtocol", &echo));
        assert!(!transport_rule(
            &json!({"ipProtocol":"58","fromPort":129,"toPort":0}),
            "ipProtocol",
            &echo
        ));
        assert!(!transport_rule(
            &json!({"ipProtocol":"1","fromPort":-1,"toPort":-1}),
            "ipProtocol",
            &echo
        ));
        live.rules[1] = vec![
            json!({"groupId":"sg-target","isEgress":false,"ipProtocol":"17","fromPort":8081,"toPort":8081,"cidrIpv6":"::/0"}),
            json!({"groupId":"sg-target","isEgress":true,"ipProtocol":"-1","cidrIpv6":"::/0"}),
        ];
        assert!(live.untracked(1, false, &packet));
        live.rules[1][1]["cidrIpv6"] = json!("2001:db8::/64");
        assert!(!live.untracked(1, false, &packet));
    }
}
