use super::{
    Peer,
    packet::{Fragments, Ipv4, Packet, Transport},
};
use crate::ec2::{endpoints, list, load};
use aws_mock::{Context, Error, Store};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    net::Ipv4Addr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use uuid::Uuid;

#[derive(Clone, Copy, Eq, Hash, PartialEq)]
struct Key {
    local: Uuid,
    remote: Uuid,
    transport: Transport,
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
    fragments: HashMap<(Uuid, Uuid, u8, u16), Fragments>,
    swept: Instant,
}
impl State {
    fn new() -> Self {
        Self {
            active: HashSet::new(),
            flows: HashMap::new(),
            fragments: HashMap::new(),
            swept: Instant::now(),
        }
    }
    fn sweep(&mut self, now: Instant) {
        if now.saturating_duration_since(self.swept) >= Duration::from_secs(1) {
            self.flows.retain(|_, flow| flow.expires > now);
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
        let key = Key {
            local: peers[index].connection,
            remote: peers[1 - index].connection,
            transport: if egress {
                packet.transport
            } else {
                packet.transport.reverse()
            },
        };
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
                    432000
                }
            }
            17 => {
                let direction = usize::from(egress);
                flow.udp[direction] = flow.udp[direction].saturating_add(1).min(2);
                if flow.udp == [2, 2] { 180 } else { 30 }
            }
            1 => 30,
            _ => 600,
        };
        flow.expires = now + Duration::from_secs(seconds);
        self.flows.insert(key, flow);
        true
    }
}

pub(super) struct Policy {
    store: Arc<Store>,
    state: Mutex<State>,
}
impl Policy {
    pub fn new(store: Arc<Store>) -> Self {
        Self {
            store,
            state: Mutex::new(State::new()),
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
            .retain(|key, _| key.local != connection && key.remote != connection);
        state
            .fragments
            .retain(|(source, target, _, _), _| *source != connection && *target != connection);
    }
    pub fn frames(&self, source: &Peer, target: &Peer, frame: &[u8]) -> Vec<Vec<u8>> {
        let now = Instant::now();
        let Some(ip) = Ipv4::parse(frame) else {
            return vec![];
        };
        let (assembled, frames) = if ip.fragmented() {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !state.active.contains(&source.connection)
                || !state.active.contains(&target.connection)
            {
                return vec![];
            }
            state.sweep(now);
            let key = (source.connection, target.connection, ip.protocol, ip.id);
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
                Err(()) => {
                    state.fragments.remove(&key);
                    return vec![];
                }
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
        let live = match Live::load(&self.store, source, target) {
            Ok(live) => live,
            Err(error) => {
                tracing::error!(%error,"Cannot read EC2 packet policy");
                return vec![];
            }
        };
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // A peer cloned before link teardown must not recreate the old state.
        if !state.active.contains(&source.connection) || !state.active.contains(&target.connection)
        {
            return vec![];
        }
        state.sweep(now);
        // Each ENI observes only packets that reach it. An outgoing packet can
        // be tracked at its source even when an ACL or destination group drops it.
        if !state.admit([source, target], true, &packet, &live, 0, now)
            || !live.acls(&packet)
            || !state.admit([source, target], false, &packet, &live, 1, now)
        {
            return vec![];
        }
        if frames.is_empty() {
            vec![assembled]
        } else {
            frames
        }
    }
}

struct Live {
    rules: Vec<Value>,
    groups: [Vec<String>; 2],
    acl: [Option<Value>; 2],
    same_subnet: bool,
    prefixes: Vec<Value>,
    account: String,
    vpc: String,
}
impl Live {
    fn load(store: &Store, source: &Peer, target: &Peer) -> Result<Self, Error> {
        let ctx = Context {
            account: source.scope.0.clone(),
            region: source.scope.1.clone(),
            endpoint: String::new(),
            access_key: String::new(),
            identity: None,
        };
        let db = store.lock()?;
        let mut groups = [vec![], vec![]];
        for (index, peer) in [source, target].iter().enumerate() {
            let interface = load(&db, &ctx, "network-interface", &peer.interface)?;
            groups[index] = interface["groupSet"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|group| group["groupId"].as_str().map(str::to_owned))
                .collect();
        }
        let rules = list(&db, &ctx, "security-group-rule")?
            .into_iter()
            .filter(|rule| groups.iter().flatten().any(|id| rule["groupId"] == *id))
            .collect::<Vec<_>>();
        let prefixes = if rules.iter().any(|rule| rule.get("prefixListId").is_some()) {
            endpoints::control(&db, &ctx, "DescribePrefixLists", &json!({}))?["prefixListSet"]
                .as_array()
                .cloned()
                .unwrap_or_default()
        } else {
            vec![]
        };
        let mut acl = [None, None];
        let same_subnet = source.subnet == target.subnet;
        if !same_subnet {
            let rows = list(&db, &ctx, "network-acl")?;
            for (index, peer) in [source, target].iter().enumerate() {
                acl[index] = rows
                    .iter()
                    .find(|acl| {
                        acl["vpcId"] == source.scope.2
                            && acl["associationSet"]
                                .as_array()
                                .into_iter()
                                .flatten()
                                .any(|association| association["subnetId"] == peer.subnet)
                    })
                    .cloned();
            }
        }
        Ok(Self {
            rules,
            groups,
            acl,
            same_subnet,
            prefixes,
            account: ctx.account,
            vpc: source.scope.2.clone(),
        })
    }
    fn sg(&self, index: usize, egress: bool, packet: &Packet<'_>) -> bool {
        let address = if egress {
            packet.ip.destination
        } else {
            packet.ip.source
        };
        self.rules.iter().any(|rule| {
            self.groups[index].iter().any(|id| rule["groupId"] == *id)
                && rule["isEgress"] == egress
                && transport_rule(rule, "ipProtocol", packet)
                && (contains(&rule["cidrIpv4"], address)
                    || (rule["referencedGroupInfo"].is_object()
                        && rule["referencedGroupInfo"]["userId"]
                            .as_str()
                            .is_none_or(|id| id == self.account)
                        && rule["referencedGroupInfo"]["vpcId"]
                            .as_str()
                            .is_none_or(|id| id == self.vpc)
                        && self.groups[1 - index]
                            .iter()
                            .any(|id| rule["referencedGroupInfo"]["groupId"] == *id))
                    || self.prefixes.iter().any(|prefix| {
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
            self.rules.iter().any(|rule| {
                self.groups[index].iter().any(|id| rule["groupId"] == *id)
                    && rule["isEgress"] == direction
                    && rule["cidrIpv4"]
                        .as_str()
                        .and_then(|value| value.parse::<ipnet::Ipv4Net>().ok())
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
fn contains(value: &Value, address: Ipv4Addr) -> bool {
    value
        .as_str()
        .and_then(|value| value.parse::<ipnet::Ipv4Net>().ok())
        .is_some_and(|range| range.contains(&address))
}
fn protocol(value: &Value) -> Option<i16> {
    match value.as_str()? {
        "tcp" => Some(6),
        "udp" => Some(17),
        "icmp" => Some(1),
        "icmpv6" => Some(58),
        value => value.parse().ok(),
    }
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
        1 => {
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
fn acl(acl: Option<&Value>, egress: bool, address: Ipv4Addr, packet: &Packet<'_>) -> bool {
    let Some(acl) = acl else {
        return false;
    };
    acl["entrySet"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|rule| {
            rule["egress"] == egress
                && contains(&rule["cidrBlock"], address)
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
    fn live() -> Live {
        Live {
            rules: vec![
                json!({"groupId":"sg-source", "isEgress":true, "ipProtocol":"-1", "cidrIpv4":"0.0.0.0/0"}),
                json!({"groupId":"sg-target", "isEgress":false, "ipProtocol":"17", "fromPort":8081, "toPort":8081, "cidrIpv4":"10.96.0.0/24"}),
            ],
            groups: [vec!["sg-source".into()], vec!["sg-target".into()]],
            acl: [None, None],
            same_subnet: true,
            prefixes: vec![],
            account: "123456789012".into(),
            vpc: "vpc-one".into(),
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
        live.rules.clear();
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
        live.rules[1]["cidrIpv4"] = json!("0.0.0.0/0");
        live.rules.push(json!({"groupId":"sg-target","isEgress":true,"ipProtocol":"udp","fromPort":0,"toPort":65535,"cidrIpv4":"0.0.0.0/0"}));
        let bytes = request(&peers, 40000);
        let packet = Packet::parse(&bytes).unwrap();
        assert!(state.admit(pair, true, &packet, &live, 0, now));
        assert!(state.admit(pair, false, &packet, &live, 1, now));
        assert!(state.flows.values().any(|flow| !flow.tracked));
        live.rules.remove(1);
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
        live.rules.clear();
        assert!(!state.admit(pair, true, &packet, &live, 0, now + Duration::from_secs(31)));
        let mut live = self::live();
        let bytes = frame(peers[1].address, peers[0].address, 17, &udp(8081, 40000, 8));
        let reply = Packet::parse(&bytes).unwrap();
        for _ in 0..2 {
            assert!(state.admit(pair, true, &packet, &live, 0, now));
            assert!(state.admit(pair, false, &reply, &live, 0, now));
        }
        live.rules.clear();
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
            (peers[0].connection, peers[1].connection, 17, 1),
            Fragments::new(now),
        );
        state.sweep(now + Duration::from_secs(213));
        assert!(state.flows.is_empty() && state.fragments.is_empty());
    }
    #[test]
    fn rules_match_ports_cidrs_groups_prefixes_and_protocols() {
        let peers = peers();
        let bytes = request(&peers, 40000);
        let packet = Packet::parse(&bytes).unwrap();
        let mut live = live();
        assert!(live.sg(1, false, &packet));
        live.rules[1]["fromPort"] = json!(8082);
        assert!(!live.sg(1, false, &packet));
        live.rules[1]["fromPort"] = json!(8081);
        live.rules[1]["cidrIpv4"] = json!("10.97.0.0/16");
        assert!(!live.sg(1, false, &packet));
        live.rules[1]["referencedGroupInfo"] =
            json!({"groupId":"sg-source","userId":live.account,"vpcId":live.vpc});
        assert!(live.sg(1, false, &packet));
        live.groups[0] = vec!["sg-other".into()];
        assert!(!live.sg(1, false, &packet));
        live.rules[1]["prefixListId"] = json!("pl-one");
        live.prefixes
            .push(json!({"prefixListId":"pl-one","cidrSet":["10.96.0.0/24"]}));
        assert!(live.sg(1, false, &packet));
        live.rules[1]["ipProtocol"] = json!("tcp");
        assert!(!live.sg(1, false, &packet));
        live.rules[1]["ipProtocol"] = json!("udp");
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
        live.rules.clear();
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
        live.rules.clear();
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
        assert!(policy.frames(&peers[0], &peers[1], &bytes).is_empty());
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
        assert!(policy.frames(&peers[0], &peers[1], &bytes).is_empty());
        {
            let db = policy.store.lock().unwrap();
            crate::ec2::save(&db, &ctx, "security-group-rule", "in", &json!({"groupId":"sg-all", "isEgress":false, "ipProtocol":"17", "fromPort":8081,"toPort":8081,"cidrIpv4":"10.96.0.0/16"})).unwrap();
        }
        assert_eq!(
            policy.frames(&peers[0], &peers[1], &bytes),
            vec![bytes.clone()]
        );
        let first = fragment(&bytes, 0, 8);
        assert!(policy.frames(&peers[0], &peers[1], &first).is_empty());
        assert_eq!(policy.state.lock().unwrap().fragments.len(), 1);
        // AMI capture can release a link while it owns the SQLite transaction.
        {
            let _db = policy.store.lock().unwrap();
            policy.remove(peers[0].connection);
        }
        assert!(policy.frames(&peers[0], &peers[1], &bytes).is_empty());
        assert!(policy.frames(&peers[0], &peers[1], &first).is_empty());
        let state = policy.state.lock().unwrap();
        assert!(state.flows.is_empty() && state.fragments.is_empty());
        drop(state);
        drop(policy);
        std::fs::remove_dir_all(root).unwrap();
    }
}
