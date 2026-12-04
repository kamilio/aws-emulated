//! Private guest Ethernet forwarding, without host bridges or guest agents.
use super::*;
mod ipv6;
mod packet;
mod policy;
use policy::Policy;
use std::{
    collections::HashMap,
    net::{IpAddr, Ipv4Addr},
    sync::{Arc, Mutex},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    process::Command,
    sync::mpsc,
    task::JoinHandle,
};

#[derive(Clone)]
struct Peer {
    connection: uuid::Uuid,
    interface: String,
    subnet: String,
    scope: (String, String, String),
    address: IpAddr,
    mac: [u8; 6],
    range: ipnet::IpNet,
    gateway: Ipv4Addr,
    dns: Ipv4Addr,
    host: std::net::IpAddr,
    incoming: mpsc::Sender<Vec<u8>>,
}

pub(super) struct Network {
    policy: Arc<Policy>,
    peers: Arc<Mutex<HashMap<String, Peer>>>,
}

pub(super) struct Link {
    policy: Arc<Policy>,
    connection: uuid::Uuid,
    peers: Arc<Mutex<HashMap<String, Peer>>>,
    id: String,
    incoming: mpsc::Sender<Vec<u8>>,
    worker: JoinHandle<()>,
}
impl Drop for Link {
    fn drop(&mut self) {
        self.worker.abort();
        let mut peers = self
            .peers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if peers
            .get(&self.id)
            .is_some_and(|peer| peer.incoming.same_channel(&self.incoming))
        {
            peers.remove(&self.id);
        }
        drop(peers);
        self.policy.remove(self.connection);
    }
}

impl Network {
    pub(crate) fn flow_logs(&self) -> Arc<super::flow_logs::Recorder> { self.policy.flow_logs.clone() }
    pub fn new(store: Arc<aws_mock::Store>) -> Self {
        Self {
            policy: Arc::new(Policy::new(store)),
            peers: Arc::new(Mutex::new(HashMap::new())),
        }
    }
    pub fn invalidate_address(&self, ctx: &Context, interface: &str, address: IpAddr) {
        let connections = self
            .peers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .filter(|peer| {
                peer.scope.0 == ctx.account
                    && peer.scope.1 == ctx.region
                    && peer.interface == interface
            })
            .map(|peer| peer.connection)
            .collect::<Vec<_>>();
        for connection in connections {
            self.policy.invalidate_address(connection, address);
        }
    }
    pub async fn connect(
        &self,
        ctx: &Context,
        instance: &Value,
        attrs: &Value,
        vpc: &Value,
        host: std::net::IpAddr,
        command: &mut Command,
    ) -> Result<Link, Error> {
        // QEMU uses separate character devices for capture, backend reinjection,
        // and delivery to the NIC. Its framing is a big-endian u32 byte length.
        let capture = TcpListener::bind(("127.0.0.1", 0))
            .await
            .map_err(io_error)?;
        let upstream = TcpListener::bind(("127.0.0.1", 0))
            .await
            .map_err(io_error)?;
        let returning = TcpListener::bind(("127.0.0.1", 0))
            .await
            .map_err(io_error)?;
        let incoming = TcpListener::bind(("127.0.0.1", 0))
            .await
            .map_err(io_error)?;
        for (id, listener) in [
            ("vpc-capture", &capture),
            ("vpc-upstream", &upstream),
            ("vpc-incoming", &incoming),
            ("vpc-returning", &returning),
        ] {
            command.arg("-chardev").arg(format!(
                "socket,id={id},host=127.0.0.1,port={}",
                listener.local_addr().map_err(io_error)?.port()
            ));
        }
        command.args([
            "-chardev",
            "null,id=vpc-drop",
            "-chardev",
            "null,id=vpc-return-drop",
            // RX walks the filter list backwards. Capture runs first; if its
            // connection fails, the null sink prevents leaking private packets
            // into the host network. Backend reinjection starts after that sink.
            "-object",
            "filter-redirector,id=vpc-upstream,netdev=net0,queue=rx,indev=vpc-upstream",
            "-object",
            "filter-redirector,id=vpc-drop,netdev=net0,queue=rx,outdev=vpc-drop",
            "-object",
            "filter-redirector,id=vpc-capture,netdev=net0,queue=rx,outdev=vpc-capture",
            "-object",
            "filter-redirector,id=vpc-returning,netdev=net0,queue=tx,outdev=vpc-returning",
            "-object",
            "filter-redirector,id=vpc-return-drop,netdev=net0,queue=tx,outdev=vpc-return-drop",
            "-object",
            "filter-redirector,id=vpc-incoming,netdev=net0,queue=tx,indev=vpc-incoming",
        ]);
        let (sender, mut receiver) = mpsc::channel::<Vec<u8>>(256);
        let mac = text(&instance["networkInterfaceSet"][0], "macAddress")
            .split(':')
            .map(|byte| u8::from_str_radix(byte, 16))
            .collect::<Result<Vec<_>, _>>()
            .map_err(io_error)?;
        let connection = uuid::Uuid::new_v4();
        let source = Peer {
            connection,
            interface: required(&instance["networkInterfaceSet"][0], "networkInterfaceId")?
                .to_owned(),
            subnet: required(instance, "subnetId")?.to_owned(),
            scope: (
                ctx.account.clone(),
                ctx.region.clone(),
                required(instance, "vpcId")?.to_owned(),
            ),
            address: required(instance, "privateIpAddress")?
                .parse()
                .map_err(io_error)?,
            mac: mac
                .try_into()
                .map_err(|_| Error::internal("Invalid guest MAC address"))?,
            range: cidr(required(vpc, "cidrBlock")?)?.into(),
            gateway: required(attrs, "gateway")?.parse().map_err(io_error)?,
            dns: required(attrs, "dns")?.parse().map_err(io_error)?,
            host,
            incoming: sender.clone(),
        };
        let id = required(instance, "instanceId")?.to_owned();
        self.policy.add(connection);
        self.peers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(id.clone(), source.clone());
        let peers = self.peers.clone();
        let policy = self.policy.clone();
        let worker_id = id.clone();
        let worker = tokio::spawn(async move {
            let run = async {
                let (mut captured, _) = capture.accept().await?;
                let (mut backend, _) = upstream.accept().await?;
                let (mut guest, _) = incoming.accept().await?;
                let (mut returned, _) = returning.accept().await?;
                drop((capture, upstream, incoming, returning));
                // A separate reader keeps partial TCP frames intact when a
                // packet arrives for the NIC while capture is still reading.
                let reader = async {
                    loop {
                        let packet = receive(&mut captured).await?;
                        if !forward(&peers, &policy, &source, &packet) {
                            for packet in backend_frames(&peers, &policy, &source, &packet, true) {
                                send(&mut backend, &packet).await?;
                            }
                        }
                    }
                };
                let replies = async {
                    loop {
                        let packet = receive(&mut returned).await?;
                        for packet in backend_frames(&peers, &policy, &source, &packet, false) {
                            let _ = source.incoming.try_send(packet);
                        }
                    }
                };
                let writer = async {
                    while let Some(packet) = receiver.recv().await {
                        send(&mut guest, &packet).await?;
                    }
                    Ok::<(), std::io::Error>(())
                };
                tokio::select! { result = reader => result, result = writer => result, result = replies => result }
            }
            .await;
            if let Err(error) = run
                && error.kind() != std::io::ErrorKind::UnexpectedEof
            {
                tracing::error!(id=%worker_id,%error,"EC2 guest network stopped");
            }
        });
        Ok(Link {
            policy: self.policy.clone(),
            connection,
            peers: self.peers.clone(),
            id,
            incoming: sender,
            worker,
        })
    }
}

fn io_error(error: impl std::fmt::Display) -> Error {
    Error::internal(format!("EC2 network: {error}"))
}
async fn send(stream: &mut TcpStream, packet: &[u8]) -> std::io::Result<()> {
    stream.write_u32(packet.len() as u32).await?;
    stream.write_all(packet).await
}
async fn receive(stream: &mut TcpStream) -> std::io::Result<Vec<u8>> {
    let length = stream.read_u32().await? as usize;
    if !(14..=65589).contains(&length) {
        return Err(std::io::Error::other("Invalid QEMU Ethernet frame length"));
    }
    let mut packet = vec![0; length];
    stream.read_exact(&mut packet).await?;
    Ok(packet)
}
fn backend_frames(
    peers: &Mutex<HashMap<String, Peer>>,
    policy: &Policy,
    source: &Peer,
    frame: &[u8],
    egress: bool,
) -> Vec<Vec<u8>> {
    // Private IPv6 is handled by our router. ARP and DHCP bootstrap remain local to QEMU.
    if frame.len() < 14 || frame[12..14] == [0x86, 0xdd] {
        return vec![];
    }
    if frame[12..14] != [8, 0] {
        return vec![frame.to_vec()];
    }
    let Some(ip) = packet::Ip::parse(frame) else {
        return vec![];
    };
    let remote = if egress { ip.destination } else { ip.source };
    if remote == source.gateway
        || remote == source.dns
        || remote == source.host
        || remote == Ipv4Addr::new(169, 254, 169, 254)
        || (ip.protocol == 17 && ip.destination == Ipv4Addr::BROADCAST)
    {
        // Removing a hostfwd listener does not close QEMU's established sockets.
        // A moved address must stop reaching its previous guest even on those
        // sockets, while DHCP bootstrap and appliance forwarding remain usable.
        let local = if egress { ip.source } else { ip.destination };
        if (local != source.address || ip.protocol == 6)
            && !local.is_unspecified()
            && local != Ipv4Addr::BROADCAST
        {
            match policy.host_address_allowed(source, &ip, egress) {
                Ok(true) => {}
                Ok(false) => return vec![],
                Err(error) => {
                    tracing::error!(%error, "Cannot read EC2 guest address ownership");
                    return vec![];
                }
            }
        }
        return vec![frame.to_vec()];
    }
    let peers = peers
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .values()
        .filter(|peer| peer.scope == source.scope)
        .cloned()
        .collect::<Vec<_>>();
    match policy.addresses(&peers) {
        Ok(peers) => policy.frames(source, None, egress, frame, &peers),
        Err(error) => {
            tracing::error!(%error, "Cannot read EC2 guest addresses");
            vec![]
        }
    }
}
fn ip(bytes: &[u8]) -> Ipv4Addr {
    Ipv4Addr::new(bytes[0], bytes[1], bytes[2], bytes[3])
}

// Return false only for traffic that still belongs to QEMU's userspace backend.
// Internal destinations with no running peer are dropped, never sent to the host.
fn forward(
    peers: &Mutex<HashMap<String, Peer>>,
    policy: &Policy,
    source: &Peer,
    packet: &[u8],
) -> bool {
    if packet.len() < 14 || packet[6..12] != source.mac {
        return true;
    }
    if packet[12..14] == [0x86, 0xdd] {
        ipv6::forward(peers, policy, source, packet);
        return true;
    }
    let (destination, arp) = match &packet[12..14] {
        [0x08, 0x06] => {
            if packet.len() < 42 || packet[14..22] != [0, 1, 8, 0, 6, 4, 0, 1] {
                return false;
            }
            (ip(&packet[38..42]), true)
        }
        [0x08, 0x00] => {
            if packet.len() < 34 || packet[14] >> 4 != 4 {
                return true;
            }
            let header = (packet[14] & 15) as usize * 4;
            let length = u16::from_be_bytes([packet[16], packet[17]]) as usize;
            if header < 20 || length < header || packet.len() < 14 + length {
                return true;
            }
            (ip(&packet[30..34]), false)
        }
        _ => return false,
    };
    // The explicitly bound host interface still serves bootstrap and AWS APIs,
    // even when it lies inside the VPC range but outside the guest subnet.
    if destination == source.gateway
        || destination == source.dns
        || std::net::IpAddr::V4(destination) == source.host
    {
        return false;
    }
    // Release the peer registry before reading SQLite: instance teardown can
    // remove a link while it owns the database transaction.
    let peers = peers
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .values()
        .cloned()
        .collect::<Vec<_>>();
    let mut peers = peers;
    if !peers
        .iter()
        .any(|peer| peer.connection == source.connection)
    {
        peers.push(source.clone());
    }
    let peers = match policy.addresses(&peers) {
        Ok(peers) => peers,
        Err(error) => {
            tracing::error!(%error, "Cannot read EC2 guest addresses");
            return true;
        }
    };
    if arp {
        let sender = ip(&packet[28..32]);
        if !sender.is_unspecified()
            && !peers
                .iter()
                .any(|peer| peer.connection == source.connection && peer.address == sender)
        {
            return true;
        }
    }
    let target = if arp {
        peers
            .iter()
            .find(|peer| peer.scope == source.scope && peer.address == destination)
            .cloned()
    } else {
        match policy.target(source, &peers, destination.into()) {
            Ok(target) => target,
            Err(error) => {
                tracing::error!(%error, "Cannot read EC2 guest route");
                None
            }
        }
    };
    let Some(target) = target else {
        return source.range.contains(&IpAddr::V4(destination));
    };
    if arp {
        let mut reply = packet[..42].to_vec();
        reply[..6].copy_from_slice(&source.mac);
        reply[6..12].copy_from_slice(&target.mac);
        reply[21] = 2;
        reply[22..28].copy_from_slice(&target.mac);
        reply[28..32].copy_from_slice(&destination.octets());
        reply[32..38].copy_from_slice(&source.mac);
        reply[38..42].copy_from_slice(&packet[28..32]);
        let _ = source.incoming.try_send(reply);
    } else {
        // Only the selected VPCs can identify the original flow endpoints.
        // Unrelated VPCs may legitimately reuse either private address.
        let peers = peers
            .into_iter()
            .filter(|peer| peer.scope == source.scope || peer.scope == target.scope)
            .collect::<Vec<_>>();
        for mut packet in policy.frames(source, Some(&target), true, packet, &peers) {
            packet[..6].copy_from_slice(&target.mac);
            let _ = target.incoming.try_send(packet);
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(super) fn v4(address: IpAddr) -> Ipv4Addr {
        let IpAddr::V4(address) = address else {
            panic!("IPv4 test address")
        };
        address
    }
    pub(super) fn peer(address: &str, mac: [u8; 6]) -> (Peer, mpsc::Receiver<Vec<u8>>) {
        let (incoming, receiver) = mpsc::channel(4);
        (
            Peer {
                connection: uuid::Uuid::new_v4(),
                interface: address.into(),
                subnet: "subnet-test".into(),
                scope: ("123456789012".into(), "us-east-1".into(), "vpc-one".into()),
                address: address.parse().unwrap(),
                mac,
                range: "10.96.0.0/16".parse().unwrap(),
                gateway: "10.96.0.1".parse().unwrap(),
                dns: "10.96.0.2".parse().unwrap(),
                host: "10.96.200.1".parse().unwrap(),
                incoming,
            },
            receiver,
        )
    }
    pub(super) fn policy(peers: &[&Peer]) -> (Policy, std::path::PathBuf) {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join(".work/ec2-policy-units")
            .join(uuid::Uuid::new_v4().to_string());
        let store = Arc::new(aws_mock::Store::open(&root.join("state.sqlite")).unwrap());
        {
            let db = store.lock().unwrap();
            let ctx = Context {
                account: peers[0].scope.0.clone(),
                region: peers[0].scope.1.clone(),
                endpoint: String::new(),
                access_key: String::new(),
                identity: None,
            };
            for peer in peers {
                super::super::save(
                    &db,
                    &ctx,
                    "network-interface",
                    &peer.interface,
                    &json!({"groupSet":[{"groupId":"sg-all"}]}),
                )
                .unwrap();
            }
            for (id, egress) in [("in", false), ("out", true)] {
                super::super::save(&db,&ctx,"security-group-rule",id,&json!({"groupId":"sg-all","ipProtocol":"-1","cidrIpv4":"0.0.0.0/0","isEgress":egress})).unwrap();
            }
        }
        let policy = Policy::new(store);
        for peer in peers {
            policy.add(peer.connection);
        }
        (policy, root)
    }
    pub(super) fn ipv4(source: &Peer, destination: IpAddr) -> Vec<u8> {
        // A complete IPv4/UDP datagram; zero UDP checksum is legal for IPv4.
        let mut packet = vec![0; 42];
        packet[..6].copy_from_slice(&[0x52, 0x55, 10, 96, 0, 1]);
        packet[6..12].copy_from_slice(&source.mac);
        packet[12..14].copy_from_slice(&[8, 0]);
        packet[14] = 0x45;
        packet[17] = 28;
        packet[22] = 64;
        packet[23] = 17;
        packet[26..30].copy_from_slice(&v4(source.address).octets());
        packet[30..34].copy_from_slice(&v4(destination).octets());
        packet[34..42].copy_from_slice(&[0xc0, 0x00, 0x1f, 0x91, 0, 8, 0, 0]);
        let mut sum = packet[14..34]
            .as_chunks::<2>()
            .0
            .iter()
            .map(|word| u16::from_be_bytes(*word) as u32)
            .sum::<u32>();
        while sum >> 16 != 0 {
            sum = (sum & 0xffff) + (sum >> 16);
        }
        packet[24..26].copy_from_slice(&(!(sum as u16)).to_be_bytes());
        packet
    }

    #[test]
    fn forwards_without_nat_and_drops_unknown_or_cross_scope_destinations() {
        let (source, _) = peer("10.96.0.4", [2, 0, 0, 0, 0, 1]);
        let (target, mut received) = peer("10.96.1.4", [2, 0, 0, 0, 0, 2]);
        let (policy, root) = policy(&[&source, &target]);
        let packet = ipv4(&source, target.address);
        let peers = Mutex::new(HashMap::from([("target".to_owned(), target.clone())]));
        assert!(forward(&peers, &policy, &source, &packet));
        let forwarded = received.try_recv().unwrap();
        assert_eq!(forwarded[..6], target.mac);
        assert_eq!(forwarded[6..], packet[6..]);
        for scope in [
            ("222222222222", "us-east-1", "vpc-one"),
            ("123456789012", "us-west-2", "vpc-one"),
            ("123456789012", "us-east-1", "vpc-two"),
        ] {
            peers.lock().unwrap().get_mut("target").unwrap().scope =
                (scope.0.into(), scope.1.into(), scope.2.into());
            assert!(forward(&peers, &policy, &source, &packet));
            assert!(received.try_recv().is_err());
        }
        peers.lock().unwrap().clear();
        assert!(forward(&peers, &policy, &source, &packet));
        for address in [
            "10.96.0.1",
            "10.96.0.2",
            "10.96.200.1",
            "255.255.255.255",
            "192.0.2.10",
        ] {
            assert!(!forward(
                &peers,
                &policy,
                &source,
                &ipv4(&source, address.parse().unwrap())
            ));
        }
        drop(policy);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn answers_arp_and_rejects_spoofed_or_truncated_packets() {
        let (source, mut replies) = peer("10.96.0.4", [2, 0, 0, 0, 0, 1]);
        let (target, mut received) = peer("10.96.0.5", [2, 0, 0, 0, 0, 2]);
        let (policy, root) = policy(&[&source, &target]);
        let peers = Mutex::new(HashMap::from([("target".to_owned(), target.clone())]));
        let mut request = vec![0; 42];
        request[..6].fill(255);
        request[6..12].copy_from_slice(&source.mac);
        request[12..22].copy_from_slice(&[8, 6, 0, 1, 8, 0, 6, 4, 0, 1]);
        request[22..28].copy_from_slice(&source.mac);
        request[28..32].copy_from_slice(&v4(source.address).octets());
        request[38..42].copy_from_slice(&v4(target.address).octets());
        assert!(forward(&peers, &policy, &source, &request));
        let reply = replies.try_recv().unwrap();
        assert_eq!(&reply[..12], &[2, 0, 0, 0, 0, 1, 2, 0, 0, 0, 0, 2]);
        assert_eq!(reply[21], 2);
        assert_eq!(reply[22..28], target.mac);
        assert_eq!(reply[28..32], v4(target.address).octets());
        assert_eq!(reply[32..38], source.mac);
        assert_eq!(reply[38..42], v4(source.address).octets());
        let packet = ipv4(&source, target.address);
        for offset in [6, 26] {
            let mut spoof = packet.clone();
            spoof[offset] ^= 1;
            assert!(forward(&peers, &policy, &source, &spoof));
            assert!(received.try_recv().is_err());
        }
        for length in 0..packet.len() {
            assert!(forward(&peers, &policy, &source, &packet[..length]));
            assert!(received.try_recv().is_err());
        }
        let mut oversized_header = packet;
        oversized_header[14] = 0x4f;
        assert!(forward(&peers, &policy, &source, &oversized_header));
        assert!(received.try_recv().is_err());
        drop(policy);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn host_traffic_requires_live_secondary_ownership_in_both_directions() {
        let (source, _) = peer("10.96.0.4", [2, 0, 0, 0, 0, 1]);
        let (policy, root) = policy(&[&source]);
        let peers = Mutex::new(HashMap::new());
        let mut secondary = source.clone();
        secondary.address = "10.96.0.99".parse().unwrap();
        let mut gateway = source.clone();
        gateway.address = source.gateway.into();
        let outgoing = ipv4(&secondary, source.gateway.into());
        let incoming = ipv4(&gateway, secondary.address);
        let ctx = Context {
            account: source.scope.0.clone(),
            region: source.scope.1.clone(),
            endpoint: String::new(),
            access_key: String::new(),
            identity: None,
        };
        let mut interface = json!({"privateIpAddressesSet":[{"privateIpAddress":source.address.to_string()}],"sourceDestCheck":true});
        let db = rusqlite::Connection::open(root.join("state.sqlite")).unwrap();
        let save = |interface: &Value| {
            super::super::save(&db, &ctx, "network-interface", &source.interface, interface)
                .unwrap()
        };
        save(&interface);
        for (frame, egress) in [(&outgoing, true), (&incoming, false)] {
            assert!(backend_frames(&peers, &policy, &source, frame, egress).is_empty());
        }
        interface["privateIpAddressesSet"]
            .as_array_mut()
            .unwrap()
            .push(json!({"privateIpAddress":secondary.address.to_string()}));
        save(&interface);
        assert_eq!(
            backend_frames(&peers, &policy, &source, &outgoing, true),
            vec![outgoing.clone()]
        );
        assert_eq!(
            backend_frames(&peers, &policy, &source, &incoming, false),
            vec![incoming.clone()]
        );
        interface["privateIpAddressesSet"]
            .as_array_mut()
            .unwrap()
            .pop();
        save(&interface);
        assert!(backend_frames(&peers, &policy, &source, &outgoing, true).is_empty());
        assert!(backend_frames(&peers, &policy, &source, &incoming, false).is_empty());
        interface["sourceDestCheck"] = json!(false);
        save(&interface);
        assert_eq!(
            backend_frames(&peers, &policy, &source, &outgoing, true),
            vec![outgoing]
        );
        drop(db);
        drop(policy);
        std::fs::remove_dir_all(root).unwrap();
    }
}
