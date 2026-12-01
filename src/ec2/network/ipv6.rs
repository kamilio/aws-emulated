//! Private IPv6 forwarding and neighbor discovery for the per-guest router.
use super::*;
use std::net::Ipv6Addr;

const GATEWAY: Ipv6Addr = Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1);
const ROUTER_MAC: [u8; 6] = [2, 0, 0, 0, 0, 1];

pub(super) fn forward(
    registry: &Mutex<HashMap<String, Peer>>,
    policy: &Policy,
    source: &Peer,
    frame: &[u8],
) {
    let Some(ip) = packet::Ip::parse(frame) else {
        return;
    };
    let peers = registry
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .values()
        .cloned()
        .collect::<Vec<_>>();
    let peers = match policy.addresses(&peers) {
        Ok(peers) => peers,
        Err(error) => {
            tracing::error!(%error, "Cannot read EC2 IPv6 addresses");
            return;
        }
    };
    if ip.protocol == 58 && ip.body.first() == Some(&135) {
        neighbor(source, &peers, frame);
        return;
    }
    if ip.source.is_unspecified() || ip.source.is_multicast() || ip.destination.is_multicast() {
        return;
    }
    let target = match policy.target(source, &peers, ip.destination) {
        Ok(Some(target)) => target,
        Ok(None) => return,
        Err(error) => {
            tracing::error!(%error, "Cannot read EC2 IPv6 route");
            return;
        }
    };
    let peers = peers
        .into_iter()
        .filter(|peer| peer.scope == source.scope || peer.scope == target.scope)
        .collect::<Vec<_>>();
    for mut frame in policy.frames(source, Some(&target), true, frame, &peers) {
        frame[..6].copy_from_slice(&target.mac);
        let _ = target.incoming.try_send(frame);
    }
}

fn neighbor(source: &Peer, peers: &[Peer], frame: &[u8]) {
    let Some(packet) = packet::Packet::parse(frame) else {
        return;
    };
    let ip = packet.ip;
    // RFC 4861: NS must be unfragmented, hop limit 255, code zero,
    // with a non-multicast target and well-formed link-layer options.
    if ip.header[7] != 255 || ip.body.len() < 24 || ip.body[1] != 0 {
        return;
    }
    let target = Ipv6Addr::from(<[u8; 16]>::try_from(&ip.body[8..24]).expect("target"));
    if target.is_multicast() || target.is_unspecified() {
        return;
    }
    let octets = target.octets();
    let solicited = Ipv6Addr::new(
        0xff02,
        0,
        0,
        0,
        0,
        1,
        0xff00 | octets[13] as u16,
        u16::from_be_bytes([octets[14], octets[15]]),
    );
    if ip.destination != target && ip.destination != solicited {
        return;
    }
    let IpAddr::V6(sender) = ip.source else {
        return;
    };
    let dad = sender.is_unspecified();
    if dad && ip.destination != solicited {
        return;
    }
    if !dad
        && !sender.is_unicast_link_local()
        && !peers
            .iter()
            .any(|peer| peer.connection == source.connection && peer.address == ip.source)
    {
        return;
    }
    let mut options = &ip.body[24..];
    while !options.is_empty() {
        if options.len() < 2 {
            return;
        }
        let size = options[1] as usize * 8;
        if size == 0 || size > options.len() {
            return;
        }
        if options[0] == 1 && (dad || size != 8 || options[2..8] != source.mac) {
            return;
        }
        options = &options[size..];
    }
    let mac = if target == GATEWAY {
        ROUTER_MAC
    } else {
        let Some(peer) = peers
            .iter()
            .find(|peer| peer.scope == source.scope && peer.address == target)
        else {
            return;
        };
        // Own addresses pass duplicate address detection without a reply.
        if peer.connection == source.connection {
            return;
        }
        peer.mac
    };
    let destination = if dad {
        Ipv6Addr::new(0xff02, 0, 0, 0, 0, 0, 0, 1)
    } else {
        sender
    };
    let mut reply = vec![0; 86];
    reply[..6].copy_from_slice(&if dad {
        [0x33, 0x33, 0, 0, 0, 1]
    } else {
        source.mac
    });
    reply[6..12].copy_from_slice(&mac);
    reply[12..14].copy_from_slice(&[0x86, 0xdd]);
    reply[14] = 0x60;
    reply[18..20].copy_from_slice(&32u16.to_be_bytes());
    reply[20] = 58;
    reply[21] = 255;
    reply[22..38].copy_from_slice(&target.octets());
    reply[38..54].copy_from_slice(&destination.octets());
    reply[54] = 136;
    reply[58] = (if target == GATEWAY { 0x80 } else { 0 }) | if dad { 0x20 } else { 0x60 };
    reply[62..78].copy_from_slice(&target.octets());
    reply[78..80].copy_from_slice(&[2, 1]);
    reply[80..86].copy_from_slice(&mac);
    let sum = packet::transport_checksum(target.into(), destination.into(), 58, &reply[54..])
        .expect("IPv6 checksum");
    reply[56..58].copy_from_slice(&sum.to_be_bytes());
    let _ = source.incoming.try_send(reply);
}

#[cfg(test)]
mod tests {
    use super::super::{
        packet::tests::{icmp6, ipv6_udp},
        tests::{peer, policy},
    };
    use super::*;
    use crate::ec2::save;

    #[test]
    fn neighbor_discovery_checks_ownership_scope_hop_limit_and_dad() {
        let (source, mut replies) = peer("10.96.0.4", [2, 0, 0, 0, 0, 4]);
        let (mut target, _) = peer("10.96.1.4", [2, 0, 0, 0, 0, 5]);
        target.address = "2001:db8::5".parse().unwrap();
        let request = |sender: &str, target: &str| {
            let target = target.parse::<Ipv6Addr>().unwrap();
            let mut payload = target.octets().to_vec();
            if sender != "::" {
                payload.extend_from_slice(&[1, 1]);
                payload.extend_from_slice(&source.mac);
            }
            let mut frame = icmp6(sender.parse().unwrap(), target.into(), 135, 0, &payload);
            frame[21] = 255;
            frame[6..12].copy_from_slice(&source.mac);
            frame
        };
        let valid = request("fe80::4", "fe80::1");
        neighbor(&source, &[target.clone()], &valid);
        let reply = replies.try_recv().unwrap();
        let parsed = packet::Packet::parse(&reply).unwrap();
        assert_eq!(parsed.ip.source, GATEWAY);
        assert_eq!(parsed.ip.destination, "fe80::4".parse::<IpAddr>().unwrap());
        assert_eq!(parsed.ip.body[0], 136);
        let mut invalid = valid.clone();
        invalid[21] = 64;
        neighbor(&source, &[target.clone()], &invalid);
        assert!(replies.try_recv().is_err());
        neighbor(
            &source,
            &[target.clone()],
            &request("2001:db8::99", "fe80::1"),
        );
        assert!(replies.try_recv().is_err());
        let direct = request("fe80::4", "2001:db8::5");
        neighbor(&source, &[target.clone()], &direct);
        assert!(replies.try_recv().is_ok());
        let original = target.scope.clone();
        target.scope.0 = "000000000001".into();
        neighbor(&source, &[target.clone()], &direct);
        assert!(replies.try_recv().is_err());
        target.scope = original;
        let mut dad = request("::", "2001:db8::5");
        dad[38..54].copy_from_slice(&"ff02::1:ff00:5".parse::<Ipv6Addr>().unwrap().octets());
        dad[56..58].fill(0);
        let sum = packet::transport_checksum(
            "::".parse().unwrap(),
            "ff02::1:ff00:5".parse().unwrap(),
            58,
            &dad[54..],
        )
        .unwrap();
        dad[56..58].copy_from_slice(&sum.to_be_bytes());
        neighbor(&source, &[target.clone()], &dad);
        assert_eq!(
            packet::Packet::parse(&replies.try_recv().unwrap())
                .unwrap()
                .ip
                .destination,
            "ff02::1".parse::<IpAddr>().unwrap()
        );
        target.connection = source.connection;
        neighbor(&source, &[target], &dad);
        assert!(replies.try_recv().is_err());
    }

    #[test]
    fn ipv6_forwarding_requires_assignments_and_isolates_unrelated_vpcs() {
        let (source, _) = peer("10.96.0.4", [2, 0, 0, 0, 0, 4]);
        let (target, mut received) = peer("10.96.1.4", [2, 0, 0, 0, 0, 5]);
        let (policy, root) = policy(&[&source, &target]);
        let ctx = Context {
            account: source.scope.0.clone(),
            region: source.scope.1.clone(),
            endpoint: String::new(),
            access_key: String::new(),
            identity: None,
        };
        let a: IpAddr = "2001:db8::4".parse().unwrap();
        let b: IpAddr = "2001:db8::5".parse().unwrap();
        {
            let db = policy.store.lock().unwrap();
            for (peer, address) in [(&source, a), (&target, b)] {
                save(&db, &ctx, "network-interface", &peer.interface, &json!({"groupSet":[{"groupId":"sg-all"}],"privateIpAddressesSet":[{"privateIpAddress":peer.address.to_string()}],"ipv6AddressesSet":[{"ipv6Address":address.to_string()}]})).unwrap();
            }
            for (id, egress) in [("in6", false), ("out6", true)] {
                save(&db, &ctx, "security-group-rule", id, &json!({"groupId":"sg-all","isEgress":egress,"ipProtocol":"-1","cidrIpv6":"::/0"})).unwrap();
            }
        }
        let mut frame = ipv6_udp(a, b, 100);
        frame[6..12].copy_from_slice(&source.mac);
        let registry = Mutex::new(HashMap::from([
            ("source".into(), source.clone()),
            ("target".into(), target.clone()),
        ]));
        forward(&registry, &policy, &source, &frame);
        assert_eq!(received.try_recv().unwrap()[14..], frame[14..]);
        let mut spoof = ipv6_udp("2001:db8::99".parse().unwrap(), b, 100);
        spoof[6..12].copy_from_slice(&source.mac);
        forward(&registry, &policy, &source, &spoof);
        assert!(received.try_recv().is_err());
        registry.lock().unwrap().get_mut("target").unwrap().scope.2 = "vpc-other".into();
        forward(&registry, &policy, &source, &frame);
        assert!(received.try_recv().is_err());
        drop(policy);
        std::fs::remove_dir_all(root).unwrap();
    }
}
