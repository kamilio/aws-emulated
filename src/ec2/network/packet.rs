use std::{
    collections::BTreeMap,
    net::{IpAddr, Ipv6Addr},
    time::{Duration, Instant},
};

pub(super) fn checksum(bytes: &[u8]) -> u16 {
    let (words, tail) = bytes.as_chunks::<2>();
    let mut sum = words
        .iter()
        .map(|word| u16::from_be_bytes(*word) as u32)
        .sum::<u32>();
    if let Some(byte) = tail.first() {
        sum += (*byte as u32) << 8;
    }
    while sum >> 16 != 0 {
        sum = (sum & 0xffff) + (sum >> 16);
    }
    !(sum as u16)
}

pub(super) fn transport_checksum(
    source: IpAddr,
    destination: IpAddr,
    protocol: u8,
    body: &[u8],
) -> Option<u16> {
    let mut pseudo = [0u8; 40];
    let length = match (source, destination) {
        (IpAddr::V4(source), IpAddr::V4(destination)) => {
            pseudo[..4].copy_from_slice(&source.octets());
            pseudo[4..8].copy_from_slice(&destination.octets());
            pseudo[9] = protocol;
            pseudo[10..12].copy_from_slice(&(body.len() as u16).to_be_bytes());
            12
        }
        (IpAddr::V6(source), IpAddr::V6(destination)) => {
            pseudo[..16].copy_from_slice(&source.octets());
            pseudo[16..32].copy_from_slice(&destination.octets());
            pseudo[32..36].copy_from_slice(&(body.len() as u32).to_be_bytes());
            pseudo[39] = protocol;
            40
        }
        _ => return None,
    };
    // Both pseudo-headers have even length, so their sums can be folded with
    // the payload sum without copying the payload or changing odd-byte padding.
    let mut sum = u32::from(!checksum(&pseudo[..length])) + u32::from(!checksum(body));
    while sum >> 16 != 0 {
        sum = (sum & 0xffff) + (sum >> 16);
    }
    Some(!(sum as u16))
}

pub(super) struct Ip<'a> {
    pub header: &'a [u8],
    pub body: &'a [u8],
    pub protocol: u8,
    pub source: IpAddr,
    pub destination: IpAddr,
    pub id: u32,
    pub offset: usize,
    pub more: bool,
    // IPv6 fragment header and the previous next-header byte, relative to the IP header.
    fragment: Option<(usize, usize)>,
}
impl<'a> Ip<'a> {
    pub fn parse(frame: &'a [u8]) -> Option<Self> {
        if frame.len() >= 54 && frame[12..14] == [0x86, 0xdd] {
            return Self::ipv6(frame);
        }
        if frame.len() < 34 || frame[12..14] != [8, 0] || frame[14] >> 4 != 4 {
            return None;
        }
        let size = u16::from_be_bytes([frame[16], frame[17]]) as usize;
        let header_size = (frame[14] & 15) as usize * 4;
        if header_size < 20 || size < header_size || frame.len() < 14 + size {
            return None;
        }
        let header = &frame[14..14 + header_size];
        if checksum(header) != 0 {
            return None;
        }
        let flags = u16::from_be_bytes([header[6], header[7]]);
        let offset = (flags as usize & 0x1fff) * 8;
        let more = flags & 0x2000 != 0;
        let body = &frame[14 + header_size..14 + size];
        if flags & 0x8000 != 0
            || (flags & 0x4000 != 0 && (more || offset != 0))
            || (more && (body.is_empty() || !body.len().is_multiple_of(8)))
            || offset + body.len() > 65535 - header_size
        {
            return None;
        }
        Some(Self {
            header,
            body,
            protocol: header[9],
            source: super::ip(&header[12..16]).into(),
            destination: super::ip(&header[16..20]).into(),
            id: u16::from_be_bytes([header[4], header[5]]) as u32,
            offset,
            more,
            fragment: None,
        })
    }
    fn ipv6(frame: &'a [u8]) -> Option<Self> {
        let bytes = &frame[14..];
        let size = 40 + u16::from_be_bytes([bytes[4], bytes[5]]) as usize;
        if bytes[0] >> 4 != 6 || bytes.len() < size {
            return None;
        }
        let bytes = &bytes[..size];
        let mut next = 6;
        let mut offset = 40;
        let mut protocol = bytes[next];
        let mut fragment = None;
        let mut id = 0;
        let mut start = 0;
        let mut more = false;
        // Bound extension traversal; routing headers (including source routing),
        // AH/ESP and jumbograms are not interpreted as ordinary transport traffic.
        for _ in 0..8 {
            match protocol {
                0 | 60 => {
                    if protocol == 0 && offset != 40 {
                        return None;
                    }
                    let length = (*bytes.get(offset + 1)? as usize + 1) * 8;
                    let options = bytes.get(offset + 2..offset + length)?;
                    let mut i = 0;
                    while i < options.len() {
                        if options[i] == 0 {
                            i += 1;
                            continue;
                        }
                        let n = *options.get(i + 1)? as usize;
                        // Unknown options whose action bits require discarding are rejected.
                        if options[i] & 0xc0 != 0 || i + 2 + n > options.len() {
                            return None;
                        }
                        i += 2 + n;
                    }
                    next = offset;
                    protocol = bytes[next];
                    offset += length;
                }
                44 => {
                    let header = bytes.get(offset..offset + 8)?;
                    let flags = u16::from_be_bytes([header[2], header[3]]);
                    if header[1] != 0 || flags & 6 != 0 {
                        return None;
                    }
                    start = (flags & 0xfff8) as usize;
                    more = flags & 1 != 0;
                    id = u32::from_be_bytes(header[4..8].try_into().ok()?);
                    fragment = Some((offset, next));
                    protocol = header[0];
                    offset += 8;
                    break;
                }
                43 | 50 | 51 | 59 => return None,
                _ => break,
            }
        }
        if matches!(protocol, 0 | 43 | 44 | 50 | 51 | 59) {
            return None;
        }
        if protocol == 60 && fragment.is_none() {
            return None;
        }
        let body = &bytes[offset..];
        if (more && (body.is_empty() || !body.len().is_multiple_of(8)))
            || start + body.len() + offset - 40 - usize::from(fragment.is_some()) * 8 > 65535
        {
            return None;
        }
        Some(Self {
            header: &bytes[..offset],
            body,
            protocol,
            source: Ipv6Addr::from(<[u8; 16]>::try_from(&bytes[8..24]).ok()?).into(),
            destination: Ipv6Addr::from(<[u8; 16]>::try_from(&bytes[24..40]).ok()?).into(),
            id,
            offset: start,
            more,
            fragment,
        })
    }
    pub fn fragmented(&self) -> bool {
        self.offset != 0 || self.more || self.fragment.is_some()
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(super) struct Transport {
    pub protocol: u8,
    pub source_port: u16,
    pub destination_port: u16,
    pub icmp_id: u16,
}
impl Transport {
    pub fn reverse(self) -> Self {
        Self {
            source_port: self.destination_port,
            destination_port: self.source_port,
            ..self
        }
    }
    pub fn parse(protocol: u8, body: &[u8]) -> Option<Self> {
        let (source_port, destination_port, icmp_id) = match protocol {
            6 | 17 => {
                if body.len() < 4 {
                    return None;
                }
                (
                    u16::from_be_bytes([body[0], body[1]]),
                    u16::from_be_bytes([body[2], body[3]]),
                    0,
                )
            }
            1 | 58 => {
                if body.len() < 8 {
                    return None;
                }
                let reverse = if protocol == 58 {
                    match body[0] {
                        128 => 129,
                        129 => 128,
                        kind => kind,
                    }
                } else {
                    match body[0] {
                        0 => 8,
                        8 => 0,
                        13 => 14,
                        14 => 13,
                        15 => 16,
                        16 => 15,
                        17 => 18,
                        18 => 17,
                        _ => body[0],
                    }
                };
                (
                    body[0] as u16,
                    reverse as u16,
                    u16::from_be_bytes([body[4], body[5]]),
                )
            }
            _ => (0, 0, 0),
        };
        Some(Self {
            protocol,
            source_port,
            destination_port,
            icmp_id,
        })
    }
}

pub(super) struct Packet<'a> {
    pub ip: Ip<'a>,
    pub transport: Transport,
    pub tcp_flags: u8,
    pub sequence: u32,
    pub icmp: Option<(u8, u8)>,
}
impl<'a> Packet<'a> {
    pub fn parse(frame: &'a [u8]) -> Option<Self> {
        let ip = Ip::parse(frame)?;
        if ip.fragmented() {
            return None;
        }
        if (ip.source.is_ipv6() && ip.protocol == 1) || (ip.source.is_ipv4() && ip.protocol == 58) {
            return None;
        }
        let body = ip.body;
        let transport = Transport::parse(ip.protocol, body)?;
        match ip.protocol {
            6 => {
                if body.len() < 20 {
                    return None;
                }
                let header = (body[12] >> 4) as usize * 4;
                if header < 20 || body.len() < header {
                    return None;
                }
            }
            17 => {
                if body.len() < 8
                    || u16::from_be_bytes([body[4], body[5]]) as usize != body.len()
                    || (ip.source.is_ipv6() && body[6..8] == [0, 0])
                {
                    return None;
                }
            }
            1 if checksum(body) != 0 => return None,
            _ => {}
        }
        if matches!(ip.protocol, 6 | 17 | 58)
            && !(ip.source.is_ipv4() && ip.protocol == 17 && body[6..8] == [0, 0])
            && transport_checksum(ip.source, ip.destination, ip.protocol, body)? != 0
        {
            return None;
        }
        Some(Self {
            tcp_flags: if ip.protocol == 6 { body[13] } else { 0 },
            sequence: if ip.protocol == 6 {
                u32::from_be_bytes(body[4..8].try_into().ok()?)
            } else {
                0
            },
            icmp: if matches!(ip.protocol, 1 | 58) {
                Some((body[0], body[1]))
            } else {
                None
            },
            ip,
            transport,
        })
    }
    pub fn trackable(&self) -> bool {
        self.icmp.is_none_or(|(kind, code)| {
            code == 0
                && if self.ip.protocol == 58 {
                    matches!(kind, 128 | 129)
                } else {
                    matches!(kind, 0 | 8 | 13 | 14 | 15 | 16 | 17 | 18)
                }
        })
    }
    pub fn quoted(&self) -> Option<Transport> {
        if self.ip.protocol == 58 {
            if !matches!(self.icmp, Some((1..=4, _))) {
                return None;
            }
            let quote = self.ip.body.get(8..)?;
            if quote.len() < 48
                || quote[0] >> 4 != 6
                || IpAddr::V6(Ipv6Addr::from(<[u8; 16]>::try_from(&quote[8..24]).ok()?))
                    != self.ip.destination
                || IpAddr::V6(Ipv6Addr::from(<[u8; 16]>::try_from(&quote[24..40]).ok()?))
                    != self.ip.source
                || u16::from_be_bytes([quote[4], quote[5]]) < 8
            {
                return None;
            }
            return Transport::parse(quote[6], &quote[40..]);
        }
        if !matches!(self.icmp, Some((3 | 11 | 12, _))) {
            return None;
        }
        let quote = self.ip.body.get(8..)?;
        if quote.len() < 20 || quote[0] >> 4 != 4 {
            return None;
        }
        let size = (quote[0] & 15) as usize * 4;
        if size < 20
            || quote.len() < size + 8
            || checksum(&quote[..size]) != 0
            || (u16::from_be_bytes([quote[2], quote[3]]) as usize) < size + 8
            || quote[6] & 0x1f != 0
            || quote[7] != 0
        {
            return None;
        }
        if super::ip(&quote[12..16]) != self.ip.destination
            || super::ip(&quote[16..20]) != self.ip.source
        {
            return None;
        }
        Transport::parse(quote[9], &quote[size..])
    }
}

pub(super) struct Reassembled {
    pub packet: Vec<u8>,
    pub frames: Vec<Vec<u8>>,
}

pub(super) struct Fragments {
    pub expires: Instant,
    pieces: BTreeMap<usize, Vec<u8>>,
    end: Option<usize>,
    invalid: bool,
}
impl Fragments {
    pub fn new(now: Instant) -> Self {
        Self {
            expires: now + Duration::from_secs(30),
            pieces: BTreeMap::new(),
            end: None,
            invalid: false,
        }
    }
    pub fn insert(&mut self, frame: &[u8]) -> Result<Option<Reassembled>, ()> {
        if self.invalid {
            return Err(());
        }
        let result = self.insert_valid(frame);
        if result.is_err() {
            self.invalid = true;
            self.pieces.clear();
        }
        result
    }
    fn insert_valid(&mut self, frame: &[u8]) -> Result<Option<Reassembled>, ()> {
        let ip = Ip::parse(frame).ok_or(())?;
        let end = ip.offset + ip.body.len();
        if ip.body.is_empty()
            || self
                .end
                .is_some_and(|last| end > last || (!ip.more && last != end))
        {
            return Err(());
        }
        for (start, piece) in &self.pieces {
            let other = Ip::parse(piece).ok_or(())?;
            if ip.source != other.source
                || ip.destination != other.destination
                || ip.protocol != other.protocol
                || ip.id != other.id
                || ip.fragment != other.fragment
                || ip
                    .fragment
                    .is_some_and(|(offset, _)| ip.header[6..offset] != other.header[6..offset])
            {
                return Err(());
            }
            if ip.source.is_ipv4()
                && ip.offset == *start
                && other.body == ip.body
                && other.more == ip.more
            {
                return Ok(None);
            }
            if ip.offset < start + other.body.len() && *start < end {
                return Err(());
            }
        }
        if !ip.more {
            if self
                .pieces
                .iter()
                .any(|(start, piece)| *start + Ip::parse(piece).map_or(0, |v| v.body.len()) > end)
            {
                return Err(());
            }
            self.end = Some(end);
        }
        // Bound bookkeeping as well as payload bytes, and discard Ethernet padding.
        if self.pieces.len() >= 256 {
            return Err(());
        }
        self.pieces.insert(
            ip.offset,
            frame[..14 + ip.header.len() + ip.body.len()].to_vec(),
        );
        let Some(last) = self.end else {
            return Ok(None);
        };
        let mut next = 0;
        for (offset, piece) in &self.pieces {
            if *offset != next {
                return Ok(None);
            }
            next += Ip::parse(piece).ok_or(())?.body.len();
        }
        if next != last {
            return Ok(None);
        }
        let first = &self.pieces[&0];
        let header = Ip::parse(first).ok_or(())?.header.len();
        let first_ip = Ip::parse(first).ok_or(())?;
        let mut assembled;
        if let Some((fragment, previous)) = first_ip.fragment {
            let length = u16::try_from(fragment - 40 + last).map_err(|_| ())?;
            assembled = first[..14 + fragment].to_vec();
            assembled[14 + previous] = first_ip.protocol;
            assembled[18..20].copy_from_slice(&length.to_be_bytes());
        } else {
            let length = u16::try_from(header + last).map_err(|_| ())?;
            assembled = first[..14 + header].to_vec();
            assembled[16..18].copy_from_slice(&length.to_be_bytes());
            assembled[20..22].fill(0);
            assembled[24..26].fill(0);
            let sum = checksum(&assembled[14..]);
            assembled[24..26].copy_from_slice(&sum.to_be_bytes());
        }
        for piece in self.pieces.values() {
            assembled.extend_from_slice(Ip::parse(piece).ok_or(())?.body);
        }
        Ok(Some(Reassembled {
            packet: assembled,
            frames: std::mem::take(&mut self.pieces).into_values().collect(),
        }))
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;

    pub fn frame(source: IpAddr, destination: IpAddr, protocol: u8, body: &[u8]) -> Vec<u8> {
        let (IpAddr::V4(source), IpAddr::V4(destination)) = (source, destination) else {
            let (IpAddr::V6(source), IpAddr::V6(destination)) = (source, destination) else {
                panic!("mixed families")
            };
            let mut frame = vec![0; 54];
            frame[12..14].copy_from_slice(&[0x86, 0xdd]);
            frame[14] = 0x60;
            frame[18..20].copy_from_slice(&(body.len() as u16).to_be_bytes());
            frame[20] = protocol;
            frame[21] = 64;
            frame[22..38].copy_from_slice(&source.octets());
            frame[38..54].copy_from_slice(&destination.octets());
            frame.extend_from_slice(body);
            return frame;
        };
        let mut frame = vec![0; 34];
        frame[12..14].copy_from_slice(&[8, 0]);
        frame[14] = 0x45;
        frame[16..18].copy_from_slice(&((20 + body.len()) as u16).to_be_bytes());
        frame[22] = 64;
        frame[23] = protocol;
        frame[26..30].copy_from_slice(&source.octets());
        frame[30..34].copy_from_slice(&destination.octets());
        header_checksum(&mut frame);
        frame.extend_from_slice(body);
        frame
    }
    fn header_checksum(frame: &mut [u8]) {
        frame[24..26].fill(0);
        let size = (frame[14] & 15) as usize * 4;
        let sum = checksum(&frame[14..14 + size]);
        frame[24..26].copy_from_slice(&sum.to_be_bytes());
    }
    pub fn udp(source: u16, destination: u16, payload: usize) -> Vec<u8> {
        let mut body = vec![0; 8 + payload];
        body[..2].copy_from_slice(&source.to_be_bytes());
        body[2..4].copy_from_slice(&destination.to_be_bytes());
        body[4..6].copy_from_slice(&((8 + payload) as u16).to_be_bytes());
        for (i, byte) in body[8..].iter_mut().enumerate() {
            *byte = i as u8;
        }
        body
    }
    pub fn fragment(frame: &[u8], start: usize, end: usize) -> Vec<u8> {
        let ip = Ip::parse(frame).unwrap();
        let mut part = frame[..34].to_vec();
        part.extend_from_slice(&ip.body[start..end]);
        part[16..18].copy_from_slice(&((20 + end - start) as u16).to_be_bytes());
        let flags = (start / 8) as u16 | if end < ip.body.len() { 0x2000 } else { 0 };
        part[20..22].copy_from_slice(&flags.to_be_bytes());
        header_checksum(&mut part);
        part
    }
    pub fn tcp(
        source: IpAddr,
        destination: IpAddr,
        ports: [u16; 2],
        sequence: u32,
        flags: u8,
    ) -> Vec<u8> {
        let mut body = vec![0; 20];
        body[..2].copy_from_slice(&ports[0].to_be_bytes());
        body[2..4].copy_from_slice(&ports[1].to_be_bytes());
        body[4..8].copy_from_slice(&sequence.to_be_bytes());
        body[12] = 0x50;
        body[13] = flags;
        let sum = transport_checksum(source, destination, 6, &body).unwrap();
        body[16..18].copy_from_slice(&sum.to_be_bytes());
        frame(source, destination, 6, &body)
    }
    pub fn icmp(
        source: IpAddr,
        destination: IpAddr,
        kind: u8,
        code: u8,
        payload: &[u8],
    ) -> Vec<u8> {
        let mut body = vec![kind, code, 0, 0, 0, 0, 0, 0];
        body.extend_from_slice(payload);
        let sum = checksum(&body);
        body[2..4].copy_from_slice(&sum.to_be_bytes());
        frame(source, destination, 1, &body)
    }
    fn datagram() -> Vec<u8> {
        frame(
            "10.0.0.4".parse().unwrap(),
            "10.0.1.4".parse().unwrap(),
            17,
            &udp(40000, 8081, 59904),
        )
    }
    #[test]
    fn reassembles_out_of_order_without_retaining_padding() {
        let original = datagram();
        let size = Ip::parse(&original).unwrap().body.len();
        let mut fragments = Fragments::new(Instant::now());
        let mut result = None;
        for offset in (0..size).step_by(1480).rev() {
            let mut piece = fragment(&original, offset, (offset + 1480).min(size));
            piece.resize(65550, 0xff);
            result = fragments.insert(&piece).unwrap();
        }
        let result = result.unwrap();
        assert_eq!(result.packet, original);
        assert!(Packet::parse(&result.packet).is_some());
        assert!(result.frames.iter().all(|frame| frame.len() <= 1514));
        assert_eq!(result.frames.len(), size.div_ceil(1480));
    }
    #[test]
    fn rejects_overlap_inconsistent_end_and_excess_fragments() {
        let original = datagram();
        let mut parts = Fragments::new(Instant::now());
        let first = fragment(&original, 0, 1480);
        assert!(parts.insert(&first).unwrap().is_none());
        assert!(parts.insert(&first).unwrap().is_none());
        assert_eq!(parts.pieces.len(), 1);
        assert!(parts.insert(&fragment(&original, 8, 1488)).is_err());
        let mut parts = Fragments::new(Instant::now());
        parts.insert(&fragment(&original, 2960, 4440)).unwrap();
        let mut early_end = fragment(&original, 1480, 2960);
        early_end[20..22].copy_from_slice(&(1480u16 / 8).to_be_bytes());
        header_checksum(&mut early_end);
        assert!(parts.insert(&early_end).is_err());
        let mut parts = Fragments::new(Instant::now());
        for index in 0..256 {
            assert!(
                parts
                    .insert(&fragment(&original, index * 8, (index + 1) * 8))
                    .unwrap()
                    .is_none()
            );
        }
        assert!(parts.insert(&fragment(&original, 2048, 2056)).is_err());
    }
    #[test]
    fn rejects_malformed_headers_and_transport_checksums() {
        let original = datagram();
        for n in 0..original.len() {
            assert!(Packet::parse(&original[..n]).is_none());
        }
        let mut bad = original.clone();
        bad[22] ^= 1;
        assert!(Packet::parse(&bad).is_none());
        let mut bad = original.clone();
        bad[41] = 1;
        assert!(Packet::parse(&bad).is_none());
        let mut bad = original.clone();
        bad[20] = 0x80;
        header_checksum(&mut bad);
        assert!(Packet::parse(&bad).is_none());
        let mut bad = fragment(&original, 0, 16);
        bad[20] |= 0x40;
        header_checksum(&mut bad);
        assert!(Ip::parse(&bad).is_none());
        let mut body = vec![8, 0, 0, 0, 1, 2, 0, 1, 123];
        let sum = checksum(&body);
        body[2..4].copy_from_slice(&sum.to_be_bytes());
        let icmp = frame(
            "10.0.0.4".parse().unwrap(),
            "10.0.1.4".parse().unwrap(),
            1,
            &body,
        );
        let parsed = Packet::parse(&icmp).unwrap();
        assert!(parsed.trackable());
        assert_eq!(parsed.transport.reverse().source_port, 0);
        assert_eq!(parsed.transport.icmp_id, 258);
        body[8] ^= 1;
        assert!(Packet::parse(&frame(parsed.ip.source, parsed.ip.destination, 1, &body)).is_none());
    }
    #[test]
    fn transport_checksum_vectors_cover_odd_lengths_and_carry_folding() {
        // Independently computed from contiguous RFC 768/8200 pseudo-headers
        // and payload byte i = (i * 37) mod 256.
        for (source, destination, expected) in [
            ("10.96.0.4", "10.96.1.4", [59942, 59941, 2957, 17491, 43841]),
            (
                "2001:db8::4",
                "2001:db8:1::4",
                [42099, 42098, 50649, 65183, 25998],
            ),
        ] {
            for (length, expected) in [0, 1, 5, 1460, 65535].into_iter().zip(expected) {
                let body = (0..length).map(|i| (i * 37) as u8).collect::<Vec<_>>();
                assert_eq!(
                    transport_checksum(
                        source.parse().unwrap(),
                        destination.parse().unwrap(),
                        17,
                        &body
                    ),
                    Some(expected)
                );
            }
        }
        assert_eq!(
            transport_checksum(
                "10.0.0.1".parse().unwrap(),
                "2001:db8::1".parse().unwrap(),
                17,
                b"hello"
            ),
            None
        );
    }

    pub fn ipv6_udp(source: IpAddr, destination: IpAddr, payload: usize) -> Vec<u8> {
        let mut body = udp(40000, 8081, payload);
        let sum = transport_checksum(source, destination, 17, &body).unwrap();
        body[6..8].copy_from_slice(&if sum == 0 { u16::MAX } else { sum }.to_be_bytes());
        frame(source, destination, 17, &body)
    }
    fn fragment6(frame: &[u8], start: usize, end: usize) -> Vec<u8> {
        let ip = Ip::parse(frame).unwrap();
        let mut result = frame[..54].to_vec();
        result[18..20].copy_from_slice(&((8 + end - start) as u16).to_be_bytes());
        result[20] = 44;
        let flags = start as u16 | u16::from(end < ip.body.len());
        result.extend_from_slice(&[ip.protocol, 0]);
        result.extend_from_slice(&flags.to_be_bytes());
        result.extend_from_slice(&0x12345678u32.to_be_bytes());
        result.extend_from_slice(&ip.body[start..end]);
        result
    }
    #[test]
    fn ipv6_checksums_lengths_and_extension_headers() {
        let original = ipv6_udp(
            "2001:db8::4".parse().unwrap(),
            "2001:db8:1::4".parse().unwrap(),
            32,
        );
        assert!(Packet::parse(&original).is_some());
        for n in 0..original.len() {
            assert!(Packet::parse(&original[..n]).is_none());
        }
        for offset in [22, 38, 54, 60, 70] {
            let mut bad = original.clone();
            bad[offset] ^= 1;
            assert!(Packet::parse(&bad).is_none());
        }
        let mut zero = original.clone();
        zero[60..62].fill(0);
        assert!(Packet::parse(&zero).is_none());
        let mut options = original[..54].to_vec();
        options[18..20].copy_from_slice(&48u16.to_be_bytes());
        options[20] = 0;
        options.extend_from_slice(&[17, 0, 1, 4, 0, 0, 0, 0]);
        options.extend_from_slice(&original[54..]);
        assert!(Packet::parse(&options).is_some());
        for kind in [43, 50, 51, 59] {
            let mut bad = options.clone();
            bad[20] = kind;
            assert!(Packet::parse(&bad).is_none());
        }
        let mut bad = options.clone();
        bad[56] = 0x80;
        assert!(Packet::parse(&bad).is_none());
        let mut bad = options.clone();
        bad[57] = 100;
        assert!(Packet::parse(&bad).is_none());
        let mut bad = options.clone();
        bad[55] = 255;
        assert!(Packet::parse(&bad).is_none());
    }
    #[test]
    fn ipv6_reassembly_preserves_fragments_and_rejects_overlap() {
        let original = ipv6_udp(
            "2001:db8::4".parse().unwrap(),
            "2001:db8:1::4".parse().unwrap(),
            59904,
        );
        let size = original.len() - 54;
        let mut parts = Fragments::new(Instant::now());
        let mut result = None;
        for start in (0..size).step_by(1448).rev() {
            let mut fragment = fragment6(&original, start, (start + 1448).min(size));
            fragment.resize(65589, 0xff);
            result = parts.insert(&fragment).unwrap();
        }
        let result = result.unwrap();
        assert_eq!(result.packet, original);
        assert!(Packet::parse(&result.packet).is_some());
        assert!(result.frames.iter().all(|frame| frame.len() <= 1510));
        let mut parts = Fragments::new(Instant::now());
        let fragment = fragment6(&original, 0, 1448);
        parts.insert(&fragment).unwrap();
        assert!(parts.insert(&fragment).is_err());
        assert!(parts.insert(&fragment6(&original, 1448, 2896)).is_err());
        let atomic = fragment6(&original, 0, size);
        assert!(Packet::parse(&atomic).is_none());
        let assembled = Fragments::new(Instant::now())
            .insert(&atomic)
            .unwrap()
            .unwrap();
        assert_eq!(assembled.packet, original);
        let mut bad = fragment.clone();
        bad[57] |= 2;
        assert!(Ip::parse(&bad).is_none());
        let mut bad = fragment;
        bad[55] = 1;
        assert!(Ip::parse(&bad).is_none());
    }
    pub fn icmp6(
        source: IpAddr,
        destination: IpAddr,
        kind: u8,
        code: u8,
        payload: &[u8],
    ) -> Vec<u8> {
        let mut body = vec![kind, code, 0, 0, 0, 0, 0, 0];
        body.extend_from_slice(payload);
        let sum = transport_checksum(source, destination, 58, &body).unwrap();
        body[2..4].copy_from_slice(&sum.to_be_bytes());
        frame(source, destination, 58, &body)
    }
    #[test]
    fn ipv6_echo_and_related_errors_use_the_original_transport() {
        let a = "2001:db8::4".parse().unwrap();
        let b = "2001:db8:1::4".parse().unwrap();
        let echo = icmp6(a, b, 128, 0, b"echo");
        let parsed = Packet::parse(&echo).unwrap();
        assert!(parsed.trackable());
        assert_eq!(parsed.transport.reverse().source_port, 129);
        let udp = ipv6_udp(a, b, 10);
        let error = icmp6(b, a, 1, 4, &udp[14..62]);
        let parsed = Packet::parse(&error).unwrap();
        assert!(!parsed.trackable());
        assert_eq!(
            parsed.quoted().unwrap(),
            Packet::parse(&udp).unwrap().transport
        );
        let unrelated = icmp6(a, b, 1, 4, &udp[14..62]);
        assert!(Packet::parse(&unrelated).unwrap().quoted().is_none());
    }
}
