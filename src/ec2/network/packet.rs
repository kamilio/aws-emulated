use std::{
    collections::BTreeMap,
    net::Ipv4Addr,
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

pub(super) struct Ipv4<'a> {
    pub header: &'a [u8],
    pub body: &'a [u8],
    pub protocol: u8,
    pub source: Ipv4Addr,
    pub destination: Ipv4Addr,
    pub id: u16,
    pub offset: usize,
    pub more: bool,
}
impl<'a> Ipv4<'a> {
    pub fn parse(frame: &'a [u8]) -> Option<Self> {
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
            source: super::ip(&header[12..16]),
            destination: super::ip(&header[16..20]),
            id: u16::from_be_bytes([header[4], header[5]]),
            offset,
            more,
        })
    }
    pub fn fragmented(&self) -> bool {
        self.offset != 0 || self.more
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
            1 => {
                if body.len() < 8 {
                    return None;
                }
                let reverse = match body[0] {
                    0 => 8,
                    8 => 0,
                    13 => 14,
                    14 => 13,
                    15 => 16,
                    16 => 15,
                    17 => 18,
                    18 => 17,
                    _ => body[0],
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
    pub ip: Ipv4<'a>,
    pub transport: Transport,
    pub tcp_flags: u8,
    pub sequence: u32,
    pub icmp: Option<(u8, u8)>,
}
impl<'a> Packet<'a> {
    pub fn parse(frame: &'a [u8]) -> Option<Self> {
        let ip = Ipv4::parse(frame)?;
        if ip.fragmented() {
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
                if body.len() < 8 || u16::from_be_bytes([body[4], body[5]]) as usize != body.len() {
                    return None;
                }
            }
            1 if checksum(body) != 0 => return None,
            _ => {}
        }
        if matches!(ip.protocol, 6 | 17) && !(ip.protocol == 17 && body[6..8] == [0, 0]) {
            let mut pseudo = Vec::with_capacity(12 + body.len());
            pseudo.extend_from_slice(&ip.source.octets());
            pseudo.extend_from_slice(&ip.destination.octets());
            pseudo.extend_from_slice(&[0, ip.protocol]);
            pseudo.extend_from_slice(&(body.len() as u16).to_be_bytes());
            pseudo.extend_from_slice(body);
            if checksum(&pseudo) != 0 {
                return None;
            }
        }
        Some(Self {
            tcp_flags: if ip.protocol == 6 { body[13] } else { 0 },
            sequence: if ip.protocol == 6 {
                u32::from_be_bytes(body[4..8].try_into().ok()?)
            } else {
                0
            },
            icmp: if ip.protocol == 1 {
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
            code == 0 && matches!(kind, 0 | 8 | 13 | 14 | 15 | 16 | 17 | 18)
        })
    }
    pub fn quoted(&self) -> Option<Transport> {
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
}
impl Fragments {
    pub fn new(now: Instant) -> Self {
        Self {
            expires: now + Duration::from_secs(30),
            pieces: BTreeMap::new(),
            end: None,
        }
    }
    pub fn insert(&mut self, frame: &[u8]) -> Result<Option<Reassembled>, ()> {
        let ip = Ipv4::parse(frame).ok_or(())?;
        let end = ip.offset + ip.body.len();
        if ip.body.is_empty()
            || self
                .end
                .is_some_and(|last| end > last || (!ip.more && last != end))
        {
            return Err(());
        }
        for (start, piece) in &self.pieces {
            let other = Ipv4::parse(piece).ok_or(())?;
            if ip.offset == *start && other.body == ip.body && other.more == ip.more {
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
                .any(|(start, piece)| *start + Ipv4::parse(piece).map_or(0, |v| v.body.len()) > end)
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
            next += Ipv4::parse(piece).ok_or(())?.body.len();
        }
        if next != last {
            return Ok(None);
        }
        let first = &self.pieces[&0];
        let header = Ipv4::parse(first).ok_or(())?.header.len();
        let length = u16::try_from(header + last).map_err(|_| ())?;
        let mut assembled = first[..14 + header].to_vec();
        assembled[16..18].copy_from_slice(&length.to_be_bytes());
        assembled[20..22].fill(0);
        assembled[24..26].fill(0);
        let sum = checksum(&assembled[14..]);
        assembled[24..26].copy_from_slice(&sum.to_be_bytes());
        for piece in self.pieces.values() {
            assembled.extend_from_slice(Ipv4::parse(piece).ok_or(())?.body);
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

    pub fn frame(source: Ipv4Addr, destination: Ipv4Addr, protocol: u8, body: &[u8]) -> Vec<u8> {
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
        let ip = Ipv4::parse(frame).unwrap();
        let mut part = frame[..34].to_vec();
        part.extend_from_slice(&ip.body[start..end]);
        part[16..18].copy_from_slice(&((20 + end - start) as u16).to_be_bytes());
        let flags = (start / 8) as u16 | if end < ip.body.len() { 0x2000 } else { 0 };
        part[20..22].copy_from_slice(&flags.to_be_bytes());
        header_checksum(&mut part);
        part
    }
    pub fn tcp(
        source: Ipv4Addr,
        destination: Ipv4Addr,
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
        let mut pseudo = Vec::new();
        pseudo.extend_from_slice(&source.octets());
        pseudo.extend_from_slice(&destination.octets());
        pseudo.extend_from_slice(&[0, 6, 0, 20]);
        pseudo.extend_from_slice(&body);
        body[16..18].copy_from_slice(&checksum(&pseudo).to_be_bytes());
        frame(source, destination, 6, &body)
    }
    pub fn icmp(
        source: Ipv4Addr,
        destination: Ipv4Addr,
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
        let size = Ipv4::parse(&original).unwrap().body.len();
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
        assert!(Ipv4::parse(&bad).is_none());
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
}
