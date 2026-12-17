//! AWS eventstream headers, checksums and payload framing.
pub(crate) fn frame(kind: &str, exception: bool, content_type: &str, payload: &[u8]) -> Vec<u8> {
    let mut headers = Vec::new();
    for (name, value) in [
        (
            ":message-type",
            if exception { "exception" } else { "event" },
        ),
        (
            if exception {
                ":exception-type"
            } else {
                ":event-type"
            },
            kind,
        ),
        (":content-type", content_type),
    ] {
        headers.push(name.len() as u8);
        headers.extend_from_slice(name.as_bytes());
        headers.push(7);
        headers.extend_from_slice(&(value.len() as u16).to_be_bytes());
        headers.extend_from_slice(value.as_bytes());
    }
    let crc = crc::Crc::<u32>::new(&crc::CRC_32_ISO_HDLC);
    let mut bytes = Vec::with_capacity(16 + headers.len() + payload.len());
    bytes.extend_from_slice(&((16 + headers.len() + payload.len()) as u32).to_be_bytes());
    bytes.extend_from_slice(&(headers.len() as u32).to_be_bytes());
    bytes.extend_from_slice(&crc.checksum(&bytes).to_be_bytes());
    bytes.extend(headers);
    bytes.extend(payload);
    bytes.extend_from_slice(&crc.checksum(&bytes).to_be_bytes());
    bytes
}
