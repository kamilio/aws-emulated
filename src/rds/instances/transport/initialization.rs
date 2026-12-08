//! Run the proxy's InitQuery after native authentication and before ReadyForQuery.
use super::*;

async fn message(stream: &mut (impl AsyncRead + Unpin)) -> std::io::Result<Vec<u8>> {
    let mut header = [0; 5];
    stream.read_exact(&mut header).await?;
    let length = u32::from_be_bytes(header[1..5].try_into().unwrap()) as usize;
    if !(4..=1024 * 1024).contains(&length) {
        return Err(std::io::Error::other(
            "Invalid authentication message length",
        ));
    }
    let mut packet = header.to_vec();
    packet.resize(length + 1, 0);
    stream.read_exact(&mut packet[5..]).await?;
    Ok(packet)
}
pub(super) async fn run(
    client: &mut (impl AsyncRead + AsyncWrite + Unpin),
    upstream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    header: &[u8; 8],
    settings: &Value,
    address: IpAddr,
    ports: &BTreeSet<u16>,
) -> std::io::Result<bool> {
    let mut cancel = None;
    let timeout = settings["ConnectionBorrowTimeout"]
        .as_u64()
        .filter(|seconds| *seconds > 0)
        .unwrap_or(120);
    let result = tokio::time::timeout(Duration::from_secs(timeout), async {
        let length = u32::from_be_bytes(header[..4].try_into().unwrap()) as usize;
        if !(8..=10000).contains(&length) {
            return Err(std::io::Error::other(
                "Invalid PostgreSQL startup packet length",
            ));
        }
        let mut startup = vec![0; length - 8];
        client.read_exact(&mut startup).await?;
        upstream.write_all(&startup).await?;
        upstream.flush().await?;
        loop {
            let packet = message(upstream).await?;
            if packet[0] == b'Z' {
                if text(settings, "InitQuery").is_none_or(str::is_empty) {
                    client.write_all(&packet).await?;
                    client.flush().await?;
                    return Ok(true);
                }
                break;
            }
            if packet[0] == b'K' && packet.len() == 13 {
                let mut key = [0; 16];
                key[..8].copy_from_slice(&CANCEL);
                key[8..].copy_from_slice(&packet[5..]);
                cancel = Some(key);
            }
            client.write_all(&packet).await?;
            client.flush().await?;
            if packet[0] == b'E' {
                return Ok(false);
            }
            // PostgreSQL owns the SCRAM exchange, including channel binding.
            if packet[0] == b'R'
                && packet.len() >= 9
                && matches!(
                    u32::from_be_bytes(packet[5..9].try_into().unwrap()),
                    3 | 5 | 10 | 11
                )
            {
                let response = message(client).await?;
                if response[0] != b'p' {
                    return Err(std::io::Error::other(
                        "Expected PostgreSQL authentication response",
                    ));
                }
                upstream.write_all(&response).await?;
                upstream.flush().await?;
            }
        }
        let query = text(settings, "InitQuery").unwrap();
        upstream.write_u8(b'Q').await?;
        upstream
            .write_u32(u32::try_from(query.len() + 5).map_err(std::io::Error::other)?)
            .await?;
        upstream.write_all(query.as_bytes()).await?;
        upstream.write_u8(0).await?;
        upstream.flush().await?;
        loop {
            let kind = upstream.read_u8().await?;
            let length = upstream.read_u32().await?;
            if !(4..=i32::MAX as u32).contains(&length) {
                return Err(std::io::Error::other(
                    "Invalid initialization response length",
                ));
            }
            // Report changed session settings, notices and errors. Rows and
            // command completions belong to initialization, not the application.
            if matches!(kind, b'S' | b'N' | b'E' | b'Z') {
                client.write_u8(kind).await?;
                client.write_u32(length).await?;
                if tokio::io::copy(&mut upstream.take(u64::from(length - 4)), client).await?
                    != u64::from(length - 4)
                {
                    return Err(std::io::Error::other("Truncated initialization response"));
                }
                client.flush().await?;
            } else if tokio::io::copy(
                &mut upstream.take(u64::from(length - 4)),
                &mut tokio::io::sink(),
            )
            .await?
                != u64::from(length - 4)
            {
                return Err(std::io::Error::other("Truncated initialization response"));
            }
            if kind == b'E' {
                return Ok(false);
            }
            if kind == b'Z' {
                return Ok(true);
            }
        }
    })
    .await;
    match result {
        Ok(result) => result,
        Err(_) => {
            if let Some(packet) = cancel {
                cancel_packet(address, ports, &packet).await;
            }
            let fields = b"SFATAL\0VFATAL\0C57014\0MRDS Proxy initialization timed out\0\0";
            client.write_u8(b'E').await?;
            client.write_u32(fields.len() as u32 + 4).await?;
            client.write_all(fields).await?;
            client.flush().await?;
            Ok(false)
        }
    }
}
