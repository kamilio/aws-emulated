//! MySQL authentication stays native. Proxy initialization runs on the same session.
use super::*;
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::rustls::pki_types::ServerName;

async fn packet(stream: &mut (impl AsyncRead + Unpin)) -> std::io::Result<Vec<u8>> {
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut header = [0; 4];
        stream.read_exact(&mut header).await?;
        let length =
            usize::from(header[0]) | usize::from(header[1]) << 8 | usize::from(header[2]) << 16;
        if length == 0 || length > 1024 * 1024 {
            return Err(std::io::Error::other(
                "Invalid MySQL initialization packet length",
            ));
        }
        let mut packet = vec![0; length + 4];
        packet[..4].copy_from_slice(&header);
        stream.read_exact(&mut packet[4..]).await?;
        Ok(packet)
    })
    .await?
}

async fn send(
    stream: &mut (impl AsyncWrite + Unpin),
    sequence: u8,
    payload: &[u8],
) -> std::io::Result<()> {
    let len = payload.len();
    stream
        .write_all(&[len as u8, (len >> 8) as u8, (len >> 16) as u8, sequence])
        .await?;
    stream.write_all(payload).await
}

fn integer(bytes: &[u8], offset: &mut usize) -> std::io::Result<u64> {
    let first = *bytes
        .get(*offset)
        .ok_or_else(|| std::io::Error::other("Truncated MySQL response"))?;
    *offset += 1;
    let size = match first {
        0xfc => 2,
        0xfd => 3,
        0xfe => 8,
        0..=250 => return Ok(first.into()),
        _ => return Err(std::io::Error::other("Invalid MySQL integer")),
    };
    let value = bytes
        .get(*offset..*offset + size)
        .ok_or_else(|| std::io::Error::other("Truncated MySQL integer"))?;
    *offset += size;
    Ok(value
        .iter()
        .enumerate()
        .fold(0, |n, (i, b)| n | u64::from(*b) << (i * 8)))
}

// EOF is negotiated for initialization resultsets; normal sessions are byte passthrough.
async fn query(
    upstream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    query: &str,
) -> std::io::Result<Option<Vec<u8>>> {
    send(upstream, 0, &[&[3], query.as_bytes()].concat()).await?;
    loop {
        let first = packet(upstream).await?;
        if first[4] == 0xff {
            return Ok(Some(first[4..].to_vec()));
        }
        let status = if first[4] == 0 {
            let mut offset = 5;
            integer(&first, &mut offset)?;
            integer(&first, &mut offset)?;
            u16::from_le_bytes(
                first
                    .get(offset..offset + 2)
                    .ok_or_else(|| std::io::Error::other("Missing MySQL status"))?
                    .try_into()
                    .unwrap(),
            )
        } else {
            let columns = integer(&first, &mut 4)?;
            if columns > 4096 {
                return Err(std::io::Error::other("Too many initialization columns"));
            }
            for _ in 0..columns {
                packet(upstream).await?;
            }
            let eof = packet(upstream).await?;
            if eof[4] != 0xfe {
                return Err(std::io::Error::other("Missing MySQL column terminator"));
            }
            loop {
                let row = packet(upstream).await?;
                if row[4] == 0xff {
                    return Ok(Some(row[4..].to_vec()));
                }
                if row[4] == 0xfe && row.len() < 13 {
                    break u16::from_le_bytes(
                        row.get(7..9)
                            .ok_or_else(|| std::io::Error::other("Missing MySQL EOF status"))?
                            .try_into()
                            .unwrap(),
                    );
                }
            }
        };
        if status & 8 == 0 {
            return Ok(None);
        }
    }
}

async fn session(
    client: &mut (impl AsyncRead + AsyncWrite + Unpin),
    upstream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    mut response: Vec<u8>,
    settings: &Value,
) -> std::io::Result<()> {
    if response.len() < 36 {
        return Err(std::io::Error::other("Truncated MySQL handshake response"));
    }
    let capabilities = u32::from_le_bytes(response[4..8].try_into().unwrap());
    response[4..8].copy_from_slice(
        &(capabilities & !((1 << 5) | (1 << 24) | (1 << 26) | (1 << 27))).to_le_bytes(),
    );
    upstream.write_all(&response).await?;
    loop {
        let auth = packet(upstream).await?;
        if auth[4] == 0 {
            if let Some(timeout) = settings["IdleClientTimeout"].as_u64() {
                if let Some(error) = query(
                    upstream,
                    &format!("SET SESSION wait_timeout={timeout}, interactive_timeout={timeout}"),
                )
                .await?
                {
                    return send(client, auth[3], &error).await;
                }
            }
            if let Some(init) = text(settings, "InitQuery").filter(|query| !query.is_empty()) {
                // COM_SET_OPTION enables multi-statement initialization independently of
                // the application's negotiated capabilities, then restores that setting.
                send(upstream, 0, &[0x1b, 0, 0]).await?;
                let option = packet(upstream).await?;
                if option[4] == 0xff {
                    return send(client, auth[3], &option[4..]).await;
                }
                if let Some(error) = query(upstream, init).await? {
                    return send(client, auth[3], &error).await;
                }
                let capabilities = u32::from_le_bytes(response[4..8].try_into().unwrap());
                if capabilities & (1 << 16) == 0 {
                    send(upstream, 0, &[0x1b, 1, 0]).await?;
                    let option = packet(upstream).await?;
                    if option[4] == 0xff {
                        return send(client, auth[3], &option[4..]).await;
                    }
                }
            }
            client.write_all(&auth).await?;
            tokio::io::copy_bidirectional(client, upstream).await?;
            return Ok(());
        }
        client.write_all(&auth).await?;
        if auth[4] == 0xff {
            return Ok(());
        }
        // caching_sha2_password's fast-auth success is followed by the final OK.
        if auth[4..] != [1, 3] {
            upstream.write_all(&packet(client).await?).await?;
        }
    }
}

pub(in crate::rds::instances) async fn forward(
    mut client: TcpStream,
    address: IpAddr,
    selected: Option<u16>,
    require_tls: bool,
    certificates: Arc<super::super::transport::Certificates>,
    settings: tokio::sync::watch::Receiver<Value>,
    budget: Option<members::Budget>,
) -> std::io::Result<()> {
    let Some(mut port) = selected.filter(|port| *port != 0 || budget.is_some()) else {
        return Ok(());
    };
    let _session = if let Some(budget) = budget {
        let Some(session) = members::borrow(budget, port, settings.clone()).await else {
            return send(&mut client, 0, b"\xff\x1d\x25#HY000Timed-out waiting to acquire database connection.").await;
        };
        port = session.port;
        Some(session)
    } else { None };
    let settings = settings.borrow().clone();
    let proxy = settings["IdleClientTimeout"].is_number();
    client.set_nodelay(true)?;
    let mut upstream =
        tokio::time::timeout(Duration::from_secs(5), TcpStream::connect((address, port))).await??;
    upstream.set_nodelay(true)?;
    let mut greeting = packet(&mut upstream).await?;
    if proxy {
        let version_end = greeting[5..]
            .iter()
            .position(|byte| *byte == 0)
            .ok_or_else(|| std::io::Error::other("Invalid MySQL greeting"))?
            + 5;
        let lower = version_end + 14;
        let upper = lower + 5;
        if greeting.len() <= upper + 1 {
            return Err(std::io::Error::other("Truncated MySQL capabilities"));
        }
        greeting[lower] &= !0x20; // CLIENT_COMPRESS
        greeting[upper + 1] &= !0x0d; // EOF replacement, zstd compression, query attributes
    }
    client.write_all(&greeting).await?;
    let mut response = packet(&mut client).await?;
    if response.len() < 8 {
        return Ok(());
    }
    let capabilities = u32::from_le_bytes(response[4..8].try_into().unwrap());
    let tls = response.len() == 36 && capabilities & 0x800 != 0;
    if require_tls && !tls {
        return send(
            &mut client,
            response[3].wrapping_add(1),
            b"\xff\x15\x04#28000RDS Proxy requires TLS",
        )
        .await;
    }
    if !proxy {
        upstream.write_all(&response).await?;
        tokio::io::copy_bidirectional(&mut client, &mut upstream).await?;
        return Ok(());
    }
    if tls {
        response[4..8].copy_from_slice(
            &(capabilities & !((1 << 5) | (1 << 24) | (1 << 26) | (1 << 27))).to_le_bytes(),
        );
        let (acceptor, connector) = {
            let identities = certificates
                .lock()
                .map_err(|error| std::io::Error::other(error.to_string()))?;
            let identity = identities
                .get(&port)
                .and_then(|ids| ids.last())
                .ok_or_else(|| std::io::Error::other("Missing MySQL TLS identity"))?;
            (identity.acceptor.clone(), identity.connector.clone())
        };
        upstream.write_all(&response).await?;
        let mut upstream = tokio::time::timeout(
            Duration::from_secs(5),
            connector.connect(ServerName::try_from("localhost").unwrap(), upstream),
        )
        .await??;
        let mut client =
            tokio::time::timeout(Duration::from_secs(5), acceptor.accept(client)).await??;
        let response = packet(&mut client).await?;
        session(&mut client, &mut upstream, response, &settings).await
    } else {
        session(&mut client, &mut upstream, response, &settings).await
    }
}
