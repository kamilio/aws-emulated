//! Inspect encrypted startup/cancellation packets at endpoints that route sessions.
//! SQL and SCRAM authentication remain native, with the same certificate on both TLS legs.
use super::*;
mod initialization;
mod session;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio_rustls::{
    TlsAcceptor, TlsConnector,
    rustls::{
        ClientConfig, RootCertStore, ServerConfig,
        pki_types::{CertificateDer, PrivateKeyDer, ServerName, pem::PemObject},
    },
};

pub(super) type Certificates = Mutex<HashMap<u16, Vec<Identity>>>;
pub(super) struct Identity {
    certificate: CertificateDer<'static>,
    pub(super) acceptor: TlsAcceptor,
    pub(super) connector: TlsConnector,
}
const SSL: [u8; 8] = [0, 0, 0, 8, 4, 210, 22, 47];
const GSS: [u8; 8] = [0, 0, 0, 8, 4, 210, 22, 48];
const CANCEL: [u8; 8] = [0, 0, 0, 16, 4, 210, 22, 46];

pub(super) fn register(runtime: &Databases, document: &Value, directory: &Path) -> Result<(), Error> {
    let certificate =
        CertificateDer::from_pem_file(directory.join("server.crt")).map_err(runtime_error)?;
    let port = native_port(document)? as u16;
    let mut identities = runtime.certificates.lock().map_err(runtime_error)?;
    if identities
        .get(&port)
        .and_then(|identities| identities.last())
        .is_some_and(|identity| identity.certificate == certificate)
    {
        return Ok(());
    }
    let key = PrivateKeyDer::from_pem_file(directory.join("server.key")).map_err(runtime_error)?;
    let provider = Arc::new(tokio_rustls::rustls::crypto::ring::default_provider());
    let mut server = ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(runtime_error)?
        .with_no_client_auth()
        .with_single_cert(vec![certificate.clone()], key)
        .map_err(runtime_error)?;
    if !mysql::engine(document) { server.alpn_protocols = vec![b"postgresql".to_vec()]; }
    let mut roots = RootCertStore::empty();
    roots
        .add(CertificateDer::from_pem_file(runtime.root.join("ca.crt")).map_err(runtime_error)?)
        .map_err(runtime_error)?;
    let mut client = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(runtime_error)?
        .with_root_certificates(roots)
        .with_no_client_auth();
    if !mysql::engine(document) { client.alpn_protocols = vec![b"postgresql".to_vec()]; }
    client.resumption = tokio_rustls::rustls::client::Resumption::disabled();
    // PostgreSQL reloads after its replacement identity is prepared. A handshake
    // already in flight may still present the previous certificate.
    let history = identities.entry(port).or_default();
    if history.len() == 2 {
        history.remove(0);
    }
    history.push(Identity {
        certificate,
        acceptor: TlsAcceptor::from(Arc::new(server)),
        connector: TlsConnector::from(Arc::new(client)),
    });
    Ok(())
}
async fn header(stream: &mut (impl AsyncRead + Unpin)) -> std::io::Result<[u8; 8]> {
    let mut header = [0; 8];
    tokio::time::timeout(Duration::from_secs(5), stream.read_exact(&mut header)).await??;
    Ok(header)
}
async fn connect(address: IpAddr, port: u16) -> std::io::Result<TcpStream> {
    let stream =
        tokio::time::timeout(Duration::from_secs(2), TcpStream::connect((address, port))).await??;
    stream.set_nodelay(true)?;
    Ok(stream)
}
async fn cancel(
    client: &mut (impl AsyncRead + Unpin),
    address: IpAddr,
    ports: &BTreeSet<u16>,
) -> std::io::Result<()> {
    let mut packet = [0; 16];
    packet[..8].copy_from_slice(&CANCEL);
    tokio::time::timeout(Duration::from_secs(5), client.read_exact(&mut packet[8..])).await??;
    cancel_packet(address, ports, &packet).await;
    Ok(())
}
async fn cancel_packet(address: IpAddr, ports: &BTreeSet<u16>, packet: &[u8; 16]) {
    for &port in ports {
        if let Ok(mut upstream) = connect(address, port).await {
            let _ = upstream.write_all(packet).await;
            let _ = upstream.shutdown().await;
        }
    }
}
async fn copy(
    client: &mut (impl AsyncRead + AsyncWrite + Unpin),
    upstream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    header: &[u8; 8],
    settings: &tokio::sync::watch::Receiver<Value>,
    address: IpAddr,
    cancel_ports: &BTreeSet<u16>,
) -> std::io::Result<()> {
    upstream.write_all(header).await?;
    let initialization = settings.borrow().clone();
    let proxy = initialization["IdleClientTimeout"].as_u64().is_some();
    if (proxy || text(&initialization, "InitQuery").is_some_and(|query| !query.is_empty()))
        && !initialization::run(
            client,
            upstream,
            header,
            &initialization,
            address,
            cancel_ports,
        )
        .await?
    {
        return Ok(());
    }
    if proxy {
        return session::run(client, upstream, settings.clone()).await;
    }
    tokio::io::copy_bidirectional(client, upstream).await?;
    Ok(())
}

async fn connect_tls(address: IpAddr, port: u16, direct: bool, connector: TlsConnector)
    -> std::io::Result<tokio_rustls::client::TlsStream<TcpStream>>
{
    let mut upstream = connect(address, port).await?;
    if !direct {
        upstream.write_all(&SSL).await?;
        if tokio::time::timeout(Duration::from_secs(5), upstream.read_u8()).await?? != b'S' {
            return Err(std::io::Error::other("PostgreSQL declined TLS"));
        }
    }
    tokio::time::timeout(
        Duration::from_secs(5),
        connector.connect(ServerName::try_from("localhost").unwrap(), upstream),
    )
    .await?
}

async fn timeout_error(client: &mut (impl AsyncWrite + Unpin)) -> std::io::Result<()> {
    let fields = b"SFATAL\0VFATAL\0C08000\0MTimed-out waiting to acquire database connection.\0\0";
    client.write_u8(b'E').await?;
    client.write_u32(fields.len() as u32 + 4).await?;
    client.write_all(fields).await?;
    client.shutdown().await
}

pub(super) async fn forward(
    client: TcpStream,
    address: IpAddr,
    selected: Option<u16>,
    cancel_ports: BTreeSet<u16>,
    require_tls: bool,
    route_cancellation: bool,
    certificates: Arc<Certificates>,
    initialization: tokio::sync::watch::Receiver<Value>,
    budget: Option<members::Budget>,
) -> std::io::Result<()> {
    client.set_nodelay(true)?;
    let mut client = BufReader::new(client);
    let direct = tokio::time::timeout(Duration::from_secs(5), client.fill_buf())
        .await??
        .first()
        == Some(&22);
    let mut first = if direct {
        [0; 8]
    } else {
        header(&mut client).await?
    };
    if first == CANCEL {
        return cancel(&mut client, address, &cancel_ports).await;
    }
    if first == GSS && (require_tls || route_cancellation) {
        client.write_all(b"N").await?;
        first = header(&mut client).await?;
    }
    if require_tls && first != SSL && !direct {
        return Ok(());
    }
    if !route_cancellation || (first != SSL && !direct) {
        let Some(mut port) = selected else {
            return Ok(());
        };
        let _session = if let Some(budget) = budget {
            let Some(session) = members::borrow(budget, port, initialization.clone()).await else {
                return timeout_error(&mut client).await;
            };
            port = session.port;
            Some(session)
        } else { None };
        let mut upstream = connect(address, port).await?;
        if direct {
            tokio::io::copy_bidirectional(&mut client, &mut upstream).await?;
            return Ok(());
        }
        return copy(
            &mut client,
            &mut upstream,
            &first,
            &initialization,
            address,
            &cancel_ports,
        )
        .await;
    }
    // An inactive endpoint may still have sessions on a removed member. It can
    // negotiate TLS to cancel those sessions, but cannot accept a new SQL session.
    let Some(port) = selected.or_else(|| cancel_ports.first().copied()) else {
        return Ok(());
    };
    let mut session = if let Some(budget) = &budget {
        members::try_borrow(budget, port, &initialization.borrow())
    } else { None };
    // With all readers temporarily offline there is no TLS identity to use yet.
    if port == 0 && let Some(budget) = &budget {
        session = members::borrow(budget.clone(), port, initialization.clone()).await;
        if session.is_none() { return Ok(()); }
    }
    let port = session.as_ref().map_or(port, |s| s.port);
    let (connector, fallback) = {
        let identities = certificates
            .lock()
            .map_err(|error| std::io::Error::other(error.to_string()))?;
        let Some(identity) = identities.get(&port).and_then(|identities| identities.last()) else {
            return Ok(());
        };
        (identity.connector.clone(), identity.acceptor.clone())
    };
    // Match the live server certificate during rotation for channel binding.
    // At capacity, negotiate with the client first so CancelRequest can still
    // reach a busy backend and queued clients consume no database connections.
    let upstream = if budget.is_some() && session.is_none() { None } else {
        Some(connect_tls(address, port, direct, connector.clone()).await?)
    };
    let acceptor = if let Some(upstream) = &upstream {
        let identities = certificates
            .lock()
            .map_err(|error| std::io::Error::other(error.to_string()))?;
        let certificate = upstream
            .get_ref()
            .1
            .peer_certificates()
            .and_then(|certificates| certificates.first());
        let Some(identity) = identities
            .values()
            .flatten()
            .find(|identity| Some(&identity.certificate) == certificate)
        else {
            return Ok(());
        };
        identity.acceptor.clone()
    } else { fallback };
    if !direct {
        client.write_all(b"S").await?;
    }
    let mut client =
        tokio::time::timeout(Duration::from_secs(5), acceptor.accept(client)).await??;
    if direct && client.get_ref().1.alpn_protocol() != Some(b"postgresql") {
        return Ok(());
    }
    let first = header(&mut client).await?;
    if first == CANCEL {
        cancel(&mut client, address, &cancel_ports).await?;
        client.shutdown().await?;
        return Ok(());
    }
    if selected.is_none() {
        return Ok(());
    }
    if let Some(budget) = budget && session.is_none() {
        session = members::borrow(budget, port, initialization.clone()).await;
        if session.is_none() { return timeout_error(&mut client).await; }
    }
    let mut upstream = match upstream {
        Some(stream) => stream,
        None => {
            let target = session.as_ref().expect("reserved proxy connection").port;
            connect_tls(address, target, direct, connector).await?
        }
    };
    copy(
        &mut client,
        &mut upstream,
        &first,
        &initialization,
        address,
        &cancel_ports,
    )
    .await
}
