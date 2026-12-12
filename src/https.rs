//! Optional HTTP and HTTPS on the same native API socket.
use aws_mock::Store;
use axum::{extract::connect_info::Connected, serve::IncomingStream};
use rcgen::{CertificateParams, Issuer, KeyPair, PublicKeyData};
use rusqlite::OptionalExtension;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    io,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpStream},
    task::JoinSet,
};
use tokio_rustls::{LazyConfigAcceptor, rustls};
use tokio_util::either::Either;

type Error = Box<dyn std::error::Error + Send + Sync>;
type Stream = Either<TcpStream, tokio_rustls::server::TlsStream<TcpStream>>;

#[derive(Debug, Clone, Copy)]
pub struct Connection {
    pub peer: SocketAddr,
    pub secure: bool,
}
impl Connected<IncomingStream<'_, Listener>> for Connection {
    fn connect_info(stream: IncomingStream<'_, Listener>) -> Self {
        *stream.remote_addr()
    }
}

pub struct Authority {
    #[cfg(feature = "eventbridgev2")]
    store: Arc<Store>,
    issuer: Issuer<'static, KeyPair>,
    certificate: String,
    hosts: Vec<String>,
    expires: i64,
    configurations: Mutex<HashMap<String, (std::time::Instant, Arc<rustls::ServerConfig>)>>,
    native_aws: bool,
}
impl Authority {
    pub fn open(store: Arc<Store>, endpoint: &url::Url, native_aws: bool) -> Result<Arc<Self>, Error> {
        let material: Value = {
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            tx.execute_batch("CREATE TABLE IF NOT EXISTS endpoint_tls_authority(id INTEGER PRIMARY KEY CHECK(id=1),material TEXT NOT NULL)")?;
            let saved: Option<String> = tx
                .query_row(
                    "SELECT material FROM endpoint_tls_authority WHERE id=1",
                    [],
                    |r| r.get(0),
                )
                .optional()?;
            let material = match saved {
                Some(value) => serde_json::from_str(&value)?,
                None => {
                    let key = KeyPair::generate()?;
                    let mut params = parameters(vec![], 3650)?;
                    params
                        .distinguished_name
                        .push(rcgen::DnType::CommonName, "AWS Emulated local CA");
                    params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
                    params.key_usages = vec![
                        rcgen::KeyUsagePurpose::KeyCertSign,
                        rcgen::KeyUsagePurpose::CrlSign,
                    ];
                    let certificate = params.self_signed(&key)?;
                    let material =
                        json!({"Certificate":certificate.pem(),"PrivateKey":key.serialize_pem()});
                    tx.execute(
                        "INSERT INTO endpoint_tls_authority(id,material) VALUES(1,?1)",
                        [material.to_string()],
                    )?;
                    material
                }
            };
            tx.commit()?;
            material
        };
        let certificate = material["Certificate"]
            .as_str()
            .ok_or("Missing local CA certificate")?
            .to_owned();
        let issuer = Issuer::from_ca_cert_pem(
            &certificate,
            KeyPair::from_pem(
                material["PrivateKey"]
                    .as_str()
                    .ok_or("Missing local CA key")?,
            )?,
        )?;
        use rustls::pki_types::pem::PemObject;
        use x509_parser::prelude::FromDer;
        let der = rustls::pki_types::CertificateDer::from_pem_slice(certificate.as_bytes())?;
        let (_, ca) = x509_parser::prelude::X509Certificate::from_der(&der)?;
        if !ca.validity().is_valid()
            || ca.public_key().raw != issuer.key().subject_public_key_info()
        {
            return Err(
                "Saved local CA is expired, not yet valid, or does not match its private key"
                    .into(),
            );
        }
        let expires = ca.validity().not_after.timestamp();
        // QEMU's user network exposes the same local listener at this gateway.
        // Native ECS clients retain certificate verification on that address.
        let mut hosts = vec!["localhost".into(), "127.0.0.1".into(), "::1".into(), "10.0.2.2".into()];
        let host = endpoint
            .host_str()
            .ok_or("Missing endpoint hostname")?
            .trim_matches(['[', ']'])
            .to_owned();
        if !hosts.contains(&host) {
            hosts.push(host);
        }
        let authority = Arc::new(Self {
            native_aws,
            #[cfg(feature = "eventbridgev2")]
            store,
            expires,
            issuer,
            certificate,
            hosts,
            configurations: Mutex::new(HashMap::new()),
        });
        // Refuse malformed identities before announcing the listener.
        authority.configuration(None)?;
        Ok(authority)
    }
    pub fn certificate(&self) -> &str {
        &self.certificate
    }
    fn configuration(&self, name: Option<&str>) -> Result<Arc<rustls::ServerConfig>, Error> {
        if chrono::Utc::now().timestamp() >= self.expires {
            return Err("Local CA has expired".into());
        }
        let name = name.unwrap_or("localhost").to_ascii_lowercase();
        let key = if self.hosts.contains(&name) {
            String::new()
        } else if self.native_aws && (name.ends_with(".amazonaws.com") || name.ends_with(".amazonaws.com.cn")) {
            name.clone()
        } else {
            #[cfg(feature = "eventbridgev2")]
            {
                let mut headers = axum::http::HeaderMap::new();
                headers.insert("host", name.parse()?);
                aws_mock::eventbridgev2::webhook_host_id(
                    &axum::http::Uri::from_static("/"),
                    &headers,
                )
                .ok_or("Unknown TLS hostname")?;
                let domain = name.split_once('.').ok_or("Invalid webhook hostname")?.1;
                let covered: bool = self.store.lock()?.query_row(
                    "SELECT EXISTS(SELECT 1 FROM eventbridgev2_webhook_domains WHERE domain=?1)",
                    [domain],
                    |r| r.get(0),
                )?;
                if !covered {
                    return Err("Unknown webhook TLS domain".into());
                }
                format!("*.{domain}")
            }
            #[cfg(not(feature = "eventbridgev2"))]
            {
                return Err("Unknown TLS hostname".into());
            }
        };
        let mut cached = self
            .configurations
            .lock()
            .map_err(|_| "TLS cache lock poisoned")?;
        if let Some((created, config)) = cached.get(&key)
            && created.elapsed() < Duration::from_secs(86400)
        {
            return Ok(config.clone());
        }
        let names = if key.is_empty() {
            self.hosts.clone()
        } else {
            vec![key.clone()]
        };
        let private = KeyPair::generate()?;
        let mut params = parameters(names, 365)?;
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, "AWS Emulated local endpoint");
        params.key_usages = vec![rcgen::KeyUsagePurpose::DigitalSignature];
        params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
        let leaf = params.signed_by(&private, &self.issuer)?;
        let mut config = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_protocol_versions(&[&rustls::version::TLS13, &rustls::version::TLS12])?
        .with_no_client_auth()
        .with_single_cert(
            vec![leaf.der().clone()],
            rustls::pki_types::PrivatePkcs8KeyDer::from(private.serialize_der()).into(),
        )?;
        config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        let config = Arc::new(config);
        if cached.len() >= 256 {
            cached.clear();
        }
        cached.insert(key, (std::time::Instant::now(), config.clone()));
        Ok(config)
    }
}
fn parameters(names: Vec<String>, days: u64) -> Result<CertificateParams, Error> {
    let now = rcgen::date_time_ymd(1970, 1, 1)
        + Duration::from_secs(chrono::Utc::now().timestamp() as u64);
    let mut params = CertificateParams::new(names)?;
    params.not_before = now - Duration::from_secs(300);
    params.not_after = now + Duration::from_secs(days * 86400);
    params.use_authority_key_identifier_extension = true;
    Ok(params)
}

pub struct Listener {
    socket: TcpListener,
    authority: Option<Arc<Authority>>,
    pending: JoinSet<Result<(Stream, Connection), Error>>,
}
impl Listener {
    pub fn new(socket: TcpListener, authority: Option<Arc<Authority>>) -> Self {
        Self {
            socket,
            authority,
            pending: JoinSet::new(),
        }
    }
}
impl axum::serve::Listener for Listener {
    type Io = Stream;
    type Addr = Connection;
    fn local_addr(&self) -> io::Result<Connection> {
        self.socket.local_addr().map(|peer| Connection {
            peer,
            secure: false,
        })
    }
    async fn accept(&mut self) -> (Stream, Connection) {
        loop {
            tokio::select! {
                result = self.pending.join_next(), if !self.pending.is_empty() => {
                    match result {
                        Some(Ok(Ok(connection))) => return connection,
                        _ => tracing::debug!("Local TLS handshake closed"),
                    }
                }
                (socket,peer) = axum::serve::Listener::accept(&mut self.socket), if self.pending.len()<256 => {
                    let Some(authority) = self.authority.clone() else {return (Either::Left(socket),Connection {peer,secure:false})};
                    self.pending.spawn(async move {
                        tokio::time::timeout(Duration::from_secs(10), async move {
                            let mut first = [0];
                            if socket.peek(&mut first).await? == 0 {return Err("Closed connection".into())}
                            if first[0] != 22 {return Ok((Either::Left(socket),Connection {peer,secure:false}))}
                            let hello = LazyConfigAcceptor::new(rustls::server::Acceptor::default(),socket).await?;
                            let config = authority.configuration(hello.client_hello().server_name())?;
                            let stream = hello.into_stream(config).await?;
                            Ok((Either::Right(stream),Connection {peer,secure:true}))
                        }).await?
                    });
                }
            }
        }
    }
}
/// Preserve the peer-address extension used by workload and proxy handlers.
pub async fn connection_info(
    axum::extract::ConnectInfo(connection): axum::extract::ConnectInfo<Connection>,
    mut request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    request
        .extensions_mut()
        .insert(axum::extract::ConnectInfo(connection.peer));
    request.extensions_mut().insert(aws_mock::request_metadata::SecureTransport(connection.secure));
    next.run(request).await
}
