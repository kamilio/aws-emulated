//! A persistent native HTTPS viewer listener shared by this process's distributions.
use super::*;
use crate::discovery::Discovery;
use axum::{body::Body, http::Request};
use std::{
    net::{IpAddr, SocketAddr},
    sync::Arc,
    time::Duration,
};
use tokio_rustls::{LazyConfigAcceptor, rustls};
use x509_parser::prelude::*;

/// Owns the HTTPS socket and all accepted connections; dropping it stops them.
pub struct Viewer {
    pub address: SocketAddr,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Viewer {
    fn drop(&mut self) {
        self.task.abort();
    }
}
fn generated() -> Result<Value, Error> {
    use rcgen::*;
    let crypto = |e: rcgen::Error| crate::Error::internal(e.to_string());
    let current =
        date_time_ymd(1970, 1, 1) + Duration::from_secs(chrono::Utc::now().timestamp() as u64);
    let key = KeyPair::generate().map_err(crypto)?;
    let mut ca = CertificateParams::new(vec![]).map_err(crypto)?;
    ca.distinguished_name
        .push(DnType::CommonName, "AWS Emulated CloudFront CA");
    ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca.use_authority_key_identifier_extension = true;
    ca.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    ca.not_before = current - Duration::from_secs(300);
    ca.not_after = current + Duration::from_secs(3650 * 86400);
    let root = ca.self_signed(&key).map_err(crypto)?;
    let issuer = Issuer::new(ca, key);
    let key = KeyPair::generate().map_err(crypto)?;
    let names = [
        "*.cloudfront.net",
        "*.cloudfront.cn",
        "*.cloudfront.localhost",
        "*.cloudfront.localhost.floci.io",
    ];
    let mut params =
        CertificateParams::new(names.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>())
            .map_err(crypto)?;
    params
        .distinguished_name
        .push(DnType::CommonName, "AWS Emulated CloudFront");
    params.use_authority_key_identifier_extension = true;
    params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    params.not_before = current - Duration::from_secs(300);
    params.not_after = current + Duration::from_secs(3650 * 86400);
    let cert = params.signed_by(&key, &issuer).map_err(crypto)?;
    Ok(
        json!({"Certificate":cert.pem(),"PrivateKey":key.serialize_pem(),"CertificateChain":root.pem()}),
    )
}
fn stored(store: &Store) -> Result<(u16, Value), Error> {
    let row: Option<(u16, String)> = store
        .lock()?
        .query_row(
            "SELECT port,material FROM cloudfront_viewer WHERE id=1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let (port, material) = row.ok_or_else(|| {
        error(
            "ServiceUnavailable",
            "Start the CloudFront HTTPS viewer listener",
            StatusCode::SERVICE_UNAVAILABLE,
        )
    })?;
    Ok((port, serde_json::from_str(&material)?))
}
pub(super) fn metadata(store: &Store, method: &Method, uri: &Uri) -> Option<Response> {
    if !matches!(
        uri.path(),
        "/_aws/cloudfront/viewer" | "/_aws/cloudfront/ca.pem"
    ) {
        return None;
    }
    Some(if *method != Method::GET {
        StatusCode::METHOD_NOT_ALLOWED.into_response()
    } else {
        match stored(store) {
            Ok((port, material)) if uri.path().ends_with("ca.pem") => {
                let _ = port;
                (
                    [("content-type", "application/x-pem-file")],
                    text(&material, "CertificateChain").to_owned(),
                )
                    .into_response()
            }
            Ok((port, _)) => axum::Json(
                json!({"https_port":port,"certificate_authority_url":"/_aws/cloudfront/ca.pem"}),
            )
            .into_response(),
            Err(e) => respond(Err(e)),
        }
    })
}
/// Bind on the API's interface, choosing a free port once and retaining it in the database.
pub async fn bind(
    store: Arc<Store>,
    services: Option<Discovery>,
    ip: IpAddr,
) -> Result<Viewer, Box<dyn std::error::Error>> {
    let saved: Option<u16> = store
        .lock()?
        .query_row("SELECT port FROM cloudfront_viewer WHERE id=1", [], |r| {
            r.get(0)
        })
        .optional()?;
    let listener = tokio::net::TcpListener::bind(SocketAddr::new(ip, saved.unwrap_or(0))).await?;
    let address = listener.local_addr()?;
    {
        let db = store.lock()?;
        if saved.is_none() {
            db.execute(
                "INSERT INTO cloudfront_viewer(id,port,material) VALUES(1,?1,?2)",
                params![address.port(), generated()?.to_string()],
            )?;
        }
    }
    crate::certificates::certified_key(&stored(&store)?.1)?;
    let task = tokio::spawn(async move {
        let mut connections = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                _ = connections.join_next(), if !connections.is_empty() => {},
                accepted = listener.accept() => {
                    let (socket,peer)=match accepted { Ok(value)=>value,Err(error)=>{tracing::error!(%error,"CloudFront HTTPS listener failed");break} };
                    if connections.len()>=1024 { continue }
                    let store=store.clone();let services=services.clone();
                    connections.spawn(async move {
                        if let Err(error)=connection(store,services,socket,peer).await {
                            tracing::debug!(%error,"CloudFront HTTPS connection closed");
                        }
                    });
                }
            }
        }
    });
    Ok(Viewer { address, task })
}
fn context(partition: &str, account: &str) -> Context {
    Context {
        account: account.into(),
        region: match partition {
            "aws-cn" => "cn-north-1",
            "aws-us-gov" => "us-gov-west-1",
            _ => "us-east-1",
        }
        .into(),
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    }
}
async fn connection(
    store: Arc<Store>,
    services: Option<Discovery>,
    socket: tokio::net::TcpStream,
    peer: SocketAddr,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let (stream, name, partition, account, id) =
        tokio::time::timeout(Duration::from_secs(10), async {
            let hello =
                LazyConfigAcceptor::new(rustls::server::Acceptor::default(), socket).await?;
            let name = hello
                .client_hello()
                .server_name()
                .ok_or_else(|| {
                    invalid("CloudFront HTTPS requires a distribution hostname through SNI")
                })?
                .to_ascii_lowercase();
            let mut headers = HeaderMap::new();
            headers.insert("host", name.parse()?);
            let (doc, partition, account) =
                serving::select(&store, &Uri::from_static("/"), &headers)?
                    .ok_or_else(|| invalid("Unknown CloudFront viewer hostname"))?;
            if !boolean(&doc["DistributionConfig"]["Enabled"])? {
                return Err(invalid("Distribution is disabled").into());
            }
            let ctx = context(&partition, &account);
            let mut viewer = doc["DistributionConfig"]["ViewerCertificate"].clone();
            certificates::normalize(&mut viewer, false)?;
            let named = if serving::default_host(&doc, &name) {
                None
            } else {
                certificates::viewer_material(&store, services.as_ref(), &ctx, &doc).await?
            };
            let material = match named {
                Some(material) => material,
                None => stored(&store)?.1,
            };
            let key = crate::certificates::certified_key(&material)?;
            let (_, leaf) = X509Certificate::from_der(&key.cert[0])
                .map_err(|_| invalid("Invalid viewer certificate"))?;
            if !leaf.validity().is_valid() {
                return Err(invalid("Viewer certificate is expired or not yet valid").into());
            }
            // Check the actual SNI name, including default-certificate aliases and live reimports.
            let names = leaf
                .subject_alternative_name()
                .map_err(|_| invalid("Invalid viewer certificate names"))?;
            let covered = names.is_some_and(|names| {
                names.value.general_names.iter().any(|san| {
                    let GeneralName::DNSName(pattern) = san else {
                        return false;
                    };
                    pattern.eq_ignore_ascii_case(&name)
                        || pattern.strip_prefix("*.").is_some_and(|suffix| {
                            name.split_once('.').is_some_and(|(label, rest)| {
                                !label.is_empty() && rest.eq_ignore_ascii_case(suffix)
                            })
                        })
                })
            });
            if !covered {
                return Err(invalid("Viewer certificate does not cover the TLS hostname").into());
            }
            let current = control::load(&*store.lock()?, &ctx, text(&doc, "Id"))?.0;
            if current["DistributionConfig"] != doc["DistributionConfig"] {
                return Err(invalid("Distribution changed during TLS admission").into());
            }
            let versions: &[_] = if text(&viewer, "MinimumProtocolVersion").trim() == "TLSv1.3_2025"
            {
                &[&rustls::version::TLS13]
            } else {
                &[&rustls::version::TLS13, &rustls::version::TLS12]
            };
            let mut config = rustls::ServerConfig::builder_with_provider(Arc::new(
                rustls::crypto::ring::default_provider(),
            ))
            .with_protocol_versions(versions)?
            .with_no_client_auth()
            .with_cert_resolver(Arc::new(Certificate(Arc::new(key))));
            config.alpn_protocols = if matches!(
                text(&doc["DistributionConfig"], "HttpVersion"),
                "http2" | "http2and3" | "http3"
            ) {
                vec![b"h2".to_vec(), b"http/1.1".to_vec()]
            } else {
                vec![b"http/1.1".to_vec()]
            };
            let stream = hello.into_stream(Arc::new(config)).await?;
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>((
                stream,
                name,
                partition,
                account,
                text(&doc, "Id").to_owned(),
            ))
        })
        .await??;
    let http2 = stream.get_ref().1.alpn_protocol() == Some(b"h2");
    let (closed, closing) = tokio::sync::watch::channel(());
    let service = hyper::service::service_fn(move |mut request: Request<hyper::body::Incoming>| {
        let closing = closing.clone();
        let store = store.clone();
        let services = services.clone();
        let name = name.clone();
        let partition = partition.clone();
        let account = account.clone();
        let id = id.clone();
        async move {
            let authority = request.uri().authority().map(|a| a.as_str().to_owned());
            let header = request
                .headers()
                .get("host")
                .and_then(|h| h.to_str().ok())
                .map(str::to_owned);
            let same_host = |value: &str| {
                value
                    .parse::<axum::http::uri::Authority>()
                    .is_ok_and(|a| a.host().trim_end_matches('.').eq_ignore_ascii_case(&name))
            };
            let host_matches = authority
                .as_deref()
                .or(header.as_deref())
                .is_some_and(same_host)
                && header.as_deref().is_none_or(same_host);
            let result = async {
                if !host_matches {
                    return Err(error(
                        "MisdirectedRequest",
                        "The HTTP hostname must match TLS SNI",
                        StatusCode::MISDIRECTED_REQUEST,
                    ));
                }
                if !request.headers().contains_key("host") {
                    request.headers_mut().insert(
                        "host",
                        authority
                            .as_deref()
                            .unwrap_or(&name)
                            .parse()
                            .map_err(|_| invalid("Invalid viewer hostname"))?,
                    );
                }
                let selected = serving::select(&store, request.uri(), request.headers())?
                    .ok_or_else(|| {
                        error(
                            "NoSuchDistribution",
                            "Distribution no longer exists",
                            StatusCode::NOT_FOUND,
                        )
                    })?;
                if selected.1 != partition || selected.2 != account || text(&selected.0, "Id") != id
                {
                    return Err(error(
                        "MisdirectedRequest",
                        "The connection belongs to another distribution",
                        StatusCode::MISDIRECTED_REQUEST,
                    ));
                }
                request
                    .extensions_mut()
                    .insert(axum::extract::ConnectInfo(peer));
                request.extensions_mut().insert(closing);
                Ok(serving::viewer_request(
                    &store,
                    services.as_ref(),
                    selected,
                    request.map(Body::new),
                    true,
                )
                .await)
            }
            .await;
            Ok::<_, std::convert::Infallible>(result.unwrap_or_else(|e| respond(Err(e))))
        }
    });
    let builder =
        hyper_util::server::conn::auto::Builder::new(hyper_util::rt::TokioExecutor::new());
    let builder = if http2 {
        builder.http2_only()
    } else {
        builder.http1_only()
    };
    builder
        .serve_connection_with_upgrades(hyper_util::rt::TokioIo::new(stream), service)
        .await?;
    // Keep upgraded sockets owned by this connection; dropping Viewer cancels their relay.
    closed.closed().await;
    Ok(())
}
#[derive(Debug)]
struct Certificate(Arc<rustls::sign::CertifiedKey>);
impl rustls::server::ResolvesServerCert for Certificate {
    fn resolve(
        &self,
        _: rustls::server::ClientHello<'_>,
    ) -> Option<Arc<rustls::sign::CertifiedKey>> {
        Some(self.0.clone())
    }
}
pub(super) fn redirect_host(
    store: &Store,
    doc: &Value,
    host: &str,
    explicit: bool,
) -> Result<String, Error> {
    let port: Option<u16> = store
        .lock()?
        .query_row("SELECT port FROM cloudfront_viewer WHERE id=1", [], |r| {
            r.get(0)
        })
        .optional()?;
    let Some(port) = port else {
        return Ok(host.to_owned());
    };
    let host = if explicit {
        format!(
            "{}.cloudfront.localhost",
            text(doc, "Id").to_ascii_lowercase()
        )
    } else {
        host.split(':').next().unwrap_or(host).to_owned()
    };
    Ok(format!("{host}:{port}"))
}
pub(super) async fn origin_roots(
    store: &Store,
    services: Option<&Discovery>,
    ctx: &Context,
) -> Result<rustls::RootCertStore, Error> {
    let mut roots = rustls::RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    let local = {
        let db = store.lock()?;
        let exists: bool=db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='acm_authority')",[],|r|r.get(0))?;
        if exists {
            db.query_row(
                "SELECT json_extract(material,'$.Certificate') FROM acm_authority WHERE id=1",
                [],
                |r| r.get::<_, String>(0),
            )
            .optional()?
        } else {
            None
        }
    };
    let mut authorities: Vec<String> = local.into_iter().collect();
    // Public roots remain usable when an optional local authority is unavailable.
    // Both published and colocated authorities are trusted, without moving certificate ownership.
    if let Some(services) = services
        && services.endpoint("acm").is_ok()
    {
        match services
            .json(
                ctx,
                "acm",
                "AwsEmulatedAcm.GetCertificateAuthority",
                &json!({}),
            )
            .await
        {
            Ok(value) => {
                if let Some(pem) = value["CertificateAuthority"].as_str() {
                    authorities.push(pem.to_owned());
                }
            }
            Err(error) => tracing::debug!(%error,"Local ACM origin trust is unavailable"),
        }
    }
    for authority in authorities {
        for cert in crate::certificates::certificates(&authority)? {
            roots.add(cert).map_err(|e| invalid(e.to_string()))?;
        }
    }
    Ok(roots)
}
