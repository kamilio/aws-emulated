//! TCP/TLS listeners share the persistent ELB target catalog and health monitor.
use super::*;
use std::{
    net::SocketAddr,
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpStream,
    sync::Notify,
};
use tokio_rustls::rustls::{
    self,
    pki_types::{CertificateDer, ServerName, UnixTime},
};

pub(super) fn is_network(resource: &Value) -> bool {
    resource["Type"] == "network" || matches!(resource["Protocol"].as_str(), Some("TCP" | "TLS"))
}

pub(super) async fn serve(
    app: &Arc<App>,
    ctx: &Context,
    listener: &str,
    sequence: &AtomicU64,
    stream: TcpStream,
    tls: Option<Arc<rustls::ServerConfig>>,
) -> Result<(), Error> {
    if let Some(tls) = tls {
        let stream = tokio::time::timeout(
            Duration::from_secs(10),
            tokio_rustls::TlsAcceptor::from(tls).accept(stream),
        )
        .await
        .map_err(|_| Error::internal("Network listener TLS handshake timed out"))?
        .map_err(|e| Error::internal(e.to_string()))?;
        forward(app, ctx, listener, sequence, stream).await
    } else {
        forward(app, ctx, listener, sequence, stream).await
    }
}

async fn forward<I: AsyncRead + AsyncWrite + Unpin>(
    app: &Arc<App>,
    ctx: &Context,
    listener: &str,
    sequence: &AtomicU64,
    stream: I,
) -> Result<(), Error> {
    let (group, target, idle) = {
        let db = app.store.lock()?;
        let (listener, settings) = load(&db, ctx, "listener", listener)?;
        // Select once per connection. Later weight changes affect new clients;
        // active TCP/TLS streams keep their backend and ordinary drain policy.
        let (selected, _) = super::forwarding::select(
            &db,
            ctx,
            required(&listener, "LoadBalancerArn")?,
            &listener["DefaultActions"][0],
            &axum::http::HeaderMap::new(),
        )?;
        let (group, private) = load(&db, ctx, "targetgroup", &selected)?;
        let targets = list(&private, "targets")
            .into_iter()
            .filter(|t| t.get("removeAt").is_none())
            .collect::<Vec<_>>();
        let mut candidates = targets
            .iter()
            .filter(|t| t["health"]["State"] == "healthy")
            .collect::<Vec<_>>();
        if candidates.is_empty() {
            candidates = targets.iter().collect();
        }
        if candidates.is_empty() {
            return Err(Error::new(
                "Target.NotRegistered",
                "Network listener has no registered targets",
            ));
        }
        let index = sequence.fetch_add(1, Ordering::Relaxed) as usize % candidates.len();
        let idle = if listener["Protocol"] == "TCP" {
            settings["attributes"]["tcp.idle_timeout.seconds"]
                .as_str()
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(350)
        } else {
            350
        };
        (
            group,
            candidates[index]["Target"].clone(),
            Duration::from_secs(idle),
        )
    };
    let port = target["Port"].as_u64().expect("target port") as u16;
    let address = super::runtime::address(app, ctx, &group, &target, port).await?;
    let address: SocketAddr = format!("{address}:{port}")
        .parse()
        .map_err(|_| Error::internal("Invalid network target address"))?;
    let backend = tokio::time::timeout(Duration::from_secs(10), TcpStream::connect(address))
        .await
        .map_err(|_| Error::internal("Network target connection timed out"))?
        .map_err(|e| Error::internal(e.to_string()))?;
    if group["Protocol"] == "TLS" {
        let config = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .map_err(|e| Error::internal(e.to_string()))?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(BackendCertificate))
        .with_no_client_auth();
        let name = ServerName::IpAddress(address.ip().into());
        let backend = tokio::time::timeout(
            Duration::from_secs(10),
            tokio_rustls::TlsConnector::from(Arc::new(config)).connect(name, backend),
        )
        .await
        .map_err(|_| Error::internal("Network target TLS handshake timed out"))?
        .map_err(|e| Error::internal(e.to_string()))?;
        relay(app, ctx, &group, &target, idle, stream, backend).await
    } else {
        relay(app, ctx, &group, &target, idle, stream, backend).await
    }
}

pub(super) async fn copy<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(
    mut reader: R,
    mut writer: W,
    activity: &Notify,
) -> std::io::Result<()> {
    let mut buffer = [0; 16384];
    loop {
        let count = reader.read(&mut buffer).await?;
        if count == 0 {
            return writer.shutdown().await;
        }
        activity.notify_one();
        writer.write_all(&buffer[..count]).await?;
        activity.notify_one();
    }
}

async fn relay<I: AsyncRead + AsyncWrite + Unpin, O: AsyncRead + AsyncWrite + Unpin>(
    app: &Arc<App>,
    ctx: &Context,
    group: &Value,
    target: &Value,
    idle: Duration,
    incoming: I,
    outgoing: O,
) -> Result<(), Error> {
    let activity = Notify::new();
    let (read_in, write_in) = tokio::io::split(incoming);
    let (read_out, write_out) = tokio::io::split(outgoing);
    let transfer = async {
        tokio::try_join!(
            copy(read_in, write_out, &activity),
            copy(read_out, write_in, &activity)
        )
    };
    tokio::pin!(transfer);
    let timeout = tokio::time::sleep(idle);
    tokio::pin!(timeout);
    let mut changes = tokio::time::interval(Duration::from_millis(500));
    loop {
        tokio::select! {
            result=&mut transfer=>return result.map(|_|()).map_err(|e|Error::internal(e.to_string())),
            _=activity.notified()=>timeout.as_mut().reset(tokio::time::Instant::now()+idle),
            _=&mut timeout=>return Ok(()),
            _=changes.tick()=>{
                let db=app.store.lock()?;
                let (_,private)=load(&db,ctx,"targetgroup",required(group,"TargetGroupArn")?)?;
                let targets=list(&private,"targets");
                let selected=targets.iter().find(|t|t["Target"]["Id"]==target["Id"] && t["Target"]["Port"]==target["Port"]);
                let attrs=&private["attributes"];
                let deregistered=selected.is_none_or(|t|t["removeAt"].as_i64().is_some_and(|at|at<=chrono::Utc::now().timestamp_millis()));
                if deregistered && attrs["deregistration_delay.connection_termination.enabled"]=="true" {return Ok(());}
                let healthy=targets.iter().any(|t|t.get("removeAt").is_none() && t["health"]["State"]=="healthy");
                if healthy && selected.is_some_and(|t|t["health"]["State"]=="unhealthy") && attrs["target_health_state.unhealthy.connection_termination.enabled"]!="false" {return Ok(());}
            }
        }
    }
}

// AWS NLB encrypts TLS target connections without validating the target's certificate.
// Still verify the handshake signatures, so a peer must possess its advertised key.
#[derive(Debug)]
struct BackendCertificate;
impl rustls::client::danger::ServerCertVerifier for BackendCertificate {
    fn verify_server_cert(
        &self,
        _: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }
    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        signature: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            signature,
            &rustls::crypto::ring::default_provider().signature_verification_algorithms,
        )
    }
    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        signature: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            signature,
            &rustls::crypto::ring::default_provider().signature_verification_algorithms,
        )
    }
    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        rustls::crypto::ring::default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}
