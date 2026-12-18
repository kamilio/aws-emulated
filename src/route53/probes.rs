//! Native health checks for services running alongside the emulator.
use super::*;
use http_body_util::BodyExt;
use std::{sync::Arc, time::Duration};
use tokio::{net::TcpStream, task::JoinSet, time::timeout};
use tokio_rustls::{
    TlsConnector,
    rustls::{self, pki_types::ServerName},
};

type ProbeError = Box<dyn std::error::Error + Send + Sync>;

async fn probe(
    connector: &TlsConnector,
    store: &Store,
    account: &str,
    config: &Value,
) -> Result<(), ProbeError> {
    if (config.get("HealthCheckSourceId").is_some() || config.get("IPAddress").is_none())
        && let Some(reason) = source_network::failure(store, account, config)
            .map_err(|_| "health check source lookup failed")?
    {
        return Err(reason.into());
    }
    let port = config["Port"].as_u64().unwrap() as u16;
    let address = (std::net::Ipv4Addr::LOCALHOST, port);
    let tcp = config["Type"] == "TCP";
    let socket = timeout(
        Duration::from_secs(if tcp { 10 } else { 4 }),
        TcpStream::connect(address),
    )
    .await
    .map_err(|_| "connection timed out")?
    .map_err(|_| "connection failed")?;
    if tcp {
        return Ok(());
    }
    let tls = matches!(config["Type"].as_str(), Some("HTTPS" | "HTTPS_STR_MATCH"));
    let host = config["FullyQualifiedDomainName"]
        .as_str()
        .unwrap_or("127.0.0.1");
    let default_port = if tls { 443 } else { 80 };
    let authority = if port == default_port {
        host.to_owned()
    } else {
        format!("{host}:{port}")
    };
    let path = text(config, "ResourcePath");
    let path = if path.starts_with('/') {
        path.to_owned()
    } else {
        format!("/{path}")
    };
    let request = hyper::Request::get(path.parse::<hyper::http::uri::PathAndQuery>()?)
        .header("Host", authority)
        .body(axum::body::Body::empty())?;
    let send = async {
        if !tls {
            return send_request(socket, request).await;
        }
        let ip = ServerName::IpAddress(address.0.into());
        let sni = config["EnableSNI"] == true;
        let name = if sni {
            ServerName::try_from(host.to_owned())?
        } else {
            ip.clone()
        };
        let mut stream = connector.connect(name.clone(), socket).await?;
        // Route 53 retries a name mismatch without SNI before issuing the HTTP request.
        if matches!(name, ServerName::DnsName(_)) {
            let certs = stream
                .get_ref()
                .1
                .peer_certificates()
                .and_then(|chain| chain.first())
                .ok_or("Missing server certificate")?;
            let cert = rustls::server::ParsedCertificate::try_from(certs)?;
            if rustls::client::verify_server_name(&cert, &name).is_err() {
                drop(stream);
                stream = connector
                    .connect(ip, TcpStream::connect(address).await?)
                    .await?;
            }
        }
        send_request(stream, request).await
    };
    let response = timeout(Duration::from_secs(2), send)
        .await
        .map_err(|_| "response timed out")?
        .map_err(|_| {
            if tls {
                "HTTPS request failed"
            } else {
                "HTTP request failed"
            }
        })?;
    if !response.status().is_success() && !response.status().is_redirection() {
        return Err(format!("HTTP {}", response.status()).into());
    }
    if let Some(needle) = config["SearchString"].as_str()
        && !timeout(
            Duration::from_secs(2),
            matches_body(response.into_body(), needle.as_bytes()),
        )
        .await
        .map_err(|_| "response body timed out")?
        .map_err(|_| "response body read failed")?
    {
        return Err("string match failed".into());
    }
    Ok(())
}

async fn send_request(
    stream: impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    request: hyper::Request<axum::body::Body>,
) -> Result<hyper::Response<hyper::body::Incoming>, ProbeError> {
    let (mut sender, connection) =
        hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(stream)).await?;
    tokio::spawn(connection);
    Ok(sender.send_request(request).await?)
}

async fn matches_body(
    mut response: hyper::body::Incoming,
    needle: &[u8],
) -> Result<bool, hyper::Error> {
    let mut body = Vec::new();
    while let Some(frame) = response.frame().await {
        let Ok(chunk) = frame?.into_data() else {
            continue;
        };
        let start = body.len().saturating_sub(needle.len() - 1);
        body.extend_from_slice(&chunk[..chunk.len().min(5120 - body.len())]);
        if body[start..].windows(needle.len()).any(|w| w == needle) {
            return Ok(true);
        }
        if body.len() == 5120 {
            break;
        }
    }
    Ok(false)
}

fn due(store: &Store) -> Result<Vec<(String, Value)>, Error> {
    let db = store.lock()?;
    let mut stmt = db.prepare(
        "SELECT account,document FROM route53_health_checks
        WHERE json_extract(document,'$.HealthCheckConfig.Port') IS NOT NULL
          AND NOT json_extract(document,'$.HealthCheckConfig.Disabled')
          AND coalesce(json_extract(internal,'$.NextCheck'),0) <= ?1",
    )?;
    let mut checks = Vec::new();
    for row in stmt.query_map([chrono::Utc::now().timestamp_millis()], |row| {
        Ok((row.get(0)?, row.get::<_, String>(1)?))
    })? {
        let (account, raw) = row?;
        checks.push((account, serde_json::from_str(&raw)?));
    }
    Ok(checks)
}

fn record(
    store: &Store,
    account: &str,
    doc: &Value,
    result: Result<(), ProbeError>,
) -> Result<(), Error> {
    let ok = result.is_ok();
    let db = store.lock()?;
    let id = required(doc, "Id")?;
    // A concurrent update or deletion supersedes this sample. Preserve tag changes.
    let Some(raw) = db.query_row("SELECT internal FROM route53_health_checks WHERE account=?1 AND id=?2 AND json_extract(document,'$.HealthCheckVersion')=?3",
        params![account,id,doc["HealthCheckVersion"].as_i64()], |r| r.get::<_,String>(0)).optional()? else { return Ok(()) };
    let mut state: Value = serde_json::from_str(&raw)?;
    let config = &doc["HealthCheckConfig"];
    let healthy = state["Healthy"].as_bool().unwrap_or(true);
    let streak = if healthy == ok {
        0
    } else {
        state["Streak"].as_u64().unwrap_or(0) + 1
    };
    let changed = streak >= config["FailureThreshold"].as_u64().unwrap();
    state["Streak"] = json!(if changed { 0 } else { streak });
    state["Healthy"] = json!(if changed { ok } else { healthy });
    let now = chrono::Utc::now();
    state["NextCheck"] =
        json!(now.timestamp_millis() + config["RequestInterval"].as_i64().unwrap() * 1000);
    state["CheckedTime"] = json!(now.to_rfc3339());
    if let Err(error) = result {
        state["LastFailureRegions"] = config["Regions"].clone();
        state["LastFailureReason"] = json!(format!("Failure: {error}"));
        state["LastFailureTime"] = state["CheckedTime"].clone();
    }
    db.execute(
        "UPDATE route53_health_checks SET internal=?3 WHERE account=?1 AND id=?2",
        params![account, id, state.to_string()],
    )?;
    Ok(())
}

pub async fn monitor(store: Arc<Store>) {
    let client = match crate::backend_tls::connector() {
        Ok(client) => client,
        Err(error) => {
            tracing::error!(%error,"Unable to initialize Route 53 checks");
            return;
        }
    };
    let mut tasks = JoinSet::new();
    let mut pending = std::collections::HashSet::new();
    loop {
        while let Some(result) = tasks.try_join_next() {
            if let Ok(key) = result {
                pending.remove(&key);
            }
        }
        match due(&store) {
            Ok(checks) => {
                for (account, doc) in checks {
                    if tasks.len() >= 32 {
                        break;
                    }
                    let key = (
                        text(&doc, "Id").to_owned(),
                        doc["HealthCheckVersion"].as_u64(),
                    );
                    if !pending.insert(key.clone()) {
                        continue;
                    }
                    let client = client.clone();
                    let store = store.clone();
                    tasks.spawn(async move {
                        let config = &doc["HealthCheckConfig"];
                        let result = probe(&client, &store, &account, config).await;
                        if let Err(error) = record(&store, &account, &doc, result) {
                            tracing::warn!(%error,"Failed to store Route 53 health check");
                        }
                        key
                    });
                }
            }
            Err(error) => tracing::warn!(%error,"Failed to list Route 53 health checks"),
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}
