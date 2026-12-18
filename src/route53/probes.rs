//! Native health checks for services running alongside the emulator.
use super::*;
use http_body_util::BodyExt;
use std::{
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};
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
    timings: &mut Vec<(&'static str, Duration)>,
) -> Result<(), ProbeError> {
    if (config.get("HealthCheckSourceId").is_some() || config.get("IPAddress").is_none())
        && let Some(reason) = source_network::failure(store, account, config)
            .map_err(|_| "health check source lookup failed")?
    {
        return Err(reason.into());
    }
    let port = config["Port"].as_u64().unwrap() as u16;
    let ip = if config["IPAddress"] == "::1" {
        std::net::IpAddr::V6(std::net::Ipv6Addr::LOCALHOST)
    } else {
        std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)
    };
    let address = (ip, port);
    let tcp = config["Type"] == "TCP";
    let start = Instant::now();
    let socket = timeout(
        Duration::from_secs(if tcp { 10 } else { 4 }),
        TcpStream::connect(address),
    )
    .await
    .map_err(|_| "connection timed out")?
    .map_err(|_| "connection failed")?;
    timings.push(("ConnectionTime", start.elapsed()));
    if tcp {
        return Ok(());
    }
    let tls = matches!(config["Type"].as_str(), Some("HTTPS" | "HTTPS_STR_MATCH"));
    let host = config["FullyQualifiedDomainName"]
        .as_str()
        .unwrap_or(if ip.is_ipv6() { "[::1]" } else { "127.0.0.1" });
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
            return send_request(socket, request, timings).await;
        }
        let ip = ServerName::IpAddress(address.0.into());
        let sni = config["EnableSNI"] == true;
        let name = if sni {
            ServerName::try_from(host.to_owned())?
        } else {
            ip.clone()
        };
        let handshake = Instant::now();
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
        timings.push(("SSLHandshakeTime", handshake.elapsed()));
        send_request(stream, request, timings).await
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
    timings: &mut Vec<(&'static str, Duration)>,
) -> Result<hyper::Response<hyper::body::Incoming>, ProbeError> {
    // Hyper returns after parsing the headers. Record the first decrypted byte instead.
    let first = Arc::new(OnceLock::new());
    let observed = first.clone();
    let start = Instant::now();
    let stream = tokio_util::io::InspectReader::new(stream, move |bytes: &[u8]| {
        if !bytes.is_empty() {
            observed.get_or_init(|| start.elapsed());
        }
    });
    let (mut sender, connection) =
        hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(stream)).await?;
    tokio::spawn(connection);
    let response = sender.send_request(request).await;
    if let Some(elapsed) = first.get() {
        timings.push(("TimeToFirstByte", *elapsed));
    }
    Ok(response?)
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

struct Sample {
    region: &'static str,
    result: Result<(), ProbeError>,
    timings: Vec<(&'static str, Duration)>,
    time: chrono::DateTime<chrono::Utc>,
}

fn record(store: &Store, account: &str, doc: &Value, samples: Vec<Sample>) -> Result<(), Error> {
    let mut connection = store.lock()?;
    let db = connection.transaction()?;
    let id = required(doc, "Id")?;
    // A concurrent update or deletion supersedes this sample. Preserve tag changes.
    let Some(raw) = db.query_row("SELECT internal FROM route53_health_checks WHERE account=?1 AND id=?2 AND json_extract(document,'$.HealthCheckVersion')=?3",
        params![account,id,doc["HealthCheckVersion"].as_i64()], |r| r.get::<_,String>(0)).optional()? else { return Ok(()) };
    let mut state: Value = serde_json::from_str(&raw)?;
    let config = &doc["HealthCheckConfig"];
    let now = chrono::Utc::now();
    state["NextCheck"] =
        json!(now.timestamp_millis() + config["RequestInterval"].as_i64().unwrap() * 1000);
    state["CheckedTime"] = json!(now.to_rfc3339());
    let dimensions = json!([{"Name":"HealthCheckId","Value":id}]);
    let mut metrics = Vec::new();
    let mut healthy_count = 0;
    let total = samples.len();
    let failed = samples.iter().any(|sample| sample.result.is_err());
    let mut failures = json!({});
    for sample in samples {
        let region = sample.region;
        let ok = sample.result.is_ok();
        // Adopt the shared streak when upgrading a check created before regional probes.
        let previous = state["Checkers"].get(region).unwrap_or(&state);
        let mut healthy = previous["Healthy"].as_bool().unwrap_or(true);
        let mut streak = if healthy == ok {
            0
        } else {
            previous["Streak"].as_u64().unwrap_or(0) + 1
        };
        if streak >= config["FailureThreshold"].as_u64().unwrap() {
            healthy = ok;
            streak = 0;
        }
        healthy_count += usize::from(healthy);
        let time = sample.time.to_rfc3339();
        let reason = sample.result.err().map(|error| format!("Failure: {error}"));
        if let Some(message) = &reason {
            failures[region] = json!({"Status":message,"CheckedTime":time});
        } else if let Some(report) = state["Failures"].get(region) {
            failures[region] = report.clone();
        }
        let status = if healthy ^ (config["Inverted"] == true) {
            "Success: local health check is healthy"
        } else {
            reason
                .as_deref()
                .unwrap_or("Failure: local health check is unhealthy")
        };
        state["Checkers"][region] = json!({"Healthy":healthy,"Streak":streak,
            "Report":{"Status":status,"CheckedTime":time}});
        if config["MeasureLatency"] == true {
            for (name, elapsed) in sample.timings {
                let mut metric = json!({"MetricName":name,"Value":elapsed.as_secs_f64()*1000.0,
                    "Unit":"Milliseconds","Timestamp":sample.time.timestamp_millis() as f64 / 1000.0,"Dimensions":dimensions});
                metrics.push(metric.clone());
                metric["Dimensions"] = json!([dimensions[0], {"Name":"Region","Value":region}]);
                metrics.push(metric);
            }
        }
    }
    if failed {
        state["Failures"] = failures;
    }
    // Route 53 considers an endpoint healthy only when more than 18% agree.
    let healthy = healthy_count * 100 > total * 18;
    let status = healthy ^ (config["Inverted"] == true);
    #[cfg(feature = "servicediscovery")]
    if let (Some(service), Some(instance)) = (
        state["CloudMapService"].as_str(),
        state["CloudMapInstance"].as_str(),
    ) {
        let health = if status { "HEALTHY" } else { "UNHEALTHY" };
        db.execute(
            "UPDATE discovery_instances SET health=?3 WHERE service=?1 AND id=?2 AND health<>?3",
            params![service, instance, health],
        )?;
    }
    state["Healthy"] = json!(healthy);
    db.execute(
        "UPDATE route53_health_checks SET internal=?3 WHERE account=?1 AND id=?2",
        params![account, id, state.to_string()],
    )?;
    let timestamp = now.timestamp_millis() as f64 / 1000.0;
    metrics.push(json!({"MetricName":"HealthCheckStatus","Value":u8::from(status),"Unit":"None","Timestamp":timestamp,"Dimensions":dimensions}));
    metrics.push(json!({"MetricName":"HealthCheckPercentageHealthy","Value":healthy_count as f64 * 100.0 / total as f64,"Unit":"Percent","Timestamp":timestamp,"Dimensions":dimensions}));
    let ctx = metric_context(account.to_owned());
    crate::service_metrics::enqueue(
        &db,
        &ctx,
        &json!({"Namespace":"AWS/Route53","MetricData":metrics}),
    )?;
    db.commit()?;
    Ok(())
}

pub(super) fn metric_context(account: String) -> Context {
    Context {
        account,
        region: "us-east-1".into(),
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    }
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
    let mut next_metrics = Instant::now();
    loop {
        if Instant::now() >= next_metrics {
            if let Err(error) = health::publish_metrics(&store) {
                tracing::warn!(%error, "Failed to publish Route 53 health metrics");
            }
            next_metrics = Instant::now() + Duration::from_secs(1);
        }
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
                        let regions = health::CHECKER_REGIONS.into_iter().filter(|region| {
                            config["Regions"]
                                .as_array()
                                .is_none_or(|selected| selected.iter().any(|r| r == *region))
                        });
                        let samples = futures_util::future::join_all(regions.map(|region| async {
                            let mut timings = Vec::with_capacity(3);
                            let result =
                                probe(&client, &store, &account, config, &mut timings).await;
                            Sample {
                                region,
                                result,
                                timings,
                                time: chrono::Utc::now(),
                            }
                        }))
                        .await;
                        if let Err(error) = record(&store, &account, &doc, samples) {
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
