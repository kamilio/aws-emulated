//! Native health checks for services running alongside the emulator.
use super::*;
use std::{sync::Arc, time::Duration};
use tokio::task::JoinSet;

async fn probe(client: &reqwest::Client, config: &Value) -> Result<bool, reqwest::Error> {
    let port = config["Port"].as_u64().unwrap() as u16;
    if config["Type"] == "TCP" {
        return Ok(
            tokio::net::TcpStream::connect((std::net::Ipv4Addr::LOCALHOST, port))
                .await
                .is_ok(),
        );
    }
    let mut url = reqwest::Url::parse("http://127.0.0.1/").unwrap();
    url.set_port(Some(port)).unwrap();
    let path = text(config, "ResourcePath");
    let (path, query) = path
        .split_once('?')
        .map_or((path, None), |(p, q)| (p, Some(q)));
    url.set_path(path);
    url.set_query(query);
    let mut request = client.get(url);
    if let Some(host) = config["FullyQualifiedDomainName"].as_str() {
        let host = if port == 80 {
            host.to_owned()
        } else {
            format!("{host}:{port}")
        };
        request = request.header("Host", host);
    }
    let mut response = request.send().await?;
    if !response.status().is_success() && !response.status().is_redirection() {
        return Ok(false);
    }
    if config["Type"] != "HTTP_STR_MATCH" {
        return Ok(true);
    }
    let needle = text(config, "SearchString").as_bytes();
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await? {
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
        WHERE json_extract(document,'$.HealthCheckConfig.IPAddress')='127.0.0.1'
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

fn record(store: &Store, account: &str, doc: &Value, ok: bool) -> Result<(), Error> {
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
    if !ok {
        state["LastFailureTime"] = state["CheckedTime"].clone();
    }
    db.execute(
        "UPDATE route53_health_checks SET internal=?3 WHERE account=?1 AND id=?2",
        params![account, id, state.to_string()],
    )?;
    Ok(())
}

pub async fn monitor(store: Arc<Store>) {
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(4))
        .pool_max_idle_per_host(0)
        .build()
        .unwrap();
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
                        let seconds = if config["Type"] == "TCP" { 10 } else { 6 };
                        let ok = matches!(
                            tokio::time::timeout(
                                Duration::from_secs(seconds),
                                probe(&client, config)
                            )
                            .await,
                            Ok(Ok(true))
                        );
                        if let Err(error) = record(&store, &account, &doc, ok) {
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
