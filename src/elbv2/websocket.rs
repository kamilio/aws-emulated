use super::runtime::failure;
use super::*;
use axum::http::{HeaderMap, Method, StatusCode, Version};
use base64::engine::general_purpose::STANDARD;
use sha1::{Digest, Sha1};
use std::time::Duration;

fn token(headers: &HeaderMap, name: &str, expected: &str) -> bool {
    headers
        .get_all(name)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .any(|v| v.trim().eq_ignore_ascii_case(expected))
}
pub(super) fn requested(request: &axum::extract::Request) -> Result<bool, Error> {
    let headers = request.headers();
    if !headers.contains_key("upgrade") && !token(headers, "connection", "upgrade") {
        return Ok(false);
    }
    if request.method() != Method::GET
        || request.version() != Version::HTTP_11
        || !headers
            .get("upgrade")
            .is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"websocket"))
        || headers.get_all("upgrade").iter().count() != 1
        || headers.get_all("sec-websocket-version").iter().count() != 1
        || !token(headers, "connection", "upgrade")
        || headers
            .get("sec-websocket-version")
            .is_none_or(|v| v != "13")
        || headers.get_all("sec-websocket-key").iter().count() != 1
        || headers.get("sec-websocket-key").is_none_or(|v| {
            STANDARD
                .decode(v.as_bytes())
                .map_or(true, |v| v.len() != 16)
        })
    {
        return Err(failure(
            StatusCode::BAD_REQUEST,
            "Invalid WebSocket handshake",
        ));
    }
    Ok(true)
}
pub(super) fn validate_response(request: &HeaderMap, response: &HeaderMap) -> Result<(), Error> {
    let mut hash = Sha1::new();
    hash.update(request["sec-websocket-key"].as_bytes());
    hash.update(b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11");
    let accept = STANDARD.encode(hash.finalize());
    if !token(response, "connection", "upgrade")
        || response.get_all("upgrade").iter().count() != 1
        || [
            "sec-websocket-accept",
            "sec-websocket-protocol",
            "sec-websocket-extensions",
        ]
        .iter()
        .any(|name| token(response, "connection", name))
        || !response
            .get("upgrade")
            .is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"websocket"))
        || response.get_all("sec-websocket-accept").iter().count() != 1
        || response
            .get("sec-websocket-accept")
            .is_none_or(|v| v.as_bytes() != accept.as_bytes())
        || response.get_all("sec-websocket-protocol").iter().count() > 1
        || response
            .get("sec-websocket-protocol")
            .is_some_and(|chosen| {
                !request
                    .get_all("sec-websocket-protocol")
                    .iter()
                    .filter_map(|v| v.to_str().ok())
                    .flat_map(|v| v.split(','))
                    .any(|v| v.trim().as_bytes() == chosen.as_bytes())
            })
    {
        return Err(failure(
            StatusCode::BAD_GATEWAY,
            "Invalid target WebSocket handshake",
        ));
    }
    Ok(())
}

pub(super) async fn relay(
    app: Arc<App>,
    ctx: Context,
    (group, target): (Value, Value),
    (incoming, outgoing): (hyper::upgrade::OnUpgrade, reqwest::Upgraded),
    idle: Duration,
    mut closed: tokio::sync::watch::Receiver<()>,
    _in_flight: super::selection::InFlight,
) -> Result<(), Error> {
    let incoming = tokio::select! {
        _ = closed.changed() => return Ok(()),
        result = tokio::time::timeout(Duration::from_secs(10), incoming) => result
            .map_err(|_| failure(StatusCode::GATEWAY_TIMEOUT, "Client upgrade timed out"))?
            .map_err(|_| failure(StatusCode::BAD_REQUEST, "Client upgrade failed"))?,
    };
    let (read_in, write_in) = tokio::io::split(hyper_util::rt::TokioIo::new(incoming));
    let (read_out, write_out) = tokio::io::split(outgoing);
    let activity = tokio::sync::Notify::new();
    let transfer = async {
        tokio::try_join!(
            super::network::copy(read_in, write_out, &activity),
            super::network::copy(read_out, write_in, &activity)
        )
    };
    tokio::pin!(transfer);
    let timeout = tokio::time::sleep(idle);
    tokio::pin!(timeout);
    let mut changes = tokio::time::interval(Duration::from_millis(200));
    loop {
        tokio::select! {
            _ = closed.changed() => return Ok(()),
            result = &mut transfer => return result.map(|_| ()).map_err(|e| Error::internal(e.to_string())),
            _ = activity.notified() => timeout.as_mut().reset(tokio::time::Instant::now() + idle),
            _ = &mut timeout => return Ok(()),
            _ = changes.tick() => {
                let db = app.store.lock()?;
                let (_, private) = load(&db, &ctx, "targetgroup", required(&group, "TargetGroupArn")?)?;
                let targets = list(&private, "targets");
                let selected = targets.iter().find(|row| row["Target"]["Id"] == target["Id"] && row["Target"]["Port"] == target["Port"]);
                if selected.is_none_or(|row| row["removeAt"].as_i64().is_some_and(|at| at <= chrono::Utc::now().timestamp_millis())) { return Ok(()); }
            }
        }
    }
}
