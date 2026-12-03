use super::runtime::failure;
use super::*;
use axum::http::StatusCode;
use std::time::Duration;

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
