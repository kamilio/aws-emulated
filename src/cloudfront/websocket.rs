use super::*;
use axum::{body::Body, http::Request};
use hyper::upgrade::OnUpgrade;
use std::time::Duration;
use tokio::sync::watch;

pub(super) struct Upgrade {
    incoming: OnUpgrade,
    closed: Option<watch::Receiver<()>>,
}
impl Upgrade {
    pub(super) fn take(request: &mut Request<Body>) -> Result<Option<Self>, Error> {
        if !crate::websocket::requested(request)? {
            return Ok(None);
        }
        Ok(Some(Self {
            incoming: hyper::upgrade::on(&mut *request),
            closed: request.extensions_mut().remove::<watch::Receiver<()>>(),
        }))
    }

    pub(super) fn relay(mut self, outgoing: OnUpgrade) {
        tokio::spawn(async move {
            let tunnel = async {
                let (incoming, outgoing) = tokio::time::timeout(Duration::from_secs(10), async {
                    tokio::try_join!(self.incoming, outgoing)
                })
                .await
                .map_err(|e| e.to_string())?
                .map_err(|e| e.to_string())?;
                tokio::io::copy_bidirectional(
                    &mut hyper_util::rt::TokioIo::new(incoming),
                    &mut hyper_util::rt::TokioIo::new(outgoing),
                )
                .await
                .map_err(|e| e.to_string())?;
                Ok::<_, String>(())
            };
            let closed = async {
                if let Some(closed) = &mut self.closed {
                    let _ = closed.changed().await;
                } else {
                    std::future::pending::<()>().await;
                }
            };
            tokio::select! {
                _ = closed => {},
                result = tunnel => if let Err(error) = result {
                    tracing::debug!(%error, "CloudFront WebSocket connection closed");
                },
            }
        });
    }
}
