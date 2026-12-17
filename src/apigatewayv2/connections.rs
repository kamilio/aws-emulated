use super::*;
use axum::extract::ws::Message;
use chrono::{DateTime, Utc};
use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{Arc, Mutex},
};
use tokio::sync::mpsc;

pub(crate) type Registry = Arc<Mutex<HashMap<String, Connection>>>;

pub(crate) struct Connection {
    api: String,
    stage: String,
    connected: DateTime<Utc>,
    active: DateTime<Utc>,
    identity: Value,
    sender: mpsc::Sender<Message>,
}

pub(super) struct Subscription {
    registry: Registry,
    id: String,
}

impl Subscription {
    pub(super) fn register(
        registry: Registry,
        api: String,
        stage: String,
        id: String,
        peer: SocketAddr,
        agent: String,
    ) -> (Self, mpsc::Receiver<Message>) {
        let (sender, messages) = mpsc::channel(32);
        let connected = Utc::now();
        registry.lock().expect("connections").insert(
            id.clone(),
            Connection {
                api,
                stage,
                connected,
                active: connected,
                sender,
                identity: json!({"sourceIp":peer.ip().to_string(),"userAgent":agent}),
            },
        );
        (Self { registry, id }, messages)
    }

    pub(super) fn touch(&self) {
        if let Some(entry) = self.registry.lock().expect("connections").get_mut(&self.id) {
            entry.active = Utc::now();
        }
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        self.registry.lock().expect("connections").remove(&self.id);
    }
}

fn exception(status: StatusCode, code: &str) -> Error {
    let mut error = Error::new(code, code);
    error.status = status;
    error
}

pub(super) fn manage(
    registry: &Registry,
    api: &str,
    stage: &str,
    id: &str,
    method: &Method,
    body: Bytes,
) -> Result<Response, Error> {
    let gone = || exception(StatusCode::GONE, "GoneException");
    let id = percent_encoding::percent_decode_str(id)
        .decode_utf8()
        .map_err(|_| gone())?;
    let mut entries = registry.lock().expect("connections");
    let entry = entries
        .get_mut(id.as_ref())
        .filter(|c| c.api == api && c.stage == stage)
        .ok_or_else(gone)?;
    match method.as_str() {
        "GET" => Ok(axum::Json(json!({
            "connectedAt":entry.connected.to_rfc3339(),
            "lastActiveAt":entry.active.to_rfc3339(),
            "identity":entry.identity,
        }))
        .into_response()),
        "POST" => {
            if body.len() > 128 * 1024 {
                return Err(exception(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "PayloadTooLargeException",
                ));
            }
            let text = std::str::from_utf8(&body)
                .map_err(|_| invalid("WebSocket messages must be UTF-8"))?;
            entry
                .sender
                .try_send(Message::Text(text.into()))
                .map_err(|e| match e {
                    mpsc::error::TrySendError::Full(_) => {
                        exception(StatusCode::TOO_MANY_REQUESTS, "LimitExceededException")
                    }
                    mpsc::error::TrySendError::Closed(_) => gone(),
                })?;
            entry.active = Utc::now();
            Ok(StatusCode::OK.into_response())
        }
        "DELETE" => {
            entries.remove(id.as_ref());
            Ok(StatusCode::NO_CONTENT.into_response())
        }
        _ => Err(Error::unsupported(method.as_str())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slow_client_backpressure_and_cleanup() {
        let registry = Registry::default();
        let (connection, mut messages) = Subscription::register(
            registry.clone(),
            "api".into(),
            "stage".into(),
            "id".into(),
            "127.0.0.1:4000".parse().unwrap(),
            "test".into(),
        );
        let post = || {
            manage(
                &registry,
                "api",
                "stage",
                "id",
                &Method::POST,
                Bytes::from_static(b"message"),
            )
        };
        for _ in 0..messages.max_capacity() {
            assert_eq!(post().unwrap().status(), StatusCode::OK);
        }
        let error = post().unwrap_err();
        assert_eq!(error.status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(error.code, "LimitExceededException");
        messages.try_recv().unwrap();
        assert!(post().is_ok());
        drop(connection);
        assert_eq!(post().unwrap_err().status, StatusCode::GONE);
    }
}
