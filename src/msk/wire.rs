use super::{Broker, Error};
use axum::http::StatusCode;
use kafka_protocol::protocol::Request;
use std::time::Duration;
use tokio::net::TcpStream;

pub(super) async fn request<Q: Request>(
    brokers: &[Broker],
    node: usize,
    version: i16,
    value: Q,
) -> Result<Q::Response, Error> {
    let failure = |message: String| {
        let mut error = Error::new("ClusterConnectivityException", message);
        error.status = StatusCode::CONFLICT;
        error
    };
    let port = brokers
        .get(node)
        .and_then(|broker| broker.control)
        .ok_or_else(|| failure("Missing native broker control listener".into()))?;
    tokio::time::timeout(Duration::from_secs(20), async {
        let mut socket = TcpStream::connect(("127.0.0.1", port))
            .await
            .map_err(|error| failure(error.to_string()))?;
        aws_mock::kafka_wire::exchange(&mut socket, "aws-emulated-msk", version, value)
            .await
            .map_err(|error| failure(error.message))
    })
    .await
    .map_err(|_| {
        let mut error = Error::new("KafkaTimeoutException", "Native Kafka request timed out");
        error.status = StatusCode::CONFLICT;
        error
    })?
}
