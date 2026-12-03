//! Kafka requests and native consumers shared by MSK, Lambda and Firehose.
#[cfg(any(feature = "lambda", feature = "firehose", feature = "msk"))]
pub(crate) mod client;
#[cfg(any(feature = "lambda", feature = "firehose", feature = "msk"))]
pub(crate) mod codec;
#[cfg(feature = "msk")]
pub mod pipes;
#[cfg(any(feature = "lambda", feature = "msk"))]
pub(crate) mod records;
#[cfg(any(feature = "lambda", feature = "msk"))]
mod scram;
#[cfg(feature = "msk")]
pub mod source;
use crate::Error;
use bytes::{Buf, BytesMut};
use kafka_protocol::{
    messages::{RequestHeader, ResponseHeader},
    protocol::{Decodable, Encodable, HeaderVersion, Request},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};
fn failure(error: impl std::fmt::Display) -> Error {
    Error::new("KafkaOperationFailed", format!("Kafka: {error}"))
}

pub async fn exchange<Q: Request>(
    socket: &mut TcpStream,
    client_id: &'static str,
    version: i16,
    value: Q,
) -> Result<Q::Response, Error> {
    let mut bytes = BytesMut::new();
    RequestHeader::default()
        .with_request_api_key(Q::KEY)
        .with_request_api_version(version)
        .with_correlation_id(1)
        .with_client_id(Some(client_id.into()))
        .encode(&mut bytes, Q::header_version(version))
        .map_err(failure)?;
    value.encode(&mut bytes, version).map_err(failure)?;
    socket
        .write_i32(i32::try_from(bytes.len()).map_err(failure)?)
        .await
        .map_err(failure)?;
    socket.write_all(&bytes).await.map_err(failure)?;
    let length = socket.read_i32().await.map_err(failure)?;
    if !(4..=128 * 1024 * 1024).contains(&length) {
        return Err(failure("Invalid response size"));
    }
    let mut response = vec![0; length as usize];
    socket.read_exact(&mut response).await.map_err(failure)?;
    let mut response = bytes::Bytes::from(response);
    let header = ResponseHeader::decode(&mut response, Q::Response::header_version(version))
        .map_err(failure)?;
    if header.correlation_id != 1 {
        return Err(failure("Response correlation mismatch"));
    }
    let value = Q::Response::decode(&mut response, version).map_err(failure)?;
    if response.has_remaining() {
        return Err(failure("Unexpected response bytes"));
    }
    Ok(value)
}
