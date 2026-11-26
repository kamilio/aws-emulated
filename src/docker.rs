use crate::Error;
use axum::{
    body::{Body, Bytes},
    http::{Method, Request, StatusCode},
};
use std::{path::Path, process::Stdio};
use tokio::process::Command;

// Dial through the CLI so Engine requests retain the user's Docker context/TLS/SSH settings.
// Request bodies, including application environment values, never enter process arguments.
pub(crate) async fn request(
    docker: &Path,
    method: Method,
    path: &str,
    body: Vec<u8>,
) -> Result<(StatusCode, Bytes), Error> {
    let mut child = Command::new(docker)
        .args(["system", "dial-stdio"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .map_err(|error| Error::internal(format!("Unable to connect to Docker: {error}")))?;
    let io = tokio::io::join(
        child.stdout.take().expect("stdout"),
        child.stdin.take().expect("stdin"),
    );
    let (mut sender, connection) =
        hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(io))
            .await
            .map_err(|error| Error::internal(format!("Docker handshake failed: {error}")))?;
    let request = Request::builder()
        .method(method)
        .uri(path)
        .header("host", "docker")
        .header("connection", "close")
        .header("content-type", "application/json")
        .body(Body::from(body))
        .expect("Docker request");
    let (_, response) = tokio::try_join!(
        async {
            connection
                .await
                .map_err(|error| Error::internal(format!("Docker connection failed: {error}")))
        },
        async {
            let response = sender
                .send_request(request)
                .await
                .map_err(|error| Error::internal(format!("Docker request failed: {error}")))?;
            let status = response.status();
            let bytes = axum::body::to_bytes(Body::new(response.into_body()), 16 * 1024 * 1024)
                .await
                .map_err(|error| {
                    Error::internal(format!("Reading Docker response failed: {error}"))
                })?;
            Ok((status, bytes))
        }
    )?;
    Ok(response)
}
