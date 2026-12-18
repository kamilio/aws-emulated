use super::*;
use crate::eventstream::frame;
use axum::{body::Body, http::HeaderValue};
use http_body_util::BodyExt;
use runtime::{Output, failure_output};
use tokio::sync::{mpsc, oneshot};

pub(super) struct Sender {
    content_type: oneshot::Sender<HeaderValue>,
    chunks: mpsc::Sender<Bytes>,
}

pub(super) enum Invocation {
    Buffered(Output),
    Streaming(
        HeaderValue,
        mpsc::Receiver<Bytes>,
        tokio::task::JoinHandle<Result<Output, Error>>,
    ),
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn start(
    runtimes: std::sync::Arc<Runtimes>,
    ctx: Context,
    config: Value,
    code: Vec<u8>,
    payload: Bytes,
    client_context: Option<String>,
    logs: bool,
    request_id: String,
) -> Result<Invocation, Error> {
    let (content_type, head) = oneshot::channel();
    let (chunks, rx) = mpsc::channel(8);
    // Keep admitted handlers running even if the caller closes the response early.
    let task = tokio::spawn(async move {
        runtimes
            .invoke(
                &ctx,
                &config,
                &code,
                payload,
                client_context,
                logs,
                &request_id,
                Some(Sender {
                    content_type,
                    chunks,
                }),
                || Ok(()),
            )
            .await
    });
    match head.await {
        Ok(content_type) => Ok(Invocation::Streaming(content_type, rx, task)),
        Err(_) => {
            Ok(Invocation::Buffered(task.await.map_err(|_| {
                Error::internal("Lambda invocation interrupted")
            })??))
        }
    }
}

pub(super) fn response(version: &str, logs: bool, invocation: Invocation) -> Response {
    let (content_type, body) = match invocation {
        Invocation::Streaming(content_type, rx, task) => {
            let data = futures_util::stream::unfold(rx, |mut rx| async move {
                rx.recv().await.map(|chunk| (payload(&chunk), rx))
            });
            use futures_util::StreamExt;
            let end = futures_util::stream::once(async move {
                let output = task.await.ok().and_then(Result::ok).unwrap_or_else(|| {
                    failure_output("Runtime.ExitError", "Stream interrupted", "")
                });
                complete(output, logs)
            });
            (content_type, Body::from_stream(data.chain(end)))
        }
        Invocation::Buffered(output) => {
            let bytes = if output.failed {
                Bytes::new()
            } else {
                output.body.clone()
            };
            let data = (0..bytes.len())
                .step_by(65536)
                .map(move |i| payload(&bytes[i..(i + 65536).min(bytes.len())]));
            (
                HeaderValue::from_static("application/json"),
                Body::from_stream(futures_util::stream::iter(
                    data.chain(std::iter::once(complete(output, logs))),
                )),
            )
        }
    };
    let mut response = body.into_response();
    response.headers_mut().insert("content-type", content_type);
    response
        .headers_mut()
        .insert("x-amz-executed-version", version.parse().expect("version"));
    response
}

fn payload(bytes: &[u8]) -> Result<Vec<u8>, std::convert::Infallible> {
    Ok(frame(
        "PayloadChunk",
        false,
        "application/octet-stream",
        bytes,
    ))
}
fn complete(output: Output, logs: bool) -> Result<Vec<u8>, std::convert::Infallible> {
    let mut event = json!({});
    if output.failed {
        event["ErrorCode"] = json!("Unhandled");
        event["ErrorDetails"] = json!(String::from_utf8_lossy(&output.body));
    }
    if logs {
        event["LogResult"] = json!(base64::engine::general_purpose::STANDARD.encode(output.logs));
    }
    Ok(frame(
        "InvokeComplete",
        false,
        "application/json",
        event.to_string().as_bytes(),
    ))
}

pub(super) async fn receive(
    mut body: Body,
    headers: &HeaderMap,
    stream: Option<Sender>,
    id: &str,
) -> Output {
    let chunks = stream.map(|stream| {
        let _ = stream.content_type.send(
            headers
                .get("content-type")
                .cloned()
                .unwrap_or_else(|| HeaderValue::from_static("application/octet-stream")),
        );
        stream.chunks
    });
    let limit = if chunks.is_some() { 200 } else { 6 } * 1024 * 1024;
    let mut size = 0;
    let mut buffered = Vec::new();
    let invalid = |message| failure_output("Runtime.InvalidResponse", message, id);
    while let Some(frame) = body.frame().await {
        let Ok(frame) = frame else {
            return invalid("Interrupted streaming response");
        };
        if let Some(trailers) = frame.trailers_ref() {
            if trailers.contains_key("lambda-runtime-function-error-type") {
                let Some(error) = trailers
                    .get("lambda-runtime-function-error-body")
                    .and_then(|v| base64::engine::general_purpose::STANDARD.decode(v).ok())
                else {
                    return invalid("Streaming handler failed");
                };
                return Output {
                    body: error.into(),
                    failed: true,
                    logs: vec![],
                };
            }
        } else if let Ok(bytes) = frame.into_data() {
            size += bytes.len();
            if size > limit {
                return invalid("Response exceeds the invocation size limit");
            }
            if let Some(tx) = &chunks {
                if !bytes.is_empty() {
                    let _ = tx.send(bytes).await;
                }
            } else {
                buffered.extend_from_slice(&bytes);
            }
        }
    }
    Output {
        body: buffered.into(),
        failed: false,
        logs: vec![],
    }
}
