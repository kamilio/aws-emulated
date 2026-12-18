use super::*;
use axum::{body::Body, http::Request};
use hyper::body::{Body as HttpBody, Frame, Incoming, SizeHint};
use std::{
    pin::Pin,
    task::{Context as TaskContext, Poll},
    time::{Duration, Instant},
};
use tokio::sync::mpsc;

fn timeout(code: &str) -> Error {
    error(
        code,
        "Origin did not respond in time",
        StatusCode::GATEWAY_TIMEOUT,
    )
}
fn connect_error(message: impl ToString) -> Error {
    error(
        "OriginConnectError",
        &message.to_string(),
        StatusCode::BAD_GATEWAY,
    )
}
async fn send<S>(
    stream: S,
    request: Request<Body>,
    read: Duration,
) -> Result<hyper::Response<Incoming>, Error>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    tokio::time::timeout(read, serving::send(stream, request))
        .await
        .map_err(|_| timeout("OriginReadTimeout"))?
        .map_err(|e| error("OriginReadError", &e, StatusCode::BAD_GATEWAY))
}
#[allow(clippy::too_many_arguments)]
pub(super) async fn request(
    store: &Store,
    services: Option<&crate::discovery::Discovery>,
    ctx: &Context,
    origin: &Value,
    tls: bool,
    port: u16,
    request: Request<Bytes>,
) -> Result<Response, Error> {
    let connect = Duration::from_secs(number(&origin["ConnectionTimeout"]).unwrap_or(10));
    let read = Duration::from_secs(
        number(&origin.get("VpcOriginConfig").unwrap_or(&origin["CustomOriginConfig"])["OriginReadTimeout"]).unwrap_or(30),
    );
    let completion = number(&origin["ResponseCompletionTimeout"])
        .filter(|n| *n > 0)
        .map(Duration::from_secs);
    let started = Instant::now();
    let attempts = number(&origin["ConnectionAttempts"])
        .unwrap_or(3)
        .clamp(1, 3);
    let domain = text(origin, "DomainName");
    for attempt in 1..=attempts {
        let mut wire = Request::builder()
            .method(request.method())
            .uri(request.uri())
            .body(Body::from(request.body().clone()))
            .map_err(|_| invalid("Invalid origin request"))?;
        *wire.headers_mut() = request.headers().clone();
        let exchange = async {
            if tls {
                use tokio_rustls::rustls;
                let stream = tokio::time::timeout(connect, async {
                    let roots = super::tls::origin_roots(store, services, ctx)
                        .await
                        .map_err(|e| connect_error(e.message))?;
                    let config = rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(
                        rustls::crypto::ring::default_provider(),
                    ))
                    .with_safe_default_protocol_versions()
                    .map_err(connect_error)?
                    .with_root_certificates(roots)
                    .with_no_client_auth();
                    let name = rustls::pki_types::ServerName::try_from(domain.to_owned())
                        .map_err(connect_error)?;
                    let stream = tokio::net::TcpStream::connect((domain, port))
                        .await
                        .map_err(connect_error)?;
                    tokio_rustls::TlsConnector::from(std::sync::Arc::new(config))
                        .connect(name, stream)
                        .await
                        .map_err(|e| {
                            error("OriginTlsError", &e.to_string(), StatusCode::BAD_GATEWAY)
                        })
                })
                .await
                .map_err(|_| timeout("OriginConnectTimeout"))??;
                send(stream, wire, read).await
            } else {
                let stream =
                    tokio::time::timeout(connect, tokio::net::TcpStream::connect((domain, port)))
                        .await
                        .map_err(|_| timeout("OriginConnectTimeout"))?
                        .map_err(connect_error)?;
                send(stream, wire, read).await
            }
        };
        let response = if let Some(total) = completion {
            let remaining = total
                .checked_sub(started.elapsed())
                .ok_or_else(|| timeout("OriginCompletionTimeout"))?;
            tokio::time::timeout(remaining, exchange)
                .await
                .map_err(|_| timeout("OriginCompletionTimeout"))?
        } else {
            exchange.await
        };
        match response {
            Ok(response) => {
                if response.status() == StatusCode::SWITCHING_PROTOCOLS {
                    return Ok(response.map(Body::new));
                }
                let budget = completion.map(|total| total.saturating_sub(started.elapsed()));
                return Ok(response.map(|body| timed_body(body, read, budget)));
            }
            Err(e)
                if attempt < attempts
                    && (matches!(
                        e.code.as_str(),
                        "OriginConnectError" | "OriginConnectTimeout"
                    ) || e.code == "OriginReadTimeout"
                        && matches!(*request.method(), Method::GET | Method::HEAD)) => {}
            Err(e) => return Err(e),
        }
    }
    unreachable!("at least one connection attempt")
}

struct OriginBody {
    frames: mpsc::Receiver<Result<Frame<Bytes>, std::io::Error>>,
    hint: SizeHint,
}
impl HttpBody for OriginBody {
    type Data = Bytes;
    type Error = std::io::Error;
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        match self.frames.poll_recv(cx) {
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(bytes) = frame.data_ref() {
                    let length = bytes.len() as u64;
                    let upper = self.hint.upper().map(|n| n.saturating_sub(length));
                    let lower = self.hint.lower().saturating_sub(length);
                    self.hint.set_lower(lower);
                    if let Some(upper) = upper {
                        self.hint.set_upper(upper);
                    }
                }
                Poll::Ready(Some(Ok(frame)))
            }
            result => result,
        }
    }
    fn size_hint(&self) -> SizeHint {
        self.hint
    }
    fn is_end_stream(&self) -> bool {
        self.frames.is_closed() && self.frames.is_empty()
    }
}
fn timed_body(mut body: Incoming, read: Duration, mut budget: Option<Duration>) -> Body {
    if body.is_end_stream() {
        return Body::new(body);
    }
    let hint = body.size_hint();
    let (sender, frames) = mpsc::channel(1);
    tokio::spawn(async move {
        loop {
            if body.is_end_stream() {
                return;
            }
            let started = Instant::now();
            let next = tokio::time::timeout(
                budget.map(|b| b.min(read)).unwrap_or(read),
                std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)),
            );
            let result = tokio::select! {
                biased;
                _ = sender.closed() => return,
                result = next => result,
            };
            if let Some(budget) = &mut budget {
                *budget = budget.saturating_sub(started.elapsed());
            }
            let frame = match result {
                Ok(Some(frame)) => frame.map_err(std::io::Error::other),
                Ok(None) => return,
                Err(_) => Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "CloudFront origin response timed out",
                )),
            };
            let failed = frame.is_err();
            // Waiting for the viewer consumes no origin timeout budget. One buffered
            // frame bounds read-ahead and dropping the viewer cancels a pending read.
            if sender.send(frame).await.is_err() || failed {
                return;
            }
        }
    });
    Body::new(OriginBody { frames, hint })
}
