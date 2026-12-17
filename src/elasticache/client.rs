//! TLS Redis connections with optional AUTH during AWS's ROTATE -> SET migration.
use super::{runtime::*, *};
use std::{fs, ops::Range, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, BufWriter},
    net::TcpStream,
    sync::watch,
};
use tokio_rustls::{
    TlsAcceptor, TlsConnector,
    rustls::{
        self,
        pki_types::{CertificateDer, PrivateKeyDer, ServerName, pem::PemObject},
    },
};

// A separate native user lets Redis retain authenticated sessions and close
// anonymous ones on SET, including AUTH queued in transactions or rejected in
// Pub/Sub mode. Redis remains responsible for passwords and command responses.
pub(super) const TOKEN_USER: &str = "__aws_mock_auth";
pub(super) fn aliases_default(doc: &Value) -> bool {
    doc["AuthTokenEnabled"] == true && doc["Local"].get("Rbac").is_some()
}
#[derive(Clone)]
pub(super) struct Tls {
    acceptor: TlsAcceptor,
    connector: TlsConnector,
    rate: Option<Arc<super::serverless::Rate>>,
    iam: Option<super::iam::Cache>,
}
impl Tls {
    pub(super) fn load(caches: &Caches, doc: &Value) -> Result<Self, Error> {
        let directory = caches.directory(doc)?;
        let certificate = CertificateDer::from_pem_slice(
            &fs::read(directory.join("server.crt")).map_err(runtime_error)?,
        )
        .map_err(runtime_error)?;
        let key = PrivateKeyDer::from_pem_slice(
            &fs::read(directory.join("server.key")).map_err(runtime_error)?,
        )
        .map_err(runtime_error)?;
        let authority = caches.root.join("tls/ca.crt");
        let ca = CertificateDer::from_pem_slice(&fs::read(authority).map_err(runtime_error)?)
            .map_err(runtime_error)?;
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let server = rustls::ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .map_err(runtime_error)?
            .with_no_client_auth()
            .with_single_cert(vec![certificate], key)
            .map_err(runtime_error)?;
        let mut roots = rustls::RootCertStore::empty();
        roots.add(ca).map_err(runtime_error)?;
        let client = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(runtime_error)?
            .with_root_certificates(roots)
            .with_no_client_auth();
        Ok(Self {
            acceptor: TlsAcceptor::from(Arc::new(server)),
            connector: TlsConnector::from(Arc::new(client)),
            rate: super::serverless::rate(caches, doc)?,
            iam: if let (Some(identity), Some(group)) =
                (&caches.identity, text(doc, "ReplicationGroupId"))
            {
                Some(super::iam::Cache {
                    identity: identity.clone(),
                    context: context(doc)?,
                    group: group.into(),
                })
            } else {
                None
            },
        })
    }
    pub(super) async fn serve(
        &self,
        client: TcpStream,
        upstream: TcpStream,
        access: watch::Receiver<bool>,
    ) -> std::io::Result<()> {
        let host = ServerName::IpAddress(upstream.peer_addr()?.ip().into());
        let (client, upstream) = tokio::time::timeout(Duration::from_secs(30), async {
            tokio::try_join!(
                self.acceptor.accept(client),
                self.connector.connect(host, upstream)
            )
        })
        .await
        .map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "Redis TLS handshake timed out",
            )
        })??;
        self.forward(client, upstream, access).await
    }
    pub(super) async fn serve_plain(&self, client: TcpStream, upstream: TcpStream) -> std::io::Result<()> {
        let client = tokio::time::timeout(Duration::from_secs(30), self.acceptor.accept(client))
            .await.map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut,"Redis TLS handshake timed out"))??;
        let (_, access) = watch::channel(false);
        self.forward(client, upstream, access).await
    }
    async fn forward<C, U>(&self, client: C, upstream: U, access: watch::Receiver<bool>) -> std::io::Result<()>
    where C: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
          U: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin {
        let (input, mut output) = tokio::io::split(client);
        let (mut responses, requests) = tokio::io::split(upstream);
        let mut requests = BufWriter::with_capacity(65536, requests);
        let mut input = BufReader::new(input);
        let (expiration, mut deadline) = watch::channel(None::<tokio::time::Instant>);
        let forward = async {
            let mut transaction = false;
            loop {
                let mut request = Request::read(&mut input).await?;
                let begin = request.arg(0).eq_ignore_ascii_case(b"MULTI");
                let end = request.arg(0).eq_ignore_ascii_case(b"EXEC")
                    || request.arg(0).eq_ignore_ascii_case(b"DISCARD");
                if let Some(rate) = &self.rate {
                    rate.acquire(request.wire_len).await;
                }
                if let Some(iam) = &self.iam {
                    if request.iam(iam, transaction).await {
                        expiration.send_replace(Some(
                            tokio::time::Instant::now() + Duration::from_secs(12 * 60 * 60),
                        ));
                    }
                }
                if *access.borrow() {
                    request.authentication();
                }
                if begin {
                    transaction = true;
                }
                if end {
                    transaction = false;
                }
                requests
                    .write_all(&request.bytes[..request.wire_len])
                    .await?;
                // Preserve pipeline batches through TLS so native AOF fsync can
                // group their writes. Never wait for an incomplete next frame
                // while earlier responses are still buffered here.
                if self.rate.is_some() || !Request::buffered(input.buffer()) {
                    requests.flush().await?;
                }
            }
            #[allow(unreachable_code)]
            Ok::<_, std::io::Error>(())
        };
        // Responses stay native, including RESP3 pushes, subscriptions and RDB
        // replication streams. Request parsing is never cancelled mid-frame.
        tokio::select! {
            _ = async {
                loop {
                    let until=*deadline.borrow_and_update();
                    if let Some(until)=until {
                        tokio::select! { _=tokio::time::sleep_until(until)=>break, changed=deadline.changed()=>if changed.is_err(){break;} }
                    } else if deadline.changed().await.is_err() { break; }
                }
            } => Ok(()),
            result = forward => result,
            result = tokio::io::copy(&mut responses, &mut output) => result.map(|_| ()),
        }
    }
}

struct Request {
    bytes: Vec<u8>,
    wire_len: usize,
    args: Vec<Range<usize>>,
}
fn protocol(message: &str) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, message)
}
impl Request {
    fn buffered(mut bytes: &[u8]) -> bool {
        fn line<'a>(bytes: &mut &'a [u8]) -> Option<&'a [u8]> {
            let end = bytes.iter().position(|b| *b == b'\n')?;
            let value = &bytes[..end];
            *bytes = &bytes[end + 1..];
            Some(value.strip_suffix(b"\r").unwrap_or(value))
        }
        let Some(header) = line(&mut bytes) else {
            return false;
        };
        if header.first() != Some(&b'*') {
            return true;
        }
        let Some(count) = std::str::from_utf8(&header[1..])
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|n| *n <= 1_048_576)
        else {
            return false;
        };
        for _ in 0..count {
            let Some(size) = line(&mut bytes)
                .and_then(|v| v.strip_prefix(b"$"))
                .and_then(|v| std::str::from_utf8(v).ok())
                .and_then(|v| v.parse::<usize>().ok())
                .and_then(|n| n.checked_add(2))
            else {
                return false;
            };
            if bytes.len() < size {
                return false;
            }
            bytes = &bytes[size..];
        }
        true
    }
    async fn line<R: tokio::io::AsyncBufRead + Unpin>(
        input: &mut R,
        bytes: &mut Vec<u8>,
    ) -> std::io::Result<Range<usize>> {
        let start = bytes.len();
        loop {
            let next = input.fill_buf().await?;
            if next.is_empty() {
                return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof));
            }
            let end = next.iter().position(|b| *b == b'\n').map(|i| i + 1);
            let count = end.unwrap_or(next.len());
            if bytes.len() - start + count > 65536 {
                return Err(protocol("Redis request line is too long"));
            }
            bytes.extend_from_slice(&next[..count]);
            input.consume(count);
            if end.is_some() {
                break;
            }
        }
        let ending = if bytes.ends_with(b"\r\n") { 2 } else { 1 };
        Ok(start..bytes.len() - ending)
    }
    async fn read<R: tokio::io::AsyncBufRead + Unpin>(input: &mut R) -> std::io::Result<Self> {
        let mut bytes = Vec::new();
        let line = Self::line(input, &mut bytes).await?;
        let mut args = vec![];
        if bytes.first() == Some(&b'*') {
            let count = std::str::from_utf8(&bytes[line.start + 1..line.end])
                .ok()
                .and_then(|s| s.parse::<i64>().ok())
                .filter(|n| *n <= 1_048_576)
                .ok_or_else(|| protocol("Invalid Redis argument count"))?;
            for _ in 0..count.max(0) {
                let header = Self::line(input, &mut bytes).await?;
                let size = bytes
                    .get(header.clone())
                    .filter(|v| v.first() == Some(&b'$'))
                    .and_then(|v| std::str::from_utf8(&v[1..]).ok())
                    .and_then(|s| s.parse::<usize>().ok())
                    .filter(|n| *n <= 512 * 1024 * 1024)
                    .ok_or_else(|| protocol("Invalid Redis bulk length"))?;
                if bytes.len().saturating_add(size + 2) > 1024 * 1024 * 1024 {
                    return Err(protocol("Redis query buffer exceeded"));
                }
                let start = bytes.len();
                let received = (&mut *input)
                    .take((size + 2) as u64)
                    .read_to_end(&mut bytes)
                    .await?;
                if received != size + 2 {
                    return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof));
                }
                if !bytes.ends_with(b"\r\n") {
                    return Err(protocol("Invalid Redis bulk terminator"));
                }
                args.push(start..start + size);
            }
            let wire_len = bytes.len();
            Ok(Self {
                bytes,
                wire_len,
                args,
            })
        } else {
            let parsed = inline(&bytes[line])?;
            let wire_len = bytes.len();
            for arg in parsed {
                let start = bytes.len();
                bytes.extend(arg);
                args.push(start..bytes.len());
            }
            Ok(Self {
                bytes,
                wire_len,
                args,
            })
        }
    }
    fn arg(&self, index: usize) -> &[u8] {
        self.args
            .get(index)
            .map(|r| &self.bytes[r.clone()])
            .unwrap_or_default()
    }
    fn replace(&mut self, args: &[&[u8]]) {
        let mut bytes = format!("*{}\r\n", args.len()).into_bytes();
        for arg in args {
            bytes.extend(format!("${}\r\n", arg.len()).bytes());
            bytes.extend_from_slice(arg);
            bytes.extend(b"\r\n");
        }
        self.wire_len = bytes.len();
        self.bytes = bytes;
    }
    async fn iam(&mut self, iam: &super::iam::Cache, transaction: bool) -> bool {
        if !self.arg(0).eq_ignore_ascii_case(b"AUTH") && !self.arg(0).eq_ignore_ascii_case(b"HELLO")
        {
            return false;
        }
        let mut args = self
            .args
            .iter()
            .map(|r| self.bytes[r.clone()].to_vec())
            .collect::<Vec<_>>();
        let position = if self.arg(0).eq_ignore_ascii_case(b"AUTH") && self.args.len() == 3 {
            Some(1)
        } else if self.arg(0).eq_ignore_ascii_case(b"HELLO") && matches!(self.arg(1), b"2" | b"3") {
            let mut index = 2;
            let mut auth = None;
            while index < args.len() {
                if args[index].eq_ignore_ascii_case(b"AUTH") && index + 2 < args.len() {
                    if auth.replace(index + 1).is_some() {
                        return false;
                    }
                    index += 3;
                } else if args[index].eq_ignore_ascii_case(b"SETNAME") && index + 1 < args.len() {
                    index += 2;
                } else {
                    return false;
                }
            }
            auth
        } else {
            None
        };
        if let Some(index) = position {
            if let Some((password, valid)) = iam.password(&args[index], &args[index + 1]).await {
                args[index + 1] = if transaction {
                    uuid::Uuid::new_v4().simple().to_string().into_bytes()
                } else {
                    password.into_bytes()
                };
                self.replace(&args.iter().map(Vec::as_slice).collect::<Vec<_>>());
                return valid && !transaction;
            }
        }
        false
    }
    fn authentication(&mut self) {
        if self.arg(0).eq_ignore_ascii_case(b"AUTH") && matches!(self.args.len(), 2 | 3) {
            if self.args.len() == 2 || self.arg(1) == b"default" {
                let password = self.arg(self.args.len() - 1).to_vec();
                self.replace(&[b"AUTH", TOKEN_USER.as_bytes(), &password]);
            }
        } else if self.arg(0).eq_ignore_ascii_case(b"HELLO") && matches!(self.arg(1), b"2" | b"3") {
            let mut args = self
                .args
                .iter()
                .map(|r| self.bytes[r.clone()].to_vec())
                .collect::<Vec<_>>();
            let mut index = 2;
            while index < args.len() {
                if args[index].eq_ignore_ascii_case(b"AUTH") && index + 2 < args.len() {
                    if args[index + 1] == b"default" {
                        args[index + 1] = TOKEN_USER.as_bytes().to_vec();
                    }
                    index += 3;
                } else if args[index].eq_ignore_ascii_case(b"SETNAME") && index + 1 < args.len() {
                    index += 2;
                } else {
                    return;
                }
            }
            self.replace(&args.iter().map(Vec::as_slice).collect::<Vec<_>>());
        }
    }
}
fn inline(line: &[u8]) -> std::io::Result<Vec<Vec<u8>>> {
    let mut args = vec![];
    let mut index = 0;
    while index < line.len() {
        while index < line.len() && line[index].is_ascii_whitespace() {
            index += 1;
        }
        if index == line.len() {
            break;
        }
        let mut arg = vec![];
        let mut quote = None;
        loop {
            if index == line.len() {
                if quote.is_some() {
                    return Err(protocol("Unbalanced Redis quotes"));
                }
                break;
            }
            let b = line[index];
            index += 1;
            if quote.is_none() && b.is_ascii_whitespace() {
                break;
            }
            if quote.is_none() && matches!(b, b'\'' | b'"') {
                quote = Some(b);
                continue;
            }
            if quote == Some(b) {
                if index < line.len() && !line[index].is_ascii_whitespace() {
                    return Err(protocol("Invalid Redis quoted argument"));
                }
                break;
            }
            if b == b'\\' && quote == Some(b'"') && index < line.len() {
                let escaped = line[index];
                index += 1;
                if escaped == b'x'
                    && index + 1 < line.len()
                    && line[index].is_ascii_hexdigit()
                    && line[index + 1].is_ascii_hexdigit()
                {
                    let hex = std::str::from_utf8(&line[index..index + 2])
                        .map_err(|_| protocol("Invalid Redis escape"))?;
                    arg.push(
                        u8::from_str_radix(hex, 16)
                            .map_err(|_| protocol("Invalid Redis escape"))?,
                    );
                    index += 2;
                } else {
                    arg.push(match escaped {
                        b'n' => b'\n',
                        b'r' => b'\r',
                        b't' => b'\t',
                        b'b' => 8,
                        b'a' => 7,
                        _ => escaped,
                    });
                }
            } else if b == b'\\' && quote == Some(b'\'') && line.get(index) == Some(&b'\'') {
                arg.push(b'\'');
                index += 1;
            } else {
                arg.push(b);
            }
        }
        args.push(arg);
    }
    Ok(args)
}
