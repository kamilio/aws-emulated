use crate::Error;
use axum::{
    body::{Body, Bytes},
    http::{Method, Request, StatusCode},
};
use std::{
    path::{Path, PathBuf},
    process::Stdio,
};
use tokio::process::Command;

/// Container commands and HTTP use the same transport, including streamed image and log data.
#[derive(Clone)]
pub(crate) enum Engine {
    Docker(PathBuf),
    #[cfg(feature = "ecs")]
    Podman {
        root: PathBuf,
        port: u16,
    },
}
impl From<PathBuf> for Engine {
    fn from(path: PathBuf) -> Self {
        Self::Docker(path)
    }
}
impl Engine {
    pub(crate) fn command(&self, args: &[impl AsRef<str>]) -> Command {
        match self {
            Self::Docker(path) => {
                let mut command = Command::new(path);
                command.args(args.iter().map(AsRef::as_ref));
                command
            }
            #[cfg(feature = "ecs")]
            Self::Podman { root, port } => {
                let mut command = ssh(root, *port);
                let script = if args.len() == 2
                    && args[0].as_ref() == "system"
                    && args[1].as_ref() == "dial-stdio"
                {
                    "exec socat STDIO UNIX-CONNECT:/run/podman/podman.sock".into()
                } else {
                    let mut script = String::from("exec podman");
                    for arg in args {
                        script.push_str(" '");
                        script.push_str(&arg.as_ref().replace('\'', "'\"'\"'"));
                        script.push('\'');
                    }
                    script
                };
                command.arg(script);
                command
            }
        }
    }
    #[cfg(feature = "ecs")]
    pub(crate) fn native(&self) -> bool {
        matches!(self, Self::Podman { .. })
    }
}
#[cfg(feature = "ecs")]
pub(crate) fn ssh(root: &Path, port: u16) -> Command {
    let mut command = Command::new("ssh");
    // Reuse the VM connection for status polling. Keep the control socket
    // relative to its runtime directory so deep checkouts fit Unix path limits.
    command
        .current_dir(root)
        .arg("-T")
        .arg("-i")
        .arg("key")
        .args([
            "-p",
            &port.to_string(),
            "-o",
            "BatchMode=yes",
            "-o",
            "ConnectTimeout=3",
            "-o",
            "ConnectionAttempts=1",
            "-o",
            "StrictHostKeyChecking=accept-new",
            "-o",
            "LogLevel=ERROR",
            "-o",
            "IdentitiesOnly=yes",
            "-o",
            "ServerAliveInterval=5",
            "-o",
            "ServerAliveCountMax=2",
            "-o",
            "ControlMaster=auto",
            "-o",
            "ControlPersist=10",
            "-o",
            "ControlPath=./control",
            "-o",
            "UserKnownHostsFile=known_hosts",
        ])
        .arg("root@127.0.0.1");
    command
}

// Dial through the CLI so Engine requests retain the user's Docker context/TLS/SSH settings.
// Request bodies, including application environment values, never enter process arguments.
#[cfg(all(feature = "eks", any(feature = "logs", feature = "discovery")))]
pub(crate) async fn request(
    docker: &Path,
    method: Method,
    path: &str,
    body: Vec<u8>,
) -> Result<(StatusCode, Bytes), Error> {
    request_engine(&Engine::Docker(docker.into()), method, path, body).await
}

pub(crate) async fn request_engine(
    engine: &Engine,
    method: Method,
    path: &str,
    body: Vec<u8>,
) -> Result<(StatusCode, Bytes), Error> {
    let mut child = engine
        .command(&["system", "dial-stdio"])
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
