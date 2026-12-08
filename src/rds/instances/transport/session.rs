//! Track wire requests without interpreting SQL or buffering result sets.
//! An idle deadline starts after the last request completes, including in a transaction.
use super::*;
use std::collections::VecDeque;
use tokio::{io::BufWriter, sync::watch, time::Instant};

struct Activity {
    requests: VecDeque<u8>,
    failed: bool,
    idle_since: Instant,
}
impl Activity {
    fn request(&mut self, kind: u8) {
        self.idle_since = Instant::now();
        // PostgreSQL discards extended-protocol messages after an error until Sync.
        if self.failed {
            if kind != b'S' {
                return;
            }
            self.failed = false;
        }
        if matches!(kind, b'Q' | b'F' | b'P' | b'B' | b'D' | b'E' | b'C' | b'S') {
            self.requests.push_back(kind);
        }
    }
    fn response(&mut self, kind: u8) {
        let Some(&request) = self.requests.front() else {
            return;
        };
        if kind == b'E' && !matches!(request, b'Q' | b'F') {
            while self.requests.front().is_some_and(|kind| *kind != b'S') {
                self.requests.pop_front();
            }
            self.failed = self.requests.is_empty();
        } else if matches!(
            (request, kind),
            (b'Q' | b'F' | b'S', b'Z')
                | (b'P', b'1')
                | (b'B', b'2')
                | (b'D', b'T' | b'n')
                | (b'E', b'C' | b's' | b'I')
                | (b'C', b'3')
        ) {
            self.requests.pop_front();
        }
        if self.requests.is_empty() {
            self.idle_since = Instant::now();
        }
    }
}

async fn forward(
    source: impl AsyncRead + Unpin,
    destination: impl AsyncWrite + Unpin,
    activity: &watch::Sender<Activity>,
    frontend: bool,
) -> std::io::Result<()> {
    let mut source = BufReader::new(source);
    let mut destination = BufWriter::new(destination);
    let mut buffer = [0; 8192];
    loop {
        let mut header = [0; 5];
        source.read_exact(&mut header).await?;
        let length = u32::from_be_bytes(header[1..].try_into().unwrap());
        if !(4..=i32::MAX as u32).contains(&length) {
            return Err(std::io::Error::other("Invalid PostgreSQL message length"));
        }
        if frontend {
            activity.send_modify(|value| value.request(header[0]));
        }
        destination.write_all(&header).await?;
        let mut remaining = (length - 4) as usize;
        while remaining > 0 {
            let size = remaining.min(buffer.len());
            let read = source.read(&mut buffer[..size]).await?;
            if read == 0 {
                return Err(std::io::Error::other("Truncated PostgreSQL message"));
            }
            destination.write_all(&buffer[..read]).await?;
            remaining -= read;
        }
        // Coalesce complete frames already read, without delaying a response to
        // wait for a fragmented next request or producing one TLS record per row.
        let buffered = source.buffer();
        let next_complete = buffered.len() >= 5 && {
            let length = u32::from_be_bytes(buffered[1..5].try_into().unwrap());
            (4..=i32::MAX as u32).contains(&length) && buffered.len() > length as usize
        };
        if !next_complete || header[0] == b'X' {
            destination.flush().await?;
        }
        if !frontend
            && matches!(
                header[0],
                b'Z' | b'1' | b'2' | b'T' | b'n' | b'C' | b's' | b'I' | b'3' | b'E'
            )
        {
            activity.send_modify(|value| value.response(header[0]));
        } else if header[0] == b'X' {
            return Ok(());
        }
    }
}

async fn idle(mut activity: watch::Receiver<Activity>, mut settings: watch::Receiver<Value>) {
    loop {
        let seconds = settings.borrow_and_update()["IdleClientTimeout"]
            .as_u64()
            .unwrap_or(1800);
        let deadline = {
            let state = activity.borrow_and_update();
            state
                .requests
                .is_empty()
                .then_some(state.idle_since + Duration::from_secs(seconds))
        };
        tokio::select! {
            result = activity.changed() => { if result.is_err() { return } },
            result = settings.changed() => { if result.is_err() { return } },
            _ = async {
                match deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending().await,
                }
            } => {
                let state = activity.borrow();
                let seconds = settings.borrow()["IdleClientTimeout"].as_u64().unwrap_or(1800);
                if state.requests.is_empty() && state.idle_since.elapsed() >= Duration::from_secs(seconds) {
                    return;
                }
            }
        }
    }
}

pub(super) async fn run(
    client: &mut (impl AsyncRead + AsyncWrite + Unpin),
    upstream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    settings: watch::Receiver<Value>,
) -> std::io::Result<()> {
    let (activity, state) = watch::channel(Activity {
        requests: VecDeque::new(),
        failed: false,
        idle_since: Instant::now(),
    });
    let (client_read, client_write) = tokio::io::split(client);
    let (server_read, server_write) = tokio::io::split(upstream);
    tokio::select! {
        result = forward(client_read, server_write, &activity, true) => result,
        result = forward(server_read, client_write, &activity, false) => result,
        _ = idle(state, settings) => Ok(()),
    }
}
