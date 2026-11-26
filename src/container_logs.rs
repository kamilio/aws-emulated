use crate::{Context, Error, Store};
use axum::body::Bytes;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, path::PathBuf, process::Stdio, sync::Arc, time::Duration};
use tokio::process::Command;
use tokio::sync::Mutex;
#[cfg(feature = "lambda")]
use tokio::task::JoinHandle;

/// A Docker snapshot and its delivery checkpoint commit together with the log events.
/// Checkpoints only retain the currently buffered Docker records, keeping their size bounded.
pub(crate) struct Source {
    table: &'static str,
    docker: PathBuf,
    store: Arc<Store>,
    container: String,
    ctx: Context,
    group: String,
    stream: String,
    reading: Mutex<()>,
}
impl Source {
    #[cfg(feature = "lambda")]
    pub(crate) fn register(
        docker: PathBuf,
        store: Arc<Store>,
        container: String,
        ctx: Context,
        group: String,
        stream: String,
    ) -> Result<Arc<Self>, Error> {
        store.lock()?.execute("INSERT INTO lambda_log_sources(container,account,region,log_group,log_stream,cursors) VALUES(?1,?2,?3,?4,?5,'{}')",params![container,ctx.account,ctx.region,group,stream])?;
        Ok(Arc::new(Self {
            table: "lambda_log_sources",
            docker,
            store,
            container,
            ctx,
            group,
            stream,
            reading: Mutex::new(()),
        }))
    }
    pub(crate) fn restore(
        docker: PathBuf,
        store: Arc<Store>,
        container: &str,
        table: &'static str,
    ) -> Result<Option<Arc<Self>>, Error> {
        let row: Option<(String, String, String, String)> = store
            .lock()?
            .query_row(
                &format!(
                    "SELECT account,region,log_group,log_stream FROM {table} WHERE container=?1"
                ),
                [container],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()?;
        Ok(row.map(|(account, region, group, stream)| {
            Arc::new(Self {
                table,
                docker,
                store,
                container: container.into(),
                ctx: Context {
                    account,
                    region,
                    endpoint: String::new(),
                    identity: None,
                    access_key: String::new(),
                },
                group,
                stream,
                reading: Mutex::new(()),
            })
        }))
    }
    #[cfg(feature = "lambda")]
    pub(crate) fn follow(self: &Arc<Self>) -> JoinHandle<()> {
        let source = self.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(500));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                if let Err(error) = source.sync(false).await {
                    tracing::warn!(%error, container=%source.container, "Container log delivery will retry");
                }
            }
        })
    }
    pub(crate) async fn sync(&self, finalize: bool) -> Result<(), Error> {
        let _reading = self.reading.lock().await;
        let snapshot = tokio::time::timeout(Duration::from_secs(10), self.snapshot())
            .await
            .map_err(|_| Error::internal("Reading container Docker logs timed out"))??;
        let mut records = Vec::new();
        let mut cursors = serde_json::Map::new();
        let mut remaining = snapshot.as_ref();
        while !remaining.is_empty() {
            if remaining.len() < 8 {
                return Err(Error::internal("Truncated Docker log frame"));
            }
            let source = match remaining[0] {
                1 => "stdout",
                2 => "stderr",
                _ => return Err(Error::internal("Invalid Docker log stream")),
            };
            let size =
                u32::from_be_bytes(remaining[4..8].try_into().expect("frame length")) as usize;
            let frame = remaining
                .get(8..8 + size)
                .ok_or_else(|| Error::internal("Truncated Docker log frame"))?;
            remaining = &remaining[8 + size..];
            let prefix = frame
                .iter()
                .position(|byte| *byte == b' ')
                .ok_or_else(|| Error::internal("Missing Docker log timestamp"))?;
            let timestamp = std::str::from_utf8(&frame[..prefix])
                .ok()
                .and_then(|time| chrono::DateTime::parse_from_rfc3339(time).ok())
                .ok_or_else(|| Error::internal("Invalid Docker log timestamp"))?;
            let mut hash = Sha256::new();
            hash.update(source.as_bytes());
            hash.update(frame);
            let key = format!("{:x}", hash.finalize());
            let count = cursors.get(&key).and_then(Value::as_u64).unwrap_or(0) + 1;
            cursors.insert(key.clone(), json!(count));
            records.push((timestamp, source, key, count, &frame[prefix + 1..]));
        }
        records.sort_by_key(|record| record.0);
        let mut db = self.store.lock()?;
        let tx = db.transaction()?;
        let previous: String = tx.query_row(
            &format!("SELECT cursors FROM {} WHERE container=?1", self.table),
            [&self.container],
            |r| r.get(0),
        )?;
        let previous: Value = serde_json::from_str(&previous)?;
        let mut events = Vec::new();
        let mut pending = BTreeMap::new();
        for source in ["stdout", "stderr"] {
            let bytes = previous["pending"][source]["bytes"]
                .as_str()
                .map(|encoded| BASE64.decode(encoded))
                .transpose()
                .map_err(|_| Error::internal("Invalid Container log checkpoint"))?
                .unwrap_or_default();
            pending.insert(
                source,
                (
                    previous["pending"][source]["timestamp"]
                        .as_i64()
                        .unwrap_or(0),
                    bytes,
                ),
            );
        }
        // Incomplete lines must survive snapshots: a Docker frame can end in the middle
        // of a JSON record or UTF-8 character. Bound each pending line to one log event.
        for (time, source, key, count, message) in records {
            if count <= previous[&key].as_u64().unwrap_or(0) {
                continue;
            }
            let (timestamp, bytes) = pending.get_mut(source).expect("log source");
            if bytes.is_empty() {
                *timestamp = time.timestamp_millis();
            }
            bytes.extend_from_slice(message);
            drain_events(&mut events, *timestamp, bytes, false);
        }
        if finalize {
            for (timestamp, bytes) in pending.values_mut() {
                drain_events(&mut events, *timestamp, bytes, true);
            }
        }
        events.sort_by_key(|event| event["timestamp"].as_i64().expect("timestamp"));
        cursors.insert(
            "pending".into(),
            json!(
                pending
                    .into_iter()
                    .map(|(source, (timestamp, bytes))| (
                        source,
                        json!({"timestamp":timestamp,"bytes":BASE64.encode(bytes)})
                    ))
                    .collect::<BTreeMap<_, _>>()
            ),
        );
        if self.table == "ecs_log_sources" {
            // Docker's awslogs driver receives lines without their newline delimiter.
            for event in &mut events {
                if let Some(line) = event["message"].as_str().and_then(|v| v.strip_suffix('\n')) {
                    event["message"] = json!(line);
                }
            }
            events.retain(|event| event["message"] != "");
        }
        self.write(&tx, &events)?;
        tx.execute(
            &format!("UPDATE {} SET cursors=?2 WHERE container=?1", self.table),
            params![self.container, Value::Object(cursors).to_string()],
        )?;
        tx.commit()?;
        Ok(())
    }
    async fn snapshot(&self) -> Result<Bytes, Error> {
        // The CLI's textual `logs` output loses frame boundaries and inserts timestamps
        // inside UTF-8 characters. Dial through the CLI to retain Docker contexts/TLS/SSH,
        // then read the Engine API's multiplexed frames without that conversion.
        let mut child = Command::new(&self.docker)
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
        let request = axum::http::Request::builder()
            .uri(format!(
                "/containers/{}/logs?stdout=1&stderr=1&timestamps=1",
                self.container
            ))
            .header("host", "docker")
            .header("connection", "close")
            .body(axum::body::Body::empty())
            .expect("Docker log request");
        let (_, bytes) = tokio::try_join!(
            async {
                connection
                    .await
                    .map_err(|error| Error::internal(format!("Docker connection failed: {error}")))
            },
            async {
                let response = sender
                    .send_request(request)
                    .await
                    .map_err(|error| Error::internal(format!("Docker logs failed: {error}")))?;
                if !response.status().is_success() {
                    return Err(Error::internal(format!(
                        "Docker logs returned {}",
                        response.status()
                    )));
                }
                axum::body::to_bytes(
                    axum::body::Body::new(response.into_body()),
                    16 * 1024 * 1024,
                )
                .await
                .map_err(|error| Error::internal(format!("Reading Docker logs failed: {error}")))
            }
        )?;
        Ok(bytes)
    }
    #[cfg(feature = "lambda")]
    pub(crate) fn event(&self, timestamp: i64, message: &str) -> Result<(), Error> {
        let mut db = self.store.lock()?;
        let tx = db.transaction()?;
        self.write(&tx, &[json!({"timestamp":timestamp,"message":message})])?;
        tx.commit()?;
        Ok(())
    }
    fn write(&self, db: &Connection, events: &[Value]) -> Result<(), Error> {
        if events.is_empty() {
            return Ok(());
        }
        // ECS provisions its configured destination before starting the writer.
        // Lambda recreates its managed destination on demand.
        if self.table == "lambda_log_sources" {
            for (action, input) in [
                ("CreateLogGroup", json!({"logGroupName":self.group})),
                (
                    "CreateLogStream",
                    json!({"logGroupName":self.group,"logStreamName":self.stream}),
                ),
            ] {
                if let Err(error) = crate::logs::dispatch(db, &self.ctx, action, &input)
                    && error.code != "ResourceAlreadyExistsException"
                {
                    return Err(error);
                }
            }
        }
        let mut start = 0;
        let mut size = 0;
        for index in 0..=events.len() {
            let next = events.get(index);
            let bytes = next
                .map(|event| event["message"].as_str().expect("log message").len() + 26)
                .unwrap_or(0);
            if index > start
                && (next.is_none()
                    || size + bytes > 1048576
                    || index - start == 10000
                    || next.is_some_and(|event| {
                        event["timestamp"].as_i64().expect("time")
                            - events[start]["timestamp"].as_i64().expect("time")
                            > 86400000
                    }))
            {
                let result = crate::logs::dispatch(
                    db,
                    &self.ctx,
                    "PutLogEvents",
                    &json!({"logGroupName":self.group,"logStreamName":self.stream,"logEvents":&events[start..index]}),
                )?;
                if result.get("rejectedLogEventsInfo").is_some() {
                    tracing::warn!(group=%self.group, "Container logs outside the ingestion/retention window were discarded");
                }
                start = index;
                size = 0;
            }
            size += bytes;
        }
        Ok(())
    }
    #[cfg(feature = "lambda")]
    pub(crate) fn forget(&self) -> Result<(), Error> {
        self.store.lock()?.execute(
            &format!("DELETE FROM {} WHERE container=?1", self.table),
            [&self.container],
        )?;
        Ok(())
    }
}

fn drain_events(events: &mut Vec<Value>, timestamp: i64, bytes: &mut Vec<u8>, finalize: bool) {
    while !bytes.is_empty() {
        let newline = bytes.iter().position(|byte| *byte == b'\n');
        if newline.is_none() && bytes.len() < 256 * 1024 && !finalize {
            break;
        }
        let mut end = newline
            .map_or(bytes.len(), |index| index + 1)
            .min(256 * 1024);
        let mut remaining = &bytes[..end];
        let mut decoded = String::new();
        while !remaining.is_empty() {
            match std::str::from_utf8(remaining) {
                Ok(text) => {
                    decoded.push_str(text);
                    break;
                }
                Err(error) => {
                    decoded.push_str(
                        std::str::from_utf8(&remaining[..error.valid_up_to()])
                            .expect("valid prefix"),
                    );
                    remaining = &remaining[error.valid_up_to()..];
                    if let Some(size) = error.error_len() {
                        decoded.push('\u{fffd}');
                        remaining = &remaining[size..];
                    } else {
                        if finalize && end == bytes.len() {
                            decoded.push('\u{fffd}');
                        } else {
                            end -= remaining.len();
                        }
                        break;
                    }
                }
            }
        }
        let mut text = decoded.as_str();
        while !text.is_empty() {
            let mut end = text.len().min(256 * 1024);
            while !text.is_char_boundary(end) {
                end -= 1;
            }
            events.push(json!({"timestamp":timestamp,"message":&text[..end]}));
            text = &text[end..];
        }
        bytes.drain(..end);
    }
}
