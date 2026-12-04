use crate::{Context, Error, Store};
use axum::body::Bytes;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::sync::Mutex;
#[cfg(feature = "lambda")]
use tokio::task::JoinHandle;

/// A Docker snapshot and its delivery checkpoint commit together with the log events.
/// Checkpoints only retain the currently buffered Docker records, keeping their size bounded.
pub(crate) struct Source {
    table: &'static str,
    docker: crate::docker::Engine,
    store: Arc<Store>,
    container: String,
    ctx: Context,
    group: String,
    stream: String,
    recreate_destination: bool,
    discovered: bool,
    reading: Mutex<()>,
}
impl Source {
    #[cfg(feature = "lambda")]
    pub(crate) fn register(
        docker: std::path::PathBuf,
        store: Arc<Store>,
        container: String,
        ctx: Context,
        group: String,
        stream: String,
        table: &'static str,
        discovered: bool,
    ) -> Result<Arc<Self>, Error> {
        let mut ctx = ctx;
        ctx.identity = None;
        ctx.access_key.clear();
        {
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            tx.execute(&format!("INSERT INTO {table}(container,account,region,log_group,log_stream,cursors) VALUES(?1,?2,?3,?4,?5,'{{}}')"),params![container,ctx.account,ctx.region,group,stream])?;
            tx.execute("INSERT OR IGNORE INTO lambda_log_provenance(account,region,log_group,log_stream) VALUES(?1,?2,?3,?4)",params![ctx.account,ctx.region,group,stream])?;
            tx.commit()?;
        }
        Ok(Arc::new(Self {
            table,
            docker: docker.into(),
            store,
            container,
            ctx,
            group,
            stream,
            recreate_destination: true,
            discovered,
            reading: Mutex::new(()),
        }))
    }
    pub(crate) fn restore(
        docker: impl Into<crate::docker::Engine>,
        store: Arc<Store>,
        container: &str,
        table: &'static str,
        recreate_destination: bool,
        discovered: bool,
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
                docker: docker.into(),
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
                recreate_destination,
                discovered,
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
        #[cfg(feature = "lambda")]
        if self.table == "lambda_native_log_sources" {
            return self.sync_file(finalize);
        }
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
            let mut bytes = previous["pending"][source]["bytes"]
                .as_str()
                .map(|encoded| BASE64.decode(encoded))
                .transpose()
                .map_err(|_| Error::internal("Invalid Container log checkpoint"))?
                .unwrap_or_default();
            let timestamp = previous["pending"][source]["timestamp"]
                .as_i64()
                .unwrap_or(0);
            let record_time = previous["pending"][source]["record_time"]
                .as_str()
                .map(str::to_owned)
                .or_else(|| {
                    // Older checkpoints retained milliseconds only. Recover the exact
                    // Docker record time from a previously delivered frame when available.
                    records
                        .iter()
                        .rev()
                        .find(|(time, stream, key, count, _)| {
                            *stream == source
                                && time.timestamp_millis() == timestamp
                                && *count <= previous[key].as_u64().unwrap_or(0)
                        })
                        .map(|record| {
                            // The older collector could checkpoint a completed final
                            // fragment without emitting its line. Release that pending
                            // output even if the container has written nothing since.
                            if record.4.len() < 16 * 1024 {
                                drain_events(&mut events, timestamp, &mut bytes, true);
                            }
                            record.0.to_rfc3339()
                        })
                });
            pending.insert(source, (timestamp, bytes, record_time));
        }
        // Incomplete lines must survive snapshots: a Docker frame can end in the middle
        // of a JSON record or UTF-8 character. Bound each pending line to one log event.
        for (time, source, key, count, message) in records {
            if count <= previous[&key].as_u64().unwrap_or(0) {
                continue;
            }
            let (timestamp, bytes, record_time) = pending.get_mut(source).expect("log source");
            let current_time = time.to_rfc3339();
            // Docker's local driver can omit the final newline of a split line.
            // All its fragments share one nanosecond timestamp; a different record
            // on the same stream starts a new line, even without that delimiter.
            if !bytes.is_empty()
                && record_time
                    .as_ref()
                    .map_or(*timestamp != time.timestamp_millis(), |previous| {
                        previous != &current_time
                    })
            {
                drain_events(&mut events, *timestamp, bytes, true);
            }
            if bytes.is_empty() {
                *timestamp = time.timestamp_millis();
            }
            *record_time = Some(current_time);
            bytes.extend_from_slice(message);
            // The local driver emits full 16 KiB fragments while a line is
            // incomplete. A shorter fragment terminates it (including an empty
            // fragment for a line whose length is exactly a multiple of 16 KiB).
            // Docker 20 omits the newline on that final partial record.
            drain_events(&mut events, *timestamp, bytes, message.len() < 16 * 1024);
        }
        if finalize {
            for (timestamp, bytes, _) in pending.values_mut() {
                drain_events(&mut events, *timestamp, bytes, true);
            }
        }
        events.sort_by_key(|event| event["timestamp"].as_i64().expect("timestamp"));
        cursors.insert(
            "pending".into(),
            json!(
                pending
                    .into_iter()
                    .map(|(source, (timestamp, bytes, record_time))| (
                        source,
                        json!({"timestamp":timestamp,"bytes":BASE64.encode(bytes),"record_time":record_time})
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
        #[cfg(feature = "eks")]
        if self.table == "eks_log_sources" {
            for (stream, events) in crate::eks::route(&tx, &self.container, &mut events)? {
                self.write(&tx, &stream, &events)?;
            }
        }
        self.write(&tx, &self.stream, &events)?;
        tx.execute(
            &format!("UPDATE {} SET cursors=?2 WHERE container=?1", self.table),
            params![self.container, Value::Object(cursors).to_string()],
        )?;
        tx.commit()?;
        Ok(())
    }
    #[cfg(feature = "lambda")]
    fn sync_file(&self, finalize: bool) -> Result<(), Error> {
        use std::io::{Read, Seek, SeekFrom};
        let mut file = std::fs::File::open(&self.container)
            .map_err(|e| Error::internal(format!("Reading native Lambda logs: {e}")))?;
        let end = file
            .metadata()
            .map_err(|e| Error::internal(e.to_string()))?
            .len();
        loop {
            let mut db = self.store.lock()?;
            let tx = db.transaction()?;
            let previous: String = tx.query_row(
                "SELECT cursors FROM lambda_native_log_sources WHERE container=?1",
                [&self.container],
                |r| r.get(0),
            )?;
            let previous: Value = serde_json::from_str(&previous)?;
            let offset = previous["offset"].as_u64().unwrap_or(0);
            file.seek(SeekFrom::Start(offset))
                .map_err(|e| Error::internal(e.to_string()))?;
            let mut chunk = Vec::new();
            (&mut file)
                .take((256 * 1024).min(end.saturating_sub(offset)))
                .read_to_end(&mut chunk)
                .map_err(|e| Error::internal(e.to_string()))?;
            let count = chunk.len();
            let mut pending = previous["pending"]
                .as_str()
                .map(|v| BASE64.decode(v))
                .transpose()
                .map_err(|_| Error::internal("Invalid native log checkpoint"))?
                .unwrap_or_default();
            if count == 0 && (!finalize || pending.is_empty()) {
                return Ok(());
            }
            let timestamp = if pending.is_empty() {
                chrono::Utc::now().timestamp_millis()
            } else {
                previous["timestamp"]
                    .as_i64()
                    .unwrap_or_else(|| chrono::Utc::now().timestamp_millis())
            };
            pending.extend(chunk);
            let mut events = Vec::new();
            drain_events(&mut events, timestamp, &mut pending, finalize && count == 0);
            self.write(&tx, &self.stream, &events)?;
            tx.execute("UPDATE lambda_native_log_sources SET cursors=?2 WHERE container=?1",
                params![self.container, json!({"offset":offset + count as u64,"pending":BASE64.encode(pending),"timestamp":timestamp}).to_string()])?;
            tx.commit()?;
            if count == 0 {
                return Ok(());
            }
        }
    }
    #[cfg(all(feature = "lambda", target_os = "linux"))]
    pub(crate) fn native_checkpoint(&self) -> Result<u64, Error> {
        Ok(self.store.lock()?.query_row(
            "SELECT COALESCE(json_extract(cursors,'$.offset'),0) FROM lambda_native_log_sources WHERE container=?1",
            [&self.container],
            |row| row.get::<_, i64>(0).map(|offset| offset.max(0) as u64),
        )?)
    }
    #[cfg(feature = "eks")]
    pub(crate) fn native_offset(&self) -> Result<u64, Error> {
        Ok(self.store.lock()?.query_row(
            &format!(
                "SELECT COALESCE(json_extract(cursors,'$.offset'),0) FROM {} WHERE container=?1",
                self.table
            ),
            [&self.container],
            |r| r.get::<_, i64>(0).map(|v| v.max(0) as u64),
        )?)
    }
    #[cfg(feature = "eks")]
    pub(crate) fn native_chunk(
        &self,
        offset: u64,
        chunk: &[u8],
        finalize: bool,
    ) -> Result<(), Error> {
        let mut db = self.store.lock()?;
        let tx = db.transaction()?;
        let previous: String = tx.query_row(
            &format!("SELECT cursors FROM {} WHERE container=?1", self.table),
            [&self.container],
            |r| r.get(0),
        )?;
        let previous: Value = serde_json::from_str(&previous)?;
        if previous["offset"].as_u64().unwrap_or(0) != offset {
            return Err(Error::internal(
                "Native EKS log checkpoint changed during read",
            ));
        }
        let mut pending = previous["pending"]
            .as_str()
            .map(|v| BASE64.decode(v))
            .transpose()
            .map_err(|_| Error::internal("Invalid native EKS log checkpoint"))?
            .unwrap_or_default();
        let timestamp = if pending.is_empty() {
            chrono::Utc::now().timestamp_millis()
        } else {
            previous["timestamp"]
                .as_i64()
                .unwrap_or_else(|| chrono::Utc::now().timestamp_millis())
        };
        pending.extend_from_slice(chunk);
        let mut events = Vec::new();
        drain_events(&mut events, timestamp, &mut pending, finalize);
        for (stream, events) in crate::eks::route(&tx, &self.container, &mut events)? {
            self.write(&tx, &stream, &events)?;
        }
        self.write(&tx, &self.stream, &events)?;
        tx.execute(&format!("UPDATE {} SET cursors=?2 WHERE container=?1",self.table),params![self.container,json!({"offset":offset+chunk.len() as u64,"pending":BASE64.encode(pending),"timestamp":timestamp}).to_string()])?;
        tx.commit()?;
        Ok(())
    }
    async fn snapshot(&self) -> Result<Bytes, Error> {
        // Preserve the Engine's multiplexed frames and timestamps without CLI text conversion.
        let (status, bytes) = crate::docker::request_engine(
            &self.docker,
            axum::http::Method::GET,
            &format!(
                "/containers/{}/logs?stdout=1&stderr=1&timestamps=1",
                self.container
            ),
            Vec::new(),
        )
        .await?;
        if !status.is_success() {
            return Err(Error::internal(format!("Docker logs returned {status}")));
        }
        Ok(bytes)
    }
    #[cfg(feature = "lambda")]
    pub(crate) fn event(&self, timestamp: i64, message: &str) -> Result<(), Error> {
        let mut db = self.store.lock()?;
        let tx = db.transaction()?;
        self.write(
            &tx,
            &self.stream,
            &[json!({"timestamp":timestamp,"message":message})],
        )?;
        tx.commit()?;
        Ok(())
    }
    fn write(&self, db: &Connection, stream: &str, events: &[Value]) -> Result<(), Error> {
        if events.is_empty() {
            return Ok(());
        }
        // Automatic destinations are recreated with the events and checkpoint.
        // Explicit ECS destinations retain their configured creation policy.
        if self.recreate_destination && !self.discovered {
            #[cfg(feature = "logs")]
            for (action, input) in [
                ("CreateLogGroup", json!({"logGroupName":self.group})),
                (
                    "CreateLogStream",
                    json!({"logGroupName":self.group,"logStreamName":stream}),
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
                if self.discovered {
                    #[cfg(feature = "discovery")]
                    db.execute(
                        "INSERT INTO native_log_deliveries(account,region,log_group,log_stream,events,recreate_destination) VALUES(?1,?2,?3,?4,?5,?6)",
                        params![self.ctx.account, self.ctx.region, self.group, stream, serde_json::to_string(&events[start..index])?, self.recreate_destination],
                    )?;
                    #[cfg(not(feature = "discovery"))]
                    return Err(Error::new(
                        "ServiceDisabled",
                        "Service discovery is not enabled",
                    ));
                } else {
                    #[cfg(feature = "logs")]
                    {
                        let result = crate::logs::dispatch(
                            db,
                            &self.ctx,
                            "PutLogEvents",
                            &json!({"logGroupName":self.group,"logStreamName":stream,"logEvents":&events[start..index]}),
                        )?;
                        if result.get("rejectedLogEventsInfo").is_some() {
                            tracing::warn!(group=%self.group, "Container logs outside the ingestion/retention window were discarded");
                        }
                    }
                    #[cfg(not(feature = "logs"))]
                    return Err(Error::new(
                        "ServiceDisabled",
                        "CloudWatch Logs is not enabled",
                    ));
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

pub(crate) fn drain_events(
    events: &mut Vec<Value>,
    timestamp: i64,
    bytes: &mut Vec<u8>,
    finalize: bool,
) {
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
