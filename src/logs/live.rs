use super::*;
use axum::{
    body::Body,
    response::{IntoResponse, Response},
};
use std::{convert::Infallible, sync::Arc, time::Duration};

struct Session {
    store: Arc<Store>,
    ctx: Context,
    groups: std::collections::BTreeMap<String, String>,
    input: Value,
    pattern: filter::Pattern,
    cursor: i64,
    window_end: i64,
    request: String,
    id: String,
    phase: u8,
    next: tokio::time::Instant,
    deadline: tokio::time::Instant,
}
impl Drop for Session {
    fn drop(&mut self) {
        if let Ok(mut sessions) = self.store.logs_live_sessions.lock() {
            let key = (self.ctx.account.clone(), self.ctx.region.clone());
            if let Some(count) = sessions.get_mut(&key) {
                *count -= 1;
                if *count == 0 {
                    sessions.remove(&key);
                }
            }
        }
    }
}
fn strings(input: &Value, key: &str, max: usize) -> Result<Vec<String>, Error> {
    let values = input[key]
        .as_array()
        .filter(|v| !v.is_empty() && v.len() <= max)
        .ok_or_else(|| invalid(format!("{key} requires 1 to {max} strings")))?;
    values
        .iter()
        .map(|v| {
            v.as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .ok_or_else(|| invalid(format!("Invalid {key}")))
        })
        .collect()
}
pub async fn start(
    store: Arc<Store>,
    ctx: &Context,
    input: &Value,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<Response, Error> {
    #[cfg(feature = "discovery")]
    let caller = authorization::resolve(&store, services, ctx).await?;
    #[cfg(feature = "discovery")]
    let ctx = &caller;
    let identifiers = strings(input, "logGroupIdentifiers", 10)?;
    if input.get("logStreamNames").is_some() && input.get("logStreamNamePrefixes").is_some() {
        return Err(invalid(
            "Specify logStreamNames or logStreamNamePrefixes, not both",
        ));
    }
    for field in ["logStreamNames", "logStreamNamePrefixes"] {
        if input.get(field).is_some() {
            if identifiers.len() != 1 {
                return Err(invalid("Stream filters require exactly one log group"));
            }
            for name in strings(input, field, 100)? {
                if name.len() > 512 || name.contains([':', '*']) {
                    return Err(invalid(format!("Invalid {field}")));
                }
            }
        }
    }
    let expression = match input.get("logEventFilterPattern") {
        None => "",
        Some(v) => v
            .as_str()
            .ok_or_else(|| invalid("Invalid logEventFilterPattern"))?,
    };
    let pattern = filter::Pattern::parse(expression)?;
    let (groups, cursor) = {
        let db = store.lock()?;
        authorization::check(&db, ctx, "StartLiveTail", input)?;
        let mut groups = std::collections::BTreeMap::new();
        for identifier in &identifiers {
            if !identifier.starts_with("arn:")
                || identifier.ends_with('*')
                || identifier.len() > 2048
            {
                return Err(invalid(
                    "logGroupIdentifiers must contain log group ARNs without a trailing wildcard",
                ));
            }
            let (id, group) = group(&db, ctx, identifier)?;
            if group["logGroupClass"]
                .as_str()
                .is_some_and(|v| v != "STANDARD")
            {
                return Err(invalid("Live Tail requires STANDARD log groups"));
            }
            groups.insert(id, required(&group, "logGroupArn")?.to_owned());
        }
        let cursor = db.query_row("SELECT COALESCE(MAX(id),0) FROM logs_events", [], |r| {
            r.get(0)
        })?;
        (groups, cursor)
    };
    {
        let mut sessions = store
            .logs_live_sessions
            .lock()
            .map_err(|_| Error::internal("Cannot acquire Live Tail session"))?;
        let count = sessions
            .entry((ctx.account.clone(), ctx.region.clone()))
            .or_default();
        if *count >= 15 {
            return Err(Error::new(
                "LimitExceededException",
                "At most 15 Live Tail sessions may be active per account and region",
            ));
        }
        *count += 1;
    }
    let request = crate::request_metadata::id();
    let state = Session {
        store,
        ctx: ctx.clone(),
        groups,
        input: input.clone(),
        pattern,
        cursor,
        window_end: now() + 1000,
        request: request.clone(),
        id: uuid::Uuid::new_v4().to_string(),
        phase: 0,
        next: tokio::time::Instant::now() + Duration::from_secs(1),
        deadline: tokio::time::Instant::now() + Duration::from_secs(3 * 3600),
    };
    let stream = futures_util::stream::unfold(state, |mut state| async move {
        if state.phase == 3 {
            return None;
        }
        let result = match state.phase {
            0 => {
                state.phase = 1;
                frame("initial-response", false, json!({}))
            }
            1 => {
                state.phase = 2;
                let mut value = state.input.clone();
                value["requestId"] = json!(state.request);
                value["sessionId"] = json!(state.id);
                frame("sessionStart", false, value)
            }
            _ => {
                tokio::time::sleep_until(state.next.min(state.deadline)).await;
                if tokio::time::Instant::now() >= state.deadline {
                    Err(Error::new(
                        "SessionTimeoutException",
                        "Live Tail sessions expire after three hours",
                    ))
                } else {
                    let result = state
                        .read()
                        .await
                        .and_then(|v| frame("sessionUpdate", false, v));
                    state.next = tokio::time::Instant::now()
                        + Duration::from_millis((state.window_end - now()).max(0) as u64);
                    result
                }
            }
        };
        let bytes = match result {
            Ok(bytes) => bytes,
            Err(error) => {
                state.phase = 3;
                frame(
                    if error.code == "SessionTimeoutException" {
                        "SessionTimeoutException"
                    } else {
                        "SessionStreamingException"
                    },
                    true,
                    json!({"message":error.message}),
                )
                .unwrap_or_default()
            }
        };
        Some((Ok::<_, Infallible>(bytes), state))
    });
    Ok((
        [
            ("content-type", "application/vnd.amazon.eventstream"),
            ("x-amzn-requestid", request.as_str()),
        ],
        Body::from_stream(stream),
    )
        .into_response())
}
fn frame(kind: &str, exception: bool, value: Value) -> Result<Vec<u8>, Error> {
    Ok(crate::eventstream::frame(
        kind,
        exception,
        "application/json",
        &serde_json::to_vec(&value)?,
    ))
}
impl Session {
    async fn read(&mut self) -> Result<Value, Error> {
        // Model the service's ten-update buffer without a detached producer. The
        // ingestion watermark excludes history; old windows are dropped on backpressure.
        let oldest = now() - 9000;
        let minimum = if self.window_end < oldest {
            self.window_end = oldest;
            oldest - 1000
        } else {
            0
        };
        let group_ids = json!(self.groups.keys().collect::<Vec<_>>()).to_string();
        let high: i64 = {
            let db = self.store.lock()?;
            let count: i64 = db.query_row(
                "SELECT COUNT(*) FROM logs_groups WHERE id IN (SELECT value FROM json_each(?1))",
                [&group_ids],
                |r| r.get(0),
            )?;
            if count != self.groups.len() as i64 {
                return Err(group_not_found());
            }
            db.query_row(
                "SELECT COALESCE(MAX(id),0) FROM logs_events WHERE ingested<=?1",
                [self.window_end],
                |r| r.get(0),
            )?
        };
        let mut results = Vec::new();
        let mut sampled = false;
        let mut result_bytes = 0;
        while self.cursor < high {
            let batch = {
                let db = self.store.lock()?;
                let mut stmt = db.prepare("SELECT e.id,e.timestamp,e.ingested,e.message,s.name,s.id,s.group_id,e.kms_key,e.ciphertext,e.encryption_id,e.message_bytes,e.kms_remote FROM logs_events e JOIN logs_streams s ON s.id=e.stream_id WHERE e.id>?1 AND e.id<=?2 AND e.ingested>=?3 AND e.ingested<=?4 AND s.group_id IN (SELECT value FROM json_each(?5)) AND (?6='null' OR s.name IN (SELECT value FROM json_each(?6))) AND (?7='null' OR EXISTS(SELECT 1 FROM json_each(?7) WHERE substr(s.name,1,length(value))=value)) ORDER BY e.id LIMIT 256")?;
                let mut rows = stmt.query(params![
                    self.cursor,
                    high,
                    minimum,
                    self.window_end,
                    group_ids,
                    self.input["logStreamNames"].to_string(),
                    self.input["logStreamNamePrefixes"].to_string()
                ])?;
                let mut batch = Vec::new();
                let mut scanned_bytes = 0;
                while let Some(row) = rows.next()? {
                    let stored = encryption::Stored::read(row, 7)?;
                    let group_id: String = row.get(6)?;
                    let group = &self.groups[&group_id];
                    let message = encryption::decrypt(
                        &db,
                        &self.ctx,
                        group,
                        &row.get::<_, String>(5)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        &stored,
                        None,
                    )?;
                    scanned_bytes += message.len();
                    batch.push((row.get::<_,i64>(0)?,json!({"logStreamName":row.get::<_,String>(4)?,"logGroupIdentifier":group,"message":message,"timestamp":row.get::<_,i64>(1)?,"ingestionTime":row.get::<_,i64>(2)?})));
                    if scanned_bytes >= 1024 * 1024 {
                        break;
                    }
                }
                batch
            };
            if batch.is_empty() {
                break;
            }
            for (id, event) in batch {
                self.cursor = id;
                if !self
                    .pattern
                    .matches(event["message"].as_str().expect("message"))
                {
                    continue;
                }
                if results.len() == 500 {
                    sampled = true;
                    break;
                }
                result_bytes += serde_json::to_vec(&event)?.len();
                if result_bytes > 8 * 1024 * 1024 {
                    return Err(Error::new(
                        "SessionStreamingException",
                        "Native Live Tail update exceeds 8 MiB",
                    ));
                }
                results.push(event);
            }
            if sampled {
                break;
            }
            // Filtering a large nonmatching burst must not monopolize ingestion.
            tokio::task::yield_now().await;
        }
        self.cursor = self.cursor.max(high);
        self.window_end += 1000;
        Ok(json!({"sessionMetadata":{"sampled":sampled},"sessionResults":results}))
    }
}
