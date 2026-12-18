use super::*;
use axum::{
    body::Body,
    http::HeaderMap,
    response::{IntoResponse, Response},
};
use base64::engine::general_purpose::STANDARD;
use std::io::Read;
mod proto;
mod split;

fn list<'a>(value: &'a Value, name: &str) -> Result<&'a [Value], Error> {
    match value.get(name) {
        None => Ok(&[]),
        Some(Value::Array(items)) => Ok(items),
        _ => Err(invalid(format!("Invalid {name}"))),
    }
}

fn attributes(values: &[Value]) -> Result<Value, Error> {
    let mut result = json!({});
    for entry in values {
        result[required(entry, "key")?] = any(&entry["value"])?;
    }
    Ok(result)
}

fn any(value: &Value) -> Result<Value, Error> {
    let fields = value
        .as_object()
        .filter(|v| v.len() <= 1)
        .ok_or_else(|| invalid("Expected OTLP AnyValue"))?;
    let Some((name, v)) = fields.iter().next() else {
        return Ok(Value::Null);
    };
    match name.as_str() {
        "intValue" => v
            .as_i64()
            .or_else(|| v.as_str()?.parse().ok())
            .map(Value::from)
            .ok_or_else(|| invalid("Invalid intValue")),
        "stringValue" | "bytesValue" if v.is_string() => Ok(v.clone()),
        "doubleValue"
            if v.is_number() || matches!(v.as_str(), Some("NaN" | "Infinity" | "-Infinity")) =>
        {
            Ok(v.clone())
        }
        "boolValue" if v.is_boolean() => Ok(v.clone()),
        "kvlistValue" if v.is_object() => attributes(list(v, "values")?),
        "arrayValue" if v.is_object() => list(v, "values")?
            .iter()
            .map(any)
            .collect::<Result<Vec<_>, _>>()
            .map(Value::Array),
        _ => Err(invalid("Invalid OTLP value")),
    }
}

fn normalize(v: &Value) -> Result<Value, Error> {
    if !v.is_object() {
        return Err(invalid("Expected OTLP object"));
    }
    let mut result = v.clone();
    if let Some(fields) = v.get("attributes") {
        result["attributes"] = attributes(
            fields
                .as_array()
                .ok_or_else(|| invalid("Invalid attributes"))?,
        )?;
    }
    Ok(result)
}

fn timestamp(record: &Value) -> Result<i64, Error> {
    for key in ["timeUnixNano", "observedTimeUnixNano"] {
        if let Some(n) = record.get(key) {
            let n = n
                .as_u64()
                .or_else(|| n.as_str()?.parse().ok())
                .ok_or_else(|| invalid("Invalid OTLP timestamp"))?;
            if n != 0 {
                return Ok((n / 1_000_000) as i64);
            }
        }
    }
    Ok(now())
}

pub async fn ingest(
    store: &Store,
    ctx: &Context,
    headers: &HeaderMap,
    body: &[u8],
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<Response, Error> {
    #[cfg(feature = "discovery")]
    let caller = authorization::resolve(store, services, ctx).await?;
    #[cfg(feature = "discovery")]
    let ctx = &caller;
    let header = |key: &str| {
        headers
            .get(key)
            .and_then(|s| s.to_str().ok())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| invalid(format!("Missing {key}")))
    };
    let mut input = json!({"logGroupName":header("x-aws-log-group")?,"logStreamName":header("x-aws-log-stream")?});
    let binary = match header("content-type")?.split(';').next() {
        Some("application/x-protobuf") => true,
        Some("application/json") => false,
        _ => return Err(invalid("Unsupported OTLP Content-Type")),
    };
    let mut decoded = Vec::new();
    const MAX: usize = 64 * 1024 * 1024;
    let bytes = match headers.get("content-encoding").map(|v| v.as_bytes()) {
        None | Some(b"identity") => body,
        Some(b"gzip") => {
            flate2::read::GzDecoder::new(body)
                .take(MAX as u64 + 1)
                .read_to_end(&mut decoded)
                .map_err(|_| invalid("Invalid gzip"))?;
            &decoded
        }
        _ => return Err(invalid("Unsupported content encoding")),
    };
    if bytes.len() > MAX {
        return Err(invalid("OTLP request too large"));
    }
    let document = if binary {
        proto::decode(bytes)?
    } else {
        serde_json::from_slice(bytes).map_err(|_| invalid("Invalid OTLP JSON"))?
    };
    if !document["resourceLogs"].is_array() {
        return Err(invalid("Expected OTLP export request"));
    }
    let mut records = Vec::new();
    let mut total = 0;
    for resource in list(&document, "resourceLogs")? {
        if !resource.is_object() {
            return Err(invalid("Invalid resourceLogs entry"));
        }
        let info = resource.get("resource").map(normalize).transpose()?;
        for scope in list(resource, "scopeLogs")? {
            if !scope.is_object() {
                return Err(invalid("Invalid scopeLogs entry"));
            }
            let scope_info = scope.get("scope").map(normalize).transpose()?;
            for record in list(scope, "logRecords")? {
                let time = timestamp(record)?;
                let mut message = normalize(record)?;
                if let Some(body) = record.get("body") {
                    message["body"] = any(body)?;
                }
                if let Some(v) = &info {
                    message["resource"] = v.clone()
                }
                if let Some(v) = &scope_info {
                    message["scope"] = v.clone()
                }
                let mut text = message.to_string();
                total += text.len() + 26;
                if total > MAX {
                    return Err(invalid("Expanded OTLP records exceed 64 MiB"));
                }
                let objects = if text.len() + 26 > 1_048_576 {
                    let objects = split::split(&mut message, text.len())?;
                    text = message.to_string();
                    objects
                } else {
                    Vec::new()
                };
                records.push((time, text, objects));
            }
        }
    }
    records.sort_by_key(|r| r.0);
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    authorization::check(&tx, ctx, "PutLogEvents", &input)?;
    expire_events(&tx, ctx)?;
    let (id, _) = group(&tx, ctx, required(&input, "logGroupName")?)?;
    stream(&tx, &id, required(&input, "logStreamName")?)?;
    let mut counts =
        json!({"tooOldLogEventCount":0,"expiredLogEventCount":0,"tooNewLogEventCount":0});
    let mut rejected = 0;
    let mut records = records.into_iter().peekable();
    while let Some((time, message, objects)) = records.next() {
        let mut bytes = message.len() + 26;
        let mut batch = vec![json!({"timestamp":time,"message":message})];
        while objects.is_empty()
            && batch.len() < 10000
            && records.peek().is_some_and(|(t, m, o)| {
                o.is_empty() && *t - time <= 86400000 && bytes + m.len() + 26 <= 1048576
            })
        {
            let (t, m, _) = records.next().unwrap();
            bytes += m.len() + 26;
            batch.push(json!({"timestamp":t,"message":m}));
        }
        let len = batch.len() as i64;
        input["logEvents"] = Value::Array(batch);
        let result = events::put(&tx, ctx, &input, objects, false)?;
        let info = &result["rejectedLogEventsInfo"];
        let old = info["tooOldLogEventEndIndex"].as_i64().unwrap_or(0);
        let expired = info["expiredLogEventEndIndex"].as_i64().unwrap_or(old) - old;
        let new = len - info["tooNewLogEventStartIndex"].as_i64().unwrap_or(len);
        for (name, n) in [
            ("tooOldLogEventCount", old),
            ("expiredLogEventCount", expired),
            ("tooNewLogEventCount", new),
        ] {
            counts[name] = json!(counts[name].as_i64().unwrap() + n);
            rejected += n;
        }
    }
    tx.commit()?;
    let message = if rejected > 0 {
        counts.to_string()
    } else {
        String::new()
    };
    if binary {
        return Ok((
            [("content-type", "application/x-protobuf")],
            proto::response(rejected, message),
        )
            .into_response());
    }
    Ok(axum::Json(if rejected == 0 {
        json!({})
    } else {
        json!({"partialSuccess":{"rejectedLogRecords":rejected,"errorMessage":message}})
    })
    .into_response())
}

pub async fn get(
    store: &Store,
    ctx: &Context,
    input: &Value,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<Response, Error> {
    #[cfg(feature = "discovery")]
    let caller = authorization::resolve(store, services, ctx).await?;
    #[cfg(feature = "discovery")]
    let ctx = &caller;
    let pointer = required(input, "logObjectPointer")?;
    if pointer.len() > 512 || input.get("unmask").is_some_and(|v| !v.is_boolean()) {
        return Err(invalid("Invalid log object request"));
    }
    let db = store.lock()?;
    expire_events(&db, ctx)?;
    let (name,bytes):(String,Vec<u8>)=db.query_row("SELECT g.name,o.content FROM logs_objects o JOIN logs_events e ON e.id=o.event_id JOIN logs_streams s ON s.id=e.stream_id JOIN logs_groups g ON g.id=s.group_id WHERE o.pointer=?1 AND g.account=?2 AND g.region=?3",params![pointer,ctx.account,ctx.region],|r|Ok((r.get(0)?,r.get(1)?))).optional()?.ok_or_else(||Error::new("ResourceNotFoundException","Log object not found"))?;
    authorization::check(&db, ctx, "GetLogObject", &json!({"logGroupName":name}))?;
    let frames = futures_util::stream::unfold((bytes, 0usize), |(bytes, offset)| async move {
        let (kind, payload, next) = if offset == 0 {
            ("initial-response", json!({}), 1)
        } else {
            if offset > bytes.len() {
                return None;
            }
            let end = (offset - 1 + 65536).min(bytes.len());
            (
                "fields",
                json!({"data":STANDARD.encode(&bytes[offset-1..end])}),
                end + 1,
            )
        };
        let frame = crate::eventstream::frame(
            kind,
            false,
            "application/json",
            &serde_json::to_vec(&payload).unwrap(),
        );
        Some((Ok::<_, std::convert::Infallible>(frame), (bytes, next)))
    });
    Ok((
        [("content-type", "application/vnd.amazon.eventstream")],
        Body::from_stream(frames),
    )
        .into_response())
}
