//! Legacy CBOR representation of the Kinesis JSON 1.1 protocol.
use super::*;
use axum::{
    http::HeaderMap,
    response::{IntoResponse, Response},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use ciborium::Value as Cbor;

pub fn requested(headers: &HeaderMap) -> bool {
    headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| {
            v.split(';')
                .next()
                .unwrap_or_default()
                .trim()
                .eq_ignore_ascii_case("application/x-amz-cbor-1.1")
        })
}
fn malformed(message: &str) -> Error {
    Error::new("SerializationException", message)
}
pub(super) fn decode(body: &[u8]) -> Result<Value, Error> {
    if body.is_empty() {
        return Ok(json!({}));
    }
    let mut reader = std::io::Cursor::new(body);
    let value: Cbor =
        ciborium::de::from_reader(&mut reader).map_err(|_| malformed("Invalid CBOR body"))?;
    if reader.position() != body.len() as u64 {
        return Err(malformed("Trailing CBOR data"));
    }
    from_cbor(value, 0)
}
fn from_cbor(value: Cbor, depth: usize) -> Result<Value, Error> {
    if depth > 128 {
        return Err(malformed("CBOR nesting exceeds 128 levels"));
    }
    Ok(match value {
        Cbor::Null => Value::Null,
        Cbor::Bool(v) => json!(v),
        Cbor::Text(v) => json!(v),
        Cbor::Bytes(v) => json!(STANDARD.encode(v)),
        Cbor::Integer(v) => {
            let value: i128 = v.into();
            if let Ok(v) = i64::try_from(value) {
                json!(v)
            } else if let Ok(v) = u64::try_from(value) {
                json!(v)
            } else {
                return Err(malformed("CBOR integer out of range"));
            }
        }
        Cbor::Float(v) => {
            if !v.is_finite() {
                return Err(malformed("CBOR numbers must be finite"));
            }
            json!(v)
        }
        Cbor::Tag(1, v) => {
            if !matches!(*v, Cbor::Integer(_) | Cbor::Float(_)) {
                return Err(malformed("CBOR timestamp must be numeric"));
            }
            from_cbor(*v, depth + 1)?
        }
        Cbor::Array(values) => Value::Array(
            values
                .into_iter()
                .map(|v| from_cbor(v, depth + 1))
                .collect::<Result<_, _>>()?,
        ),
        Cbor::Map(entries) => {
            let mut result = Map::new();
            for (k, v) in entries {
                let Cbor::Text(k) = k else {
                    return Err(malformed("CBOR map keys must be strings"));
                };
                if result.insert(k, from_cbor(v, depth + 1)?).is_some() {
                    return Err(malformed("Duplicate CBOR map key"));
                }
            }
            Value::Object(result)
        }
        _ => return Err(malformed("Unsupported CBOR value")),
    })
}
pub(super) fn encode(value: Value, key: &str, records: bool) -> Result<Cbor, Error> {
    if (key.ends_with("Timestamp") || matches!(key,"StartedAt"|"EndedAt"|"EarliestAllowedEndAt"))
        && let Some(number) = value.as_f64()
    {
        return Ok(Cbor::Tag(1, Box::new(Cbor::Float(number))));
    }
    Ok(match value {
        Value::Null => Cbor::Null,
        Value::Bool(v) => Cbor::Bool(v),
        Value::String(v) if records && key == "Data" => Cbor::Bytes(
            STANDARD
                .decode(v)
                .map_err(|_| Error::internal("Invalid saved record bytes"))?,
        ),
        Value::String(v) => Cbor::Text(v),
        Value::Number(v) => {
            if let Some(v) = v.as_i64() {
                Cbor::Integer(v.into())
            } else if let Some(v) = v.as_u64() {
                Cbor::Integer(v.into())
            } else {
                Cbor::Float(
                    v.as_f64()
                        .ok_or_else(|| Error::internal("Invalid JSON number"))?,
                )
            }
        }
        Value::Array(values) => Cbor::Array(
            values
                .into_iter()
                .map(|v| encode(v, key, records))
                .collect::<Result<_, _>>()?,
        ),
        Value::Object(values) => Cbor::Map(
            values
                .into_iter()
                .map(|(k, v)| Ok((Cbor::Text(k.clone()), encode(v, &k, records)?)))
                .collect::<Result<_, Error>>()?,
        ),
    })
}
pub fn respond(action: &str, result: Result<Value, Error>) -> Response {
    let (status, value) = match result {
        Ok(v) => (axum::http::StatusCode::OK, v),
        Err(e) => (e.status, json!({"__type":e.code,"message":e.message})),
    };
    let result = (|| {
        let mut bytes = Vec::new();
        ciborium::ser::into_writer(&encode(value, "", matches!(action,"GetRecords"|"ReceiveQueueRecords"|"ReceiveDeadLetterQueueRecords"))?, &mut bytes)
            .map_err(|_| Error::internal("Cannot encode CBOR response"))?;
        Ok::<_, Error>(bytes)
    })();
    match result {
        Ok(bytes) => (
            status,
            [
                ("content-type", "application/x-amz-cbor-1.1"),
                ("x-amzn-requestid", &crate::request_metadata::id()),
            ],
            bytes,
        )
            .into_response(),
        Err(error) => respond(action, Err(error)),
    }
}
