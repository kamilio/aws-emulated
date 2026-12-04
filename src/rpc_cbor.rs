//! Smithy RPC v2 transport used by current AWS SDK clients.
use crate::Error;
use axum::{
    http::StatusCode,
    response::{IntoResponse, Response},
};
use ciborium::Value as Cbor;
use serde_json::{Value, json};

#[cfg(feature = "route53resolver")]
pub fn decode(body: &[u8]) -> Result<Value, Error> {
    convert(parse(body)?, 0)
}
pub(crate) fn parse(body: &[u8]) -> Result<Cbor, Error> {
    if body.is_empty() {
        return Ok(Cbor::Map(Vec::new()));
    }
    let mut reader = std::io::Cursor::new(body);
    let value: Cbor = ciborium::de::from_reader(&mut reader)
        .map_err(|_| Error::new("SerializationException", "Invalid CBOR body"))?;
    if reader.position() != body.len() as u64 {
        return Err(Error::new("SerializationException", "Trailing CBOR data"));
    }
    Ok(value)
}
pub(crate) fn convert(value: Cbor, depth: usize) -> Result<Value, Error> {
    let invalid = || Error::new("SerializationException", "Invalid Smithy CBOR value");
    if depth > 128 {
        return Err(invalid());
    }
    Ok(match value {
        Cbor::Null => Value::Null,
        Cbor::Bool(v) => json!(v),
        Cbor::Text(v) => json!(v),
        Cbor::Integer(v) => {
            let n: i128 = v.into();
            if let Ok(n) = i64::try_from(n) {
                json!(n)
            } else {
                json!(u64::try_from(n).map_err(|_| invalid())?)
            }
        }
        Cbor::Float(v) if v.is_finite() => json!(v),
        Cbor::Tag(1, v) if matches!(*v, Cbor::Integer(_) | Cbor::Float(_)) => {
            convert(*v, depth + 1)?
        }
        Cbor::Array(v) => Value::Array(
            v.into_iter()
                .map(|v| convert(v, depth + 1))
                .collect::<Result<_, _>>()?,
        ),
        Cbor::Map(v) => {
            let mut map = serde_json::Map::new();
            for (key, v) in v {
                let Cbor::Text(key) = key else {
                    return Err(invalid());
                };
                if map.insert(key, convert(v, depth + 1)?).is_some() {
                    return Err(invalid());
                }
            }
            Value::Object(map)
        }
        _ => return Err(invalid()),
    })
}
pub(crate) fn encode(value: Value, key: &str, timestamps: &[&str]) -> Result<Cbor, Error> {
    if timestamps.contains(&key) && let Some(n) = value.as_f64() {
        return Ok(Cbor::Tag(1, Box::new(Cbor::Float(n))));
    }
    Ok(match value {
        Value::Null => Cbor::Null,
        Value::Bool(v) => Cbor::Bool(v),
        Value::String(v) => Cbor::Text(v),
        Value::Number(v) => {
            if let Some(n) = v.as_u64() {
                Cbor::Integer(n.into())
            } else if let Some(n) = v.as_i64() {
                Cbor::Integer(n.into())
            } else {
                Cbor::Float(v.as_f64().ok_or_else(|| Error::internal("Invalid Smithy response number"))?)
            }
        }
        Value::Array(v) => Cbor::Array(v.into_iter().map(|v| encode(v, "", timestamps)).collect::<Result<_, _>>()?),
        Value::Object(v) => Cbor::Map(
            v.into_iter()
                .map(|(k, v)| Ok((Cbor::Text(k.clone()), encode(v, &k, timestamps)?)))
                .collect::<Result<_, Error>>()?,
        ),
    })
}
#[cfg(any(feature = "resourcegroupstaggingapi", feature = "route53resolver"))]
pub fn respond(result: Result<Value, Error>) -> Response {
    respond_with_timestamps(result, &[])
}
pub fn respond_with_timestamps(result: Result<Value, Error>, timestamps: &[&str]) -> Response {
    let (status, value) = match result {
        Ok(v) => (StatusCode::OK, v),
        Err(e) => (e.status, json!({"__type":e.code,"message":e.message})),
    };
    respond_value(status, value, timestamps)
}
pub(crate) fn respond_value(status: StatusCode, value: Value, timestamps: &[&str]) -> Response {
    let value = match encode(value, "", timestamps) {
        Ok(value) => value,
        Err(error) => return error.json_response(),
    };
    let mut body = Vec::new();
    if ciborium::ser::into_writer(&value, &mut body).is_err() {
        return Error::internal("Cannot encode CBOR response").json_response();
    }
    (
        status,
        [
            ("content-type", "application/cbor"),
            ("smithy-protocol", "rpc-v2-cbor"),
            ("x-amzn-requestid", &crate::request_metadata::id()),
        ],
        body,
    )
        .into_response()
}
