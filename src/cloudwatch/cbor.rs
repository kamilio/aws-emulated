//! Smithy RPC v2 CBOR transport used by current AWS SDKs and Terraform.
use super::{Error, Value, invalid, json};
use axum::{
    http::{StatusCode, Uri},
    response::{IntoResponse, Response},
};
use ciborium::Value as Cbor;

pub fn action(uri: &Uri) -> Option<&str> {
    uri.path()
        .strip_prefix("/service/GraniteServiceVersion20100801/operation/")
}
pub fn decode(body: &[u8]) -> Result<Value, Error> {
    if body.is_empty() {
        return Ok(json!({}));
    }
    let mut reader = std::io::Cursor::new(body);
    let value: Cbor =
        ciborium::de::from_reader(&mut reader).map_err(|_| invalid("Invalid CBOR request body"))?;
    if reader.position() != body.len() as u64 {
        return Err(invalid("Trailing CBOR data"));
    }
    from_cbor(value, 0)
}
fn from_cbor(value: Cbor, depth: usize) -> Result<Value, Error> {
    if depth > 128 {
        return Err(invalid("CBOR nesting exceeds 128 levels"));
    }
    Ok(match value {
        Cbor::Null => Value::Null,
        Cbor::Bool(v) => json!(v),
        Cbor::Text(v) => json!(v),
        Cbor::Integer(v) => {
            let v: i128 = v.into();
            if let Ok(v) = i64::try_from(v) {
                json!(v)
            } else if let Ok(v) = u64::try_from(v) {
                json!(v)
            } else {
                return Err(invalid("CBOR integer is out of range"));
            }
        }
        Cbor::Float(v) => {
            if !v.is_finite() {
                return Err(invalid("CloudWatch numbers must be finite"));
            }
            json!(v)
        }
        Cbor::Tag(1, v) => {
            if !matches!(*v, Cbor::Integer(_) | Cbor::Float(_)) {
                return Err(invalid("CBOR timestamps must be numeric"));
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
            let mut map = serde_json::Map::new();
            for (key, value) in entries {
                let Cbor::Text(key) = key else {
                    return Err(invalid("CBOR map keys must be strings"));
                };
                if map.insert(key, from_cbor(value, depth + 1)?).is_some() {
                    return Err(invalid("Duplicate CBOR map key"));
                }
            }
            Value::Object(map)
        }
        _ => return Err(invalid("Unsupported CBOR value for CloudWatch")),
    })
}
fn encode(value: Value, timestamp: bool) -> Result<Cbor, Error> {
    if timestamp && value.is_number() {
        return Ok(Cbor::Tag(
            1,
            Box::new(Cbor::Float(
                value
                    .as_f64()
                    .ok_or_else(|| Error::internal("Cannot encode timestamp"))?,
            )),
        ));
    }
    Ok(match value {
        Value::Null => Cbor::Null,
        Value::Bool(v) => Cbor::Bool(v),
        Value::String(v) => Cbor::Text(v),
        Value::Number(v) => {
            if let Some(v) = v.as_i64() {
                Cbor::Integer(v.into())
            } else if let Some(v) = v.as_u64() {
                Cbor::Integer(v.into())
            } else {
                Cbor::Float(
                    v.as_f64()
                        .ok_or_else(|| Error::internal("Cannot encode number"))?,
                )
            }
        }
        Value::Array(values) => Cbor::Array(
            values
                .into_iter()
                .map(|v| encode(v, timestamp))
                .collect::<Result<_, _>>()?,
        ),
        Value::Object(map) => Cbor::Map(
            map.into_iter()
                .map(|(key, value)| {
                    let timestamp = key.ends_with("Timestamp")
                        || matches!(
                            key.as_str(),
                            "StartTime" | "EndTime" | "Timestamps" | "LastModified" | "CreatedAt" | "UpdatedAt" | "CreationDate" | "LastUpdateDate" | "StartDate" | "ExpireDate"
                        );
                    let encoded = if key == "MetricWidgetImage" {
                        use base64::Engine;
                        Cbor::Bytes(base64::engine::general_purpose::STANDARD.decode(value.as_str().ok_or_else(||Error::internal("Invalid metric widget image"))?).map_err(|_|Error::internal("Invalid metric widget PNG encoding"))?)
                    } else { encode(value,timestamp)? };
                    Ok((Cbor::Text(key), encoded))
                })
                .collect::<Result<_, Error>>()?,
        ),
    })
}
pub fn respond(action: &str, result: Result<Value, Error>) -> Response {
    let query_error = result.as_ref().err().map(|error| {
        format!(
            "{};{}",
            error.code,
            if error.status.is_server_error() {
                "Receiver"
            } else {
                "Sender"
            }
        )
    });
    let (status, body) = match result {
        Ok(body) => (StatusCode::OK, body),
        Err(error) => {
            let shape = match error.code.as_str() {
                "InvalidParameterValue" => "InvalidParameterValueException",
                "InvalidParameterCombination" => "InvalidParameterCombinationException",
                "InvalidParameterInput" => "DashboardInvalidInputError",
                "ResourceNotFound" if action == "GetDashboard" => "DashboardNotFoundError",
                "InvalidFormat" => "InvalidFormatFault",
                "LimitExceeded" => "LimitExceededFault",
                "MissingParameter" => "MissingRequiredParameterException",
                "InternalError" => "InternalServiceFault",
                code => code,
            };
            let mut body = error.details;
            body.insert("__type".into(), json!(shape));
            body.insert("message".into(), json!(error.message));
            (error.status, Value::Object(body))
        }
    };
    let bytes = (|| {
        let mut bytes = Vec::new();
        ciborium::ser::into_writer(&encode(body, false)?, &mut bytes)
            .map_err(|_| Error::internal("Cannot encode CBOR response"))?;
        Ok::<_, Error>(bytes)
    })();
    let mut response = match bytes {
        Ok(bytes) => (status, bytes).into_response(),
        Err(error) => return respond(action, Err(error)),
    };
    if let Some(error) = query_error.and_then(|value| value.parse().ok()) {
        response.headers_mut().insert("x-amzn-query-error", error);
    }
    response.headers_mut().insert(
        "content-type",
        "application/cbor".parse().expect("content type"),
    );
    response
        .headers_mut()
        .insert("smithy-protocol", "rpc-v2-cbor".parse().expect("protocol"));
    response.headers_mut().insert(
        "x-amzn-requestid",
        crate::request_metadata::id()
            .parse()
            .expect("request ID"),
    );
    response
}
