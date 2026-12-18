use super::*;
use axum::{
    body::Bytes,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use ciborium::Value as Cbor;
const PATH: &str = "/service/Route53AutoNaming_v20170314/operation/";
pub fn is_request(uri: &Uri, headers: &HeaderMap) -> bool {
    uri.path().starts_with(PATH)
        || headers
            .get("x-amz-target")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.starts_with("Route53AutoNaming_v20170314."))
}
fn decode(body: &[u8]) -> Result<Value, Error> {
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
                return Err(invalid("Cloud Map numbers must be finite"));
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
        _ => return Err(invalid("Unsupported CBOR value for Cloud Map")),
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
                    let timestamp = matches!(key.as_str(), "CreateDate" | "UpdateDate");
                    Ok((Cbor::Text(key), encode(value, timestamp)?))
                })
                .collect::<Result<_, Error>>()?,
        ),
    })
}

pub fn respond(result: Result<Value, Error>, cbor: bool) -> Response {
    let (status, body) = match result {
        Ok(value) => (StatusCode::OK, value),
        Err(error) => {
            let mut body = error.details;
            body.insert("__type".into(), json!(error.code));
            body.insert("message".into(), json!(error.message));
            (error.status, Value::Object(body))
        }
    };
    let mut response = if cbor {
        let encoded = (|| {
            let mut bytes = Vec::new();
            ciborium::ser::into_writer(&encode(body, false)?, &mut bytes)
                .map_err(|_| Error::internal("Cannot encode Cloud Map response"))?;
            Ok::<_, Error>(bytes)
        })();
        match encoded {
            Ok(bytes) => (
                status,
                [
                    ("content-type", "application/cbor"),
                    ("smithy-protocol", "rpc-v2-cbor"),
                ],
                bytes,
            )
                .into_response(),
            Err(error) => return error.json_response(),
        }
    } else {
        (
            status,
            [("content-type", "application/x-amz-json-1.1")],
            axum::Json(body),
        )
            .into_response()
    };
    response.headers_mut().insert(
        "x-amzn-requestid",
        crate::request_metadata::id()
            .parse()
            .expect("request ID"),
    );
    response
}
fn request<'a>(
    method: &Method,
    uri: &'a Uri,
    headers: &'a HeaderMap,
    body: &[u8],
) -> Result<(&'a str, Value), Error> {
    if method != Method::POST {
        return Err(Error::unsupported("Cloud Map HTTP method"));
    }
    let cbor = uri.path().starts_with(PATH);
    let action = if cbor {
        uri.path().strip_prefix(PATH)
    } else {
        headers
            .get("x-amz-target")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Route53AutoNaming_v20170314."))
    }
    .filter(|v| !v.is_empty() && !v.contains('/'))
    .ok_or_else(|| invalid("Invalid Cloud Map operation"))?;
    let input = if cbor {
        decode(body)?
    } else {
        serde_json::from_slice(body)?
    };
    Ok((action, input))
}

pub fn http(
    store: &Store,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: Bytes,
) -> Response {
    let result = (|| {
        let mut ctx = ctx.clone();
        ctx.resolve_credentials(store, headers, uri)?;
        let (action, input) = request(method, uri, headers, &body)?;
        let result = handle(store, &ctx, action, &input);
        #[cfg(feature = "discovery")]
        if let Err(error) = crate::cloudtrail_capture::management(
            store, &ctx, "servicediscovery", action, result.as_ref().err(),
        ) {
            tracing::error!(%error, "CloudTrail Cloud Map capture failed");
        }
        result
    })();
    respond(result, uri.path().starts_with(PATH))
}

#[cfg(feature = "discovery")]
pub async fn http_discovered(
    store: &Store,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: Bytes,
    services: Option<&crate::discovery::Discovery>,
) -> Response {
    if let Err(error) = crate::cloudtrail_capture::configure(store, services) {
        tracing::error!(%error, "CloudTrail Cloud Map capture setup failed");
    }
    let result = async {
        let mut ctx = ctx.clone();
        ctx.resolve_credentials_discovered(store, services, headers, uri)
            .await?;
        let (action, input) = request(method, uri, headers, &body)?;
        #[cfg(all(feature = "route53", not(feature = "elbv2")))]
        if action == "RegisterInstance" && input["Attributes"].get("AWS_ALIAS_DNS_NAME").is_some()
            && let Some(services) = services
        {
            crate::route53::discovered::refresh_elb(store, &ctx, services).await?;
        }
        // Terraform submits registrations concurrently and does not retry
        // ResourceInUse. Wait for admission without retaining a database lock.
        // Dependency outages still produce a bounded response; accepted work
        // remains in the durable queue independently of the waiting request.
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
        let mut address = None;
        let result = loop {
            match handle_with_ec2(store, &ctx, action, &input, address.as_ref()) {
                Err(error) if error.code == "ServiceDisabled" && address.is_none()
                    && action == "RegisterInstance" && input["Attributes"].get("AWS_EC2_INSTANCE_ID").is_some() =>
                {
                    let Some(services) = services else { break Err(error) };
                    let id = required(&input["Attributes"], "AWS_EC2_INSTANCE_ID")?;
                    match services.json(&ctx, "ec2", "AwsEmulatedEc2.GetInstancePrivateIp",
                        &json!({"InstanceId":id})).await {
                        Ok(value) => address = Some(value),
                        Err(error) => break Err(ec2_error(error)),
                    }
                }
                Err(error)
                    if error.code == "ResourceInUse"
                        && error.message == remote::PENDING
                        && tokio::time::Instant::now() < deadline =>
                {
                    tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                }
                result => break result,
            }
        };
        if let Err(error) = crate::cloudtrail_capture::management(
            store, &ctx, "servicediscovery", action, result.as_ref().err(),
        ) {
            tracing::error!(%error, "CloudTrail Cloud Map capture failed");
        }
        result
    }
    .await;
    respond(result, uri.path().starts_with(PATH))
}
/// Embed Cloud Map HTTP namespaces. DNS requires Route 53 or a discovery delivery worker.
pub fn router(
    data: impl AsRef<std::path::Path>,
) -> Result<axum::Router, Box<dyn std::error::Error>> {
    use axum::extract::State;
    let store = std::sync::Arc::new(Store::open(data.as_ref())?);
    Ok(axum::Router::new()
        .fallback(
            |State(store): State<std::sync::Arc<Store>>,
             method: Method,
             uri: Uri,
             headers: HeaderMap,
             body: Bytes| async move {
                let ctx = Context::from_request(&headers, &uri, "");
                http(&store, &ctx, &method, &uri, &headers, body)
            },
        )
        .layer(axum::middleware::from_fn(crate::request_metadata::capture))
        .with_state(store))
}
