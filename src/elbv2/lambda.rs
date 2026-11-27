use super::*;
use axum::{
    body::Bytes,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use base64::engine::general_purpose::STANDARD;
use std::collections::BTreeMap;

const LIMIT: usize = 1024 * 1024;
fn failure(status: StatusCode, message: &str) -> Error {
    let mut error = Error::new("LambdaTargetError", message);
    error.status = status;
    error
}
fn malformed() -> Error {
    failure(StatusCode::BAD_GATEWAY, "Invalid Lambda target response")
}

fn event(
    group: &Value,
    multi: bool,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<Value, Error> {
    let content_type = headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    let encoded = !body.is_empty()
        && (headers.contains_key("content-encoding")
            || !(content_type.starts_with("text/")
                || matches!(
                    content_type.as_str(),
                    "application/json" | "application/javascript" | "application/xml"
                )));
    let body = if encoded {
        STANDARD.encode(body)
    } else {
        std::str::from_utf8(body)
            .map_err(|_| failure(StatusCode::BAD_REQUEST, "Invalid UTF-8 request body"))?
            .to_owned()
    };
    let mut fields = BTreeMap::<String, Vec<String>>::new();
    for name in headers.keys() {
        fields.insert(
            name.to_string(),
            headers
                .get_all(name)
                .iter()
                .map(|v| String::from_utf8_lossy(v.as_bytes()).into_owned())
                .collect(),
        );
    }
    let mut query = BTreeMap::<String, Vec<String>>::new();
    for pair in uri
        .query()
        .unwrap_or_default()
        .split('&')
        .filter(|v| !v.is_empty())
    {
        let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
        query.entry(name.into()).or_default().push(value.into());
    }
    let mut value = json!({"requestContext":{"elb":{"targetGroupArn":group["TargetGroupArn"]}},"httpMethod":method.as_str(),"path":uri.path(),"isBase64Encoded":encoded,"body":body});
    if multi {
        value["multiValueHeaders"] = json!(fields);
        value["multiValueQueryStringParameters"] = json!(query);
    } else {
        value["headers"] = json!(
            fields
                .iter()
                .map(|(k, v)| (k, v.last()))
                .collect::<BTreeMap<_, _>>()
        );
        value["queryStringParameters"] = json!(
            query
                .iter()
                .map(|(k, v)| (k, v.last()))
                .collect::<BTreeMap<_, _>>()
        );
    }
    Ok(value)
}

#[cfg_attr(not(feature = "lambda"), allow(unused_variables))]
async fn call(app: &Arc<App>, ctx: &Context, target: &Value, event: Value) -> Result<Value, Error> {
    #[cfg(not(feature = "lambda"))]
    {
        Err(failure(
            StatusCode::SERVICE_UNAVAILABLE,
            "Lambda module is required to invoke this target",
        ))
    }
    #[cfg(feature = "lambda")]
    {
        let uri: Uri = format!(
            "/2015-03-31/functions/{}/invocations",
            percent_encoding::utf8_percent_encode(
                required(target, "Id")?,
                percent_encoding::NON_ALPHANUMERIC
            )
        )
        .parse()
        .map_err(|_| malformed())?;
        let app = app.clone();
        let mut ctx = ctx.clone();
        ctx.access_key.clear();
        ctx.identity = None;
        // Keep accepted invocations running if the client disconnects or a health probe times out.
        let response = tokio::spawn(async move {
            aws_mock::lambda::handle(
                &app.store,
                &app.functions,
                &app.function_urls,
                &ctx,
                &Method::POST,
                &uri,
                &HeaderMap::new(),
                Bytes::from(event.to_string()),
            )
            .await
        })
        .await
        .map_err(|_| malformed())?;
        if !response.status().is_success()
            || response.headers().contains_key("x-amz-function-error")
        {
            return Err(failure(
                StatusCode::BAD_GATEWAY,
                "Lambda target invocation failed",
            ));
        }
        let body = axum::body::to_bytes(response.into_body(), LIMIT)
            .await
            .map_err(|_| malformed())?;
        serde_json::from_slice(&body).map_err(|_| malformed())
    }
}

fn response(value: &Value, multi: bool) -> Result<Response, Error> {
    let status = value["statusCode"]
        .as_u64()
        .filter(|v| (200..=599).contains(v))
        .ok_or_else(malformed)? as u16;
    let status = StatusCode::from_u16(status).map_err(|_| malformed())?;
    let encoded = value
        .get("isBase64Encoded")
        .map(|v| v.as_bool().ok_or_else(malformed))
        .transpose()?
        .unwrap_or(false);
    let body = value
        .get("body")
        .map(|v| v.as_str().ok_or_else(malformed))
        .transpose()?
        .unwrap_or_default();
    let body = if encoded {
        STANDARD.decode(body).map_err(|_| malformed())?
    } else {
        body.as_bytes().to_vec()
    };
    let mut headers = HeaderMap::new();
    let field = if multi {
        "multiValueHeaders"
    } else {
        "headers"
    };
    if let Some(values) = value.get(field) {
        for (name, value) in values.as_object().ok_or_else(malformed)? {
            let name =
                axum::http::HeaderName::from_bytes(name.as_bytes()).map_err(|_| malformed())?;
            if multi {
                for value in value.as_array().ok_or_else(malformed)? {
                    headers.append(
                        name.clone(),
                        value
                            .as_str()
                            .ok_or_else(malformed)?
                            .parse()
                            .map_err(|_| malformed())?,
                    );
                }
            } else {
                headers.insert(
                    name,
                    value
                        .as_str()
                        .ok_or_else(malformed)?
                        .parse()
                        .map_err(|_| malformed())?,
                );
            }
        }
    }
    let remove = headers
        .keys()
        .filter(|name| super::runtime::hop(name.as_str(), &headers))
        .cloned()
        .collect::<Vec<_>>();
    for name in remove {
        headers.remove(name);
    }
    let body = if matches!(status, StatusCode::NO_CONTENT | StatusCode::NOT_MODIFIED) {
        vec![]
    } else {
        body
    };
    Ok((status, headers, body).into_response())
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn forward(
    app: &Arc<App>,
    ctx: &Context,
    group: &Value,
    private: &Value,
    target: &Value,
    method: &Method,
    uri: &Uri,
    mut headers: HeaderMap,
    body: Bytes,
) -> Result<Response, Error> {
    if body.len() > LIMIT {
        return Err(failure(
            StatusCode::PAYLOAD_TOO_LARGE,
            "Lambda target requests are limited to 1 MiB",
        ));
    }
    headers.entry("x-amzn-trace-id").or_insert(
        format!(
            "Root=1-{:08x}-{}",
            chrono::Utc::now().timestamp(),
            &uuid::Uuid::new_v4().simple().to_string()[..24]
        )
        .parse()
        .expect("trace ID"),
    );
    let multi = private["attributes"]["lambda.multi_value_headers.enabled"] == "true";
    let value = call(
        app,
        ctx,
        target,
        event(group, multi, method, uri, &headers, &body)?,
    )
    .await?;
    let mut response = response(&value, multi)?;
    if *method == Method::HEAD {
        *response.body_mut() = axum::body::Body::empty();
    }
    Ok(response)
}

pub(super) async fn probe(
    app: &Arc<App>,
    ctx: &Context,
    group: &Value,
    target: &Value,
    multi_value: bool,
) -> Result<(), Error> {
    let mut headers = HeaderMap::new();
    headers.insert(
        "user-agent",
        "ELB-HealthChecker/2.0".parse().expect("user agent"),
    );
    let uri: Uri = text(group, "HealthCheckPath")
        .parse()
        .map_err(|_| malformed())?;
    let event = event(group, multi_value, &Method::GET, &uri, &headers, &[])?;
    let output = tokio::time::timeout(
        std::time::Duration::from_secs(group["HealthCheckTimeoutSeconds"].as_u64().unwrap_or(30)),
        call(app, ctx, target, event),
    )
    .await
    .map_err(|_| Error::new("Target.Timeout", "Lambda health check timed out"))??;
    let status = output["statusCode"]
        .as_u64()
        .filter(|v| (200..=599).contains(v))
        .ok_or_else(malformed)? as u16;
    if super::runtime::status_match(required(&group["Matcher"], "HttpCode")?, status, false)? {
        Ok(())
    } else {
        Err(Error::new(
            "Target.ResponseCodeMismatch",
            format!("Health checks failed with these codes: [{status}]"),
        ))
    }
}
