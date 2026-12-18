use super::*;
use axum::{
    extract::{ConnectInfo, State as AxumState},
    http::{HeaderName, HeaderValue, Version},
};
use sha2::{Digest, Sha256};
use std::net::SocketAddr;

pub(super) struct State {
    pub store: Arc<Store>,
    pub runtimes: Arc<Runtimes>,
    pub id: String,
    pub endpoint: String,
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn serve(
    AxumState(state): AxumState<Arc<State>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    method: Method,
    uri: Uri,
    version: Version,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let request_id = uuid::Uuid::new_v4().to_string();
    let result = invoke(
        &state,
        peer,
        &method,
        &uri,
        version,
        &headers,
        body,
        &request_id,
    )
    .await;
    let mut response = result.unwrap_or_else(error_response);
    response
        .headers_mut()
        .insert("x-amzn-requestid", request_id.parse().expect("request ID"));
    if method == Method::HEAD {
        *response.body_mut() = axum::body::Body::empty();
    }
    response
}

#[allow(clippy::too_many_arguments)]
async fn invoke(
    state: &State,
    peer: SocketAddr,
    method: &Method,
    uri: &Uri,
    version: Version,
    headers: &HeaderMap,
    body: Bytes,
    request_id: &str,
) -> Result<Response, Error> {
    let (ctx, name, qualifier, config) = {
        let db = state.store.lock()?;
        let row: Option<(String, String, String, String, String)> = db
            .query_row(
                "SELECT account,region,name,qualifier,document FROM lambda_urls WHERE id=?1",
                [&state.id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )
            .optional()?;
        let (account, region, name, qualifier, document) = row.ok_or_else(forbidden)?;
        (
            Context {
                account,
                region,
                endpoint: state.endpoint.clone(),
                identity: None,
                access_key: String::new(),
            },
            name,
            qualifier,
            serde_json::from_str::<Value>(&document)?,
        )
    };
    let cors = config.get("Cors");
    let origin = headers.get("origin").and_then(|v| v.to_str().ok());
    if method == Method::OPTIONS
        && let (Some(cors), Some(origin), Some(requested)) = (
            cors,
            origin,
            headers
                .get("access-control-request-method")
                .and_then(|v| v.to_str().ok()),
        )
    {
        let origin = allowed(cors, "AllowOrigins", origin, false).ok_or_else(forbidden)?;
        if allowed(cors, "AllowMethods", requested, false).is_none() {
            return Err(forbidden());
        }
        if headers
            .get("access-control-request-headers")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|requested| {
                requested
                    .split(',')
                    .any(|name| allowed(cors, "AllowHeaders", name.trim(), true).is_none())
            })
        {
            return Err(forbidden());
        }
        let mut response = StatusCode::OK.into_response();
        response.headers_mut().insert(
            "access-control-allow-origin",
            origin.parse().expect("validated origin"),
        );
        cors_headers(response.headers_mut(), cors, true);
        return Ok(response);
    }
    let result = async {
    let mut caller = crate::lambda_url_identity::signature::verify(&state.store, &ctx, method, uri, headers, &format!("{:x}",Sha256::digest(&body)),
        #[cfg(feature = "discovery")] state.runtimes.services.as_ref()).await?;
    if let Some((_identity,evidence))=&mut caller {
        #[cfg(feature = "discovery")]
        {evidence["Policies"]=crate::iam_identity::policies_discovered(&state.store,_identity,&evidence["Credential"],state.runtimes.services.as_ref()).await?;}
        if evidence["Expiration"].as_f64().is_none_or(|time|time<=chrono::Utc::now().timestamp_millis() as f64/1000.0) {return Err(forbidden());}
    }
    let (function, code, _) = {
        let db = state.store.lock()?;
        let current:Option<String>=db.query_row("SELECT document FROM lambda_urls WHERE id=?1",[&state.id],|r|r.get(0)).optional()?;
        if current.map(|v|serde_json::from_str::<Value>(&v)).transpose()?.as_ref()!=Some(&config) {return Err(forbidden());}
        super::authorization::authorize(&db, &ctx, &name, &qualifier, required(&config, "AuthType")?, caller.as_ref(), peer.ip())?;
        load(&db, &ctx, &name, &qualifier, true)?
    };
    let url = url::Url::parse(required(&config, "FunctionUrl")?)
        .map_err(|error| Error::internal(error.to_string()))?;
    let now = chrono::Utc::now();
    let mut request_headers = BTreeMap::<String, String>::new();
    for key in headers.keys() {
        let values = headers
            .get_all(key)
            .iter()
            .map(|value| String::from_utf8_lossy(value.as_bytes()).into_owned())
            .collect::<Vec<_>>();
        request_headers.insert(key.as_str().into(), values.join(","));
    }
    request_headers.insert("x-forwarded-for".into(), peer.ip().to_string());
    request_headers.insert("x-forwarded-proto".into(), "http".into());
    request_headers.insert(
        "x-forwarded-port".into(),
        url.port_or_known_default().expect("URL port").to_string(),
    );
    let mut event = json!({"version":"2.0","routeKey":"$default","rawPath":uri.path(),"rawQueryString":uri.query().unwrap_or_default(),"headers":request_headers,"requestContext":{"accountId":ctx.account,"apiId":state.id,"domainName":url.host_str().expect("host"),"domainPrefix":state.id,"http":{"method":method.as_str(),"path":percent_encoding::percent_decode_str(uri.path()).decode_utf8_lossy(),"protocol":format!("{version:?}"),"sourceIp":peer.ip().to_string(),"userAgent":headers.get("user-agent").and_then(|v|v.to_str().ok()).unwrap_or("")},"requestId":request_id,"routeKey":"$default","stage":"$default","time":now.format("%d/%b/%Y:%H:%M:%S %z").to_string(),"timeEpoch":now.timestamp_millis()},"isBase64Encoded":false});
    if config["AuthType"] == "AWS_IAM" {
        let (caller,_) = caller.as_ref().expect("authenticated caller");
        let identity = caller.identity.as_ref().expect("caller identity");
        event["requestContext"]["authorizer"] = json!({"iam":{"accessKey":caller.access_key,"accountId":caller.account,"userArn":identity["Arn"],"userId":identity["UserId"]}});
    }
    let mut query = BTreeMap::<String, String>::new();
    for (key, value) in url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes()) {
        query
            .entry(key.into_owned())
            .and_modify(|v| {
                v.push(',');
                v.push_str(&value);
            })
            .or_insert(value.into_owned());
    }
    if !query.is_empty() {
        event["queryStringParameters"] = json!(query);
    }
    let cookies = headers
        .get_all("cookie")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|value| value.split(';'))
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .collect::<Vec<_>>();
    if !cookies.is_empty() {
        event["cookies"] = json!(cookies);
    }
    if !body.is_empty() {
        let media = headers
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .split(';')
            .next()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        let text = media.starts_with("text/")
            || media.ends_with("+json")
            || media.ends_with("+xml")
            || matches!(
                media.as_str(),
                "application/json"
                    | "application/xml"
                    | "application/javascript"
                    | "application/x-www-form-urlencoded"
            );
        if text && let Ok(body) = std::str::from_utf8(&body) {
            event["body"] = json!(body);
        } else {
            event["body"] = json!(base64::engine::general_purpose::STANDARD.encode(&body));
            event["isBase64Encoded"] = json!(true);
        }
    }
    let payload = serde_json::to_vec(&event)?;
    if payload.len() > 6 * 1024 * 1024 {
        let mut error = invalid("Function URL event exceeds 6 MiB");
        error.status = StatusCode::PAYLOAD_TOO_LARGE;
        return Err(error);
    }
    let output = if config["InvokeMode"] == "RESPONSE_STREAM" {
        match streaming::start(
            state.runtimes.clone(), ctx, function, code, payload.into(), None, false,
            request_id.to_owned(),
        ).await? {
            streaming::Invocation::Buffered(output) => output,
            streaming::Invocation::Streaming(content_type, chunks, task) => {
                return stream_response(content_type, chunks, task).await;
            }
        }
    } else {
        state.runtimes
            .invoke(
                &ctx,
                &function,
                &code,
                payload.into(),
                None,
                false,
                request_id,
                None,
                || Ok(()),
            )
            .await?
    };
    if output.failed {
        return Err(bad_gateway());
    }
    response(&output.body)
    }.await;
    let mut response = result.unwrap_or_else(error_response);
    if let (Some(cors), Some(origin)) = (cors, origin)
        && let Some(origin) = allowed(cors, "AllowOrigins", origin, false)
    {
        response.headers_mut().insert(
            "access-control-allow-origin",
            origin.parse().expect("validated origin"),
        );
        cors_headers(response.headers_mut(), cors, false);
    }
    Ok(response)
}

fn error_response(error: Error) -> Response {
    if error.status.is_server_error() {
        tracing::error!(%error, "Lambda Function URL request failed");
    }
    (error.status, axum::Json(json!({"Message": if error.status.is_server_error() {"Internal Server Error"} else {&error.message}}))).into_response()
}

pub(super) fn forbidden() -> Error {
    let mut error = Error::new("AccessDeniedException", "Forbidden");
    error.status = StatusCode::FORBIDDEN;
    error
}
fn bad_gateway() -> Error {
    let mut error = Error::internal("Invalid Lambda HTTP response or handler failure");
    error.status = StatusCode::BAD_GATEWAY;
    error
}

fn response(body: &[u8]) -> Result<Response, Error> {
    let result: Value = serde_json::from_slice(body).map_err(|_| bad_gateway())?;
    if ![
        "statusCode",
        "headers",
        "cookies",
        "body",
        "isBase64Encoded",
    ]
    .iter()
    .any(|key| result.get(*key).is_some())
    {
        let body = result
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| result.to_string());
        return Ok(([("content-type", "application/json")], body).into_response());
    }
    let base64 = match result.get("isBase64Encoded") {
        None | Some(Value::Null) => false,
        Some(value) => value.as_bool().ok_or_else(bad_gateway)?,
    };
    let body = match result.get("body") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::String(body)) if base64 => base64::engine::general_purpose::STANDARD
            .decode(body)
            .map_err(|_| bad_gateway())?,
        Some(Value::String(body)) => body.as_bytes().to_vec(),
        _ => return Err(bad_gateway()),
    };
    http_response(&result, body.into())
}

fn http_response(result: &Value, body: axum::body::Body) -> Result<Response, Error> {
    let status = match result.get("statusCode") {
        None => StatusCode::OK,
        Some(value) => value
            .as_u64()
            .filter(|v| (200..=599).contains(v))
            .and_then(|v| StatusCode::from_u16(v as u16).ok())
            .ok_or_else(bad_gateway)?,
    };
    let mut response = (status, body).into_response();
    if let Some(headers) = result.get("headers").filter(|v| !v.is_null()) {
        for (name, value) in headers.as_object().ok_or_else(bad_gateway)? {
            let name = HeaderName::from_bytes(name.as_bytes()).map_err(|_| bad_gateway())?;
            // Framing and connection lifetime belong to the HTTP server, not the handler.
            if matches!(
                name.as_str(),
                "connection"
                    | "content-length"
                    | "transfer-encoding"
                    | "keep-alive"
                    | "trailer"
                    | "upgrade"
            ) {
                continue;
            }
            let value = HeaderValue::from_str(value.as_str().ok_or_else(bad_gateway)?)
                .map_err(|_| bad_gateway())?;
            response.headers_mut().insert(name, value);
        }
    }
    if let Some(cookies) = result.get("cookies").filter(|v| !v.is_null()) {
        for cookie in cookies.as_array().ok_or_else(bad_gateway)? {
            response.headers_mut().append(
                "set-cookie",
                cookie
                    .as_str()
                    .ok_or_else(bad_gateway)?
                    .parse()
                    .map_err(|_| bad_gateway())?,
            );
        }
    }
    if !response.headers().contains_key("content-type") {
        response
            .headers_mut()
            .insert("content-type", HeaderValue::from_static("application/json"));
    }
    if matches!(status, StatusCode::NO_CONTENT | StatusCode::NOT_MODIFIED) {
        *response.body_mut() = axum::body::Body::empty();
    }
    Ok(response)
}

pub(super) fn validate_cors(cors: &Value) -> Result<(), Error> {
    let cors = cors
        .as_object()
        .ok_or_else(|| invalid("Cors must be an object"))?;
    for (key, value) in cors {
        match key.as_str() {
            "AllowCredentials" if value.is_boolean() => {}
            "MaxAge" if value.as_u64().is_some_and(|v| v <= 86400) => {}
            "AllowOrigins" | "AllowMethods" | "AllowHeaders" | "ExposeHeaders" => {
                let values = value
                    .as_array()
                    .ok_or_else(|| invalid("CORS lists must be arrays"))?;
                if values.len() > if key == "AllowMethods" { 6 } else { 100 } {
                    return Err(invalid("Too many CORS values"));
                }
                for value in values {
                    let value = value
                        .as_str()
                        .ok_or_else(|| invalid("CORS values must be strings"))?;
                    let limit = match key.as_str() {
                        "AllowOrigins" => 253,
                        "AllowMethods" => 6,
                        _ => 1024,
                    };
                    if value.is_empty()
                        || value.len() > limit
                        || HeaderValue::from_str(value).is_err()
                    {
                        return Err(invalid("Invalid CORS value"));
                    }
                }
            }
            _ => return Err(invalid("Invalid CORS setting")),
        }
    }
    Ok(())
}
fn allowed<'a>(cors: &'a Value, key: &str, value: &str, ignore_case: bool) -> Option<&'a str> {
    cors[key]
        .as_array()?
        .iter()
        .filter_map(Value::as_str)
        .find(|allowed| {
            *allowed == "*"
                || (if ignore_case {
                    allowed.eq_ignore_ascii_case(value)
                } else {
                    *allowed == value
                })
        })
}
fn cors_headers(headers: &mut HeaderMap, cors: &Value, preflight: bool) {
    if cors["AllowCredentials"] == true {
        headers.insert(
            "access-control-allow-credentials",
            HeaderValue::from_static("true"),
        );
    }
    let fields: &[(&str, &str)] = if preflight {
        &[
            ("AllowMethods", "access-control-allow-methods"),
            ("AllowHeaders", "access-control-allow-headers"),
        ]
    } else {
        &[("ExposeHeaders", "access-control-expose-headers")]
    };
    for (key, header) in fields {
        if let Some(values) = cors[key].as_array().filter(|v| !v.is_empty()) {
            headers.insert(
                *header,
                values
                    .iter()
                    .filter_map(Value::as_str)
                    .collect::<Vec<_>>()
                    .join(",")
                    .parse()
                    .expect("validated CORS"),
            );
        }
    }
    if preflight && let Some(age) = cors["MaxAge"].as_u64() {
        headers.insert(
            "access-control-max-age",
            age.to_string().parse().expect("age"),
        );
    }
}

async fn stream_response(
    content_type: HeaderValue,
    mut chunks: tokio::sync::mpsc::Receiver<Bytes>,
    task: tokio::task::JoinHandle<Result<runtime::Output, Error>>,
) -> Result<Response, Error> {
    use futures_util::{StreamExt, stream};
    let mut first = Bytes::new();
    let metadata = if content_type == "application/vnd.awslambda.http-integration-response" {
        // The JSON prelude and its eight NUL delimiter may span HTTP chunks.
        let mut prefix = Vec::new();
        'read: loop {
            let chunk = chunks.recv().await.ok_or_else(bad_gateway)?;
            for (i, byte) in chunk.iter().enumerate() {
                prefix.push(*byte);
                if prefix.len() > 32 * 1024 + 8 {
                    return Err(bad_gateway());
                }
                if *byte == 0 && prefix.ends_with(&[0; 8]) {
                    let value: Value = serde_json::from_slice(&prefix[..prefix.len() - 8])
                        .map_err(|_| bad_gateway())?;
                    if !value.is_object() {
                        return Err(bad_gateway());
                    }
                    first = chunk.slice(i + 1..);
                    break 'read Some(value);
                }
            }
        }
    } else {
        None
    };
    let data = stream::unfold(chunks, |mut chunks| async move {
        chunks.recv().await.map(|bytes| (Ok(bytes), chunks))
    });
    // After HTTP headers are committed a failed handler must truncate the transfer.
    let end = stream::once(async move {
        match task.await {
            Ok(Ok(output)) if !output.failed => Ok(Bytes::new()),
            _ => Err(std::io::Error::other("Lambda response stream interrupted")),
        }
    });
    let body = axum::body::Body::from_stream(stream::iter([Ok(first)]).chain(data).chain(end));
    match metadata {
        Some(value) => http_response(&value, body),
        None => Ok(([("content-type", content_type)], body).into_response()),
    }
}
