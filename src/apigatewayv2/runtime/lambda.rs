use super::*;
use axum::http::{HeaderName, HeaderValue};
use base64::engine::general_purpose::STANDARD;

pub(super) async fn invoke(
    store: &Store,
    runtimes: &std::sync::Arc<crate::lambda::Runtimes>,
    request: &Request<'_>,
    integration: &Value,
) -> Result<Response, Error> {
    let version = integration["payloadFormatVersion"]
        .as_str()
        .unwrap_or("1.0");
    let event = event(request, version);
    if event.to_string().len() > 6 * 1024 * 1024 {
        return Err(failure(
            StatusCode::PAYLOAD_TOO_LARGE,
            "Lambda invocation exceeds 6 MiB",
        ));
    }
    let arn = validation::lambda_arn(required(integration, "integrationUri")?)?;
    let invocation = {
        let db = store.lock()?;
        crate::lambda::ServiceInvocation::prepare(
            &db,
            &request.ctx,
            &json!({"FunctionName":arn,"Payload":event}),
            None,
        )
        .map_err(|error| {
            tracing::warn!(%error,"API Gateway Lambda preparation failed");
            gateway()
        })?
    };
    // API Gateway's deadline does not cancel a Lambda invocation. Keep the runtime's
    // own timeout, response handling and log completion active after a 504.
    let runtimes = runtimes.clone();
    let request_id = request.id.clone();
    let output = tokio::spawn(async move { invocation.invoke(&runtimes, &request_id).await })
        .await
        .map_err(|_| gateway())?
        .map_err(|error| {
            tracing::warn!(%error, "API Gateway Lambda integration failed");
            gateway()
        })?;
    response(&output["Payload"], version)
}
pub(super) fn event(request: &Request<'_>, version: &str) -> Value {
    let mut headers = BTreeMap::<String, Vec<String>>::new();
    for name in request.headers.keys() {
        headers.insert(
            name.to_string(),
            request
                .headers
                .get_all(name)
                .iter()
                .map(|v| String::from_utf8_lossy(v.as_bytes()).into_owned())
                .collect(),
        );
    }
    let endpoint = url::Url::parse(&request.ctx.endpoint).expect("endpoint");
    headers.insert(
        "x-forwarded-for".into(),
        vec![request.peer.ip().to_string()],
    );
    headers.insert("x-forwarded-proto".into(), vec![endpoint.scheme().into()]);
    headers.insert(
        "x-forwarded-port".into(),
        vec![endpoint.port_or_known_default().unwrap_or(80).to_string()],
    );
    let mut query = BTreeMap::<String, Vec<String>>::new();
    for (key, value) in
        url::form_urlencoded::parse(request.uri.query().unwrap_or_default().as_bytes())
    {
        query
            .entry(key.into_owned())
            .or_default()
            .push(value.into_owned());
    }
    let media = request
        .headers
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
    let (body, encoded) = if request.body.is_empty() {
        (Value::Null, false)
    } else if text && let Ok(text) = std::str::from_utf8(&request.body) {
        (json!(text), false)
    } else {
        (json!(STANDARD.encode(&request.body)), true)
    };
    let now = chrono::Utc::now();
    let time = now.format("%d/%b/%Y:%H:%M:%S %z").to_string();
    let mut context = json!({"accountId":request.ctx.account,"apiId":request.api,"domainName":endpoint.host_str().unwrap_or("localhost"),"domainPrefix":request.api,"requestId":request.id,"stage":request.stage["stageName"]});
    if let Some(authorization) = &request.authorization {
        context["authorizer"] = if request.route["authorizationType"] == "CUSTOM" {
            if version == "2.0" {
                json!({"lambda":authorization["context"]})
            } else {
                let mut value = authorization["context"].clone();
                if let Some(principal) = authorization.get("principalId") {
                    value["principalId"] = principal.clone();
                }
                value
            }
        } else if version == "2.0" {
            json!({"jwt":authorization})
        } else {
            authorization.clone()
        };
    }
    let mut event = if version == "2.0" {
        context["routeKey"] = request.route["routeKey"].clone();
        context["time"] = json!(time);
        context["timeEpoch"] = json!(now.timestamp_millis());
        context["http"] = json!({"method":request.method.as_str(),"path":request.raw_path,"protocol":"HTTP/1.1","sourceIp":request.peer.ip().to_string(),"userAgent":request.headers.get("user-agent").and_then(|v|v.to_str().ok()).unwrap_or("")});
        let cookies = headers
            .remove("cookie")
            .unwrap_or_default()
            .iter()
            .flat_map(|v| v.split(';'))
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(str::to_owned)
            .collect::<Vec<_>>();
        let mut event = json!({"version":"2.0","routeKey":request.route["routeKey"],"rawPath":request.raw_path,"rawQueryString":request.uri.query().unwrap_or_default(),"headers":headers.iter().map(|(k,v)|(k,v.join(","))).collect::<BTreeMap<_,_>>(),"requestContext":context,"isBase64Encoded":encoded});
        if !cookies.is_empty() {
            event["cookies"] = json!(cookies);
        }
        if !query.is_empty() {
            event["queryStringParameters"] = json!(
                query
                    .iter()
                    .map(|(k, v)| (k, v.join(",")))
                    .collect::<BTreeMap<_, _>>()
            );
        }
        if !body.is_null() {
            event["body"] = body;
        }
        event
    } else {
        let resource = request.route["routeKey"]
            .as_str()
            .and_then(|v| v.split_once(' '))
            .map(|(_, v)| v)
            .unwrap_or("$default");
        context["httpMethod"] = json!(request.method.as_str());
        context["path"] = json!(request.raw_path);
        context["protocol"] = json!("HTTP/1.1");
        context["requestTime"] = json!(time);
        context["requestTimeEpoch"] = json!(now.timestamp_millis());
        context["resourcePath"] = json!(resource);
        context["extendedRequestId"] = json!(request.id);
        context["identity"] = json!({"sourceIp":request.peer.ip().to_string(),"userAgent":request.headers.get("user-agent").and_then(|v|v.to_str().ok())});
        json!({"version":"1.0","resource":resource,"path":request.raw_path,"httpMethod":request.method.as_str(),"headers":headers.iter().map(|(k,v)|(k,v.last().expect("header"))).collect::<BTreeMap<_,_>>(),"multiValueHeaders":headers,"queryStringParameters":if query.is_empty() {Value::Null} else {json!(query.iter().map(|(k,v)|(k,v.last().expect("query"))).collect::<BTreeMap<_,_>>())},"multiValueQueryStringParameters":if query.is_empty() {Value::Null} else {json!(query)},"requestContext":context,"body":body,"isBase64Encoded":encoded,"pathParameters":null,"stageVariables":null})
    };
    if !request.parameters.is_empty() {
        event["pathParameters"] = json!(request.parameters);
    }
    if request.stage["stageVariables"]
        .as_object()
        .is_some_and(|v| !v.is_empty())
    {
        event["stageVariables"] = request.stage["stageVariables"].clone();
    }
    event
}
fn response(value: &Value, version: &str) -> Result<Response, Error> {
    if version == "2.0" && value.get("statusCode").is_none() {
        let body = value
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| value.to_string());
        if body.len() > LIMIT {
            return Err(gateway());
        }
        return Ok(([("content-type", "application/json")], body).into_response());
    }
    let status = value["statusCode"]
        .as_u64()
        .filter(|v| (200..=599).contains(v))
        .and_then(|v| StatusCode::from_u16(v as u16).ok())
        .ok_or_else(gateway)?;
    let encoded = value
        .get("isBase64Encoded")
        .map(|v| v.as_bool().ok_or_else(gateway))
        .transpose()?
        .unwrap_or(false);
    let body = match value.get("body") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::String(body)) if encoded => STANDARD.decode(body).map_err(|_| gateway())?,
        Some(Value::String(body)) => body.as_bytes().to_vec(),
        _ => return Err(gateway()),
    };
    if body.len() > LIMIT {
        return Err(gateway());
    }
    let mut headers = HeaderMap::new();
    if let Some(values) = value.get("headers").filter(|v| !v.is_null()) {
        for (key, value) in values.as_object().ok_or_else(gateway)? {
            headers.insert(
                HeaderName::from_bytes(key.as_bytes()).map_err(|_| gateway())?,
                HeaderValue::from_str(value.as_str().ok_or_else(gateway)?)
                    .map_err(|_| gateway())?,
            );
        }
    }
    if version == "1.0"
        && let Some(values) = value.get("multiValueHeaders").filter(|v| !v.is_null())
    {
        for (key, values) in values.as_object().ok_or_else(gateway)? {
            let key = HeaderName::from_bytes(key.as_bytes()).map_err(|_| gateway())?;
            headers.remove(&key);
            for value in values.as_array().ok_or_else(gateway)? {
                headers.append(
                    key.clone(),
                    HeaderValue::from_str(value.as_str().ok_or_else(gateway)?)
                        .map_err(|_| gateway())?,
                );
            }
        }
    }
    if version == "2.0"
        && let Some(cookies) = value.get("cookies")
    {
        for cookie in cookies.as_array().ok_or_else(gateway)? {
            headers.append(
                "set-cookie",
                HeaderValue::from_str(cookie.as_str().ok_or_else(gateway)?)
                    .map_err(|_| gateway())?,
            );
        }
    }
    let remove = headers
        .keys()
        .filter(|k| proxy::hop_header(k.as_str(), &headers))
        .cloned()
        .collect::<Vec<_>>();
    for key in remove {
        headers.remove(key);
    }
    if !headers.contains_key("content-type") {
        headers.insert(
            "content-type",
            "application/json".parse().expect("content type"),
        );
    }
    Ok((status, headers, body).into_response())
}
