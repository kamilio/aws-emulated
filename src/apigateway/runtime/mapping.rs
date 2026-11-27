use super::*;
fn configuration() -> Error {
    failure(
        StatusCode::INTERNAL_SERVER_ERROR,
        "Execution failed due to configuration error",
    )
}
use base64::engine::general_purpose::STANDARD;

// Encoding exposes binary data to templates as base64 text. Decoding happens
// after text mapping, so templates can produce the base64 body sent as bytes.
fn transform(
    request: &Request<'_>,
    payload: &[u8],
    source: Option<&str>,
    source_binary: bool,
    target_binary: bool,
) -> Result<template::Rendered, Error> {
    let body = if source_binary && !target_binary {
        STANDARD.encode(payload).into_bytes()
    } else {
        payload.to_vec()
    };
    if body.len() > LIMIT {
        return Err(configuration());
    }
    let mut rendered = if let Some(source) = source {
        template::render(
            request,
            std::str::from_utf8(&body).map_err(|_| configuration())?,
            source,
        )?
    } else {
        template::Rendered {
            body,
            status: None,
            headers: HeaderMap::new(),
        }
    };
    if !source_binary && target_binary {
        rendered.body = STANDARD
            .decode(&rendered.body)
            .map_err(|_| configuration())?;
    }
    if rendered.body.len() > LIMIT {
        return Err(configuration());
    }
    Ok(rendered)
}
fn target_binary(handling: &Value, fallback: bool) -> bool {
    match handling.as_str() {
        Some("CONVERT_TO_BINARY") => true,
        Some("CONVERT_TO_TEXT") => false,
        _ => fallback,
    }
}
pub(super) fn request_body(
    request: &Request<'_>,
    api: &Value,
    integration: &Value,
) -> Result<Vec<u8>, Error> {
    let media = request
        .headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/json")
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    let templates = integration["requestTemplates"].as_object();
    let source = templates
        .and_then(|v| v.get(&media))
        .and_then(Value::as_str);
    if source.is_none()
        && (integration["passthroughBehavior"] == "NEVER"
            || integration["passthroughBehavior"] == "WHEN_NO_TEMPLATES"
                && templates.is_some_and(|v| !v.is_empty()))
    {
        return Err(failure(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "Unsupported Media Type",
        ));
    }
    let source_binary = binary(api, &media);
    Ok(transform(
        request,
        &request.body,
        source,
        source_binary,
        target_binary(&integration["contentHandling"], source_binary),
    )?
    .body)
}
pub(super) fn mock(
    request: &Request<'_>,
    api: &Value,
    method: &Value,
    integration: &Value,
) -> Result<Response, Error> {
    let body = request_body(request, api, integration)?;
    let code = serde_json::from_slice::<Value>(&body)
        .ok()
        .and_then(|v| v.get("statusCode").cloned())
        .and_then(|v| {
            v.as_str()
                .map(str::to_owned)
                .or_else(|| v.as_u64().map(|n| n.to_string()))
        });
    respond(
        request,
        api,
        method,
        integration,
        &body,
        &HeaderMap::new(),
        code.as_deref(),
    )
}
pub(super) fn respond(
    request: &Request<'_>,
    api: &Value,
    method: &Value,
    integration: &Value,
    body: &[u8],
    backend_headers: &HeaderMap,
    code: Option<&str>,
) -> Result<Response, Error> {
    let document = serde_json::from_slice::<Value>(body).ok();
    let responses = integration["integrationResponses"]
        .as_object()
        .ok_or_else(configuration)?;
    let selected = responses
        .values()
        .find(|v| {
            v["selectionPattern"]
                .as_str()
                .filter(|v| !v.is_empty())
                .is_some_and(|p| {
                    code.is_some_and(|code| {
                        regex::Regex::new(&format!("^(?:{p})$")).is_ok_and(|r| r.is_match(code))
                    })
                })
        })
        .or_else(|| {
            responses
                .values()
                .find(|v| v["selectionPattern"].as_str().is_none_or(str::is_empty))
        })
        .ok_or_else(configuration)?;
    let code = required(selected, "statusCode")?;
    let method_response = method["methodResponses"]
        .get(code)
        .ok_or_else(configuration)?;
    let mut status = StatusCode::from_bytes(code.as_bytes()).map_err(|_| configuration())?;
    let mut headers = HeaderMap::new();
    headers.insert(
        "content-type",
        "application/json".parse().expect("content type"),
    );
    for (target, source) in selected["responseParameters"]
        .as_object()
        .into_iter()
        .flatten()
    {
        if method_response["responseParameters"].get(target).is_none() {
            return Err(configuration());
        }
        let name = target
            .strip_prefix("method.response.header.")
            .ok_or_else(configuration)?;
        let source = source.as_str().ok_or_else(configuration)?;
        let value = if source.starts_with('\'') && source.ends_with('\'') {
            Some(source[1..source.len() - 1].to_owned())
        } else if let Some(path) = source.strip_prefix("integration.response.body.") {
            let value = template::json_path(
                document.as_ref().ok_or_else(configuration)?,
                &format!("$.{path}"),
            )?;
            Some(
                value
                    .as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| value.to_string()),
            )
        } else if let Some(name) = source.strip_prefix("integration.response.header.") {
            backend_headers
                .get(name)
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned)
        } else {
            mapped(request, source, false)
        };
        if let Some(value) = value {
            headers.insert(
                axum::http::HeaderName::from_bytes(name.as_bytes()).map_err(|_| configuration())?,
                value.parse().map_err(|_| configuration())?,
            );
        }
    }
    let templates = selected["responseTemplates"].as_object();
    let accept = request
        .headers
        .get("accept")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/json")
        .split(',')
        .next()
        .unwrap_or_default()
        .split(';')
        .next()
        .unwrap_or_default()
        .trim();
    let chosen = templates
        .and_then(|v| {
            v.get(accept)
                .or_else(|| v.get("application/json"))
                .or_else(|| (v.len() == 1).then(|| v.values().next()).flatten())
        })
        .and_then(Value::as_str)
        .filter(|source| !source.is_empty());
    // MOCK has no backend media type. Header mappings change the outgoing
    // headers, not the type of the integration payload being converted.
    let source_binary = backend_headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| binary(api, v));
    let target_binary = target_binary(&selected["contentHandling"], binary(api, accept));
    let payload = if integration["type"] == "MOCK" && chosen.is_none() {
        &[][..]
    } else {
        body
    };
    let result = transform(request, payload, chosen, source_binary, target_binary)?;
    if let Some(code) = result.status {
        status = StatusCode::from_u16(code).map_err(|_| configuration())?;
    }
    for name in result.headers.keys() {
        headers.remove(name);
    }
    for (name, value) in &result.headers {
        headers.append(name.clone(), value.clone());
    }
    let body = result.body;
    let mut response = (status, body).into_response();
    for name in headers.keys() {
        response.headers_mut().remove(name);
    }
    for (key, value) in &headers {
        if !crate::gateway::hop_header(key.as_str(), &headers) && key != "content-length" {
            response.headers_mut().append(key.clone(), value.clone());
        }
    }
    if matches!(status, StatusCode::NO_CONTENT | StatusCode::NOT_MODIFIED) {
        *response.body_mut() = axum::body::Body::empty();
        response.headers_mut().remove("content-length");
    }
    Ok(response)
}
