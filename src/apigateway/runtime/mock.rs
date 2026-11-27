use super::*;
fn configuration() -> Error {
    failure(
        StatusCode::INTERNAL_SERVER_ERROR,
        "Execution failed due to configuration error",
    )
}
pub(super) fn invoke(
    request: &Request<'_>,
    method: &Value,
    integration: &Value,
) -> Result<Response, Error> {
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
    let raw = std::str::from_utf8(&request.body).map_err(|_| configuration())?;
    let templates = integration["requestTemplates"].as_object();
    let body = if let Some(source) = templates
        .and_then(|v| v.get(&media))
        .and_then(Value::as_str)
    {
        template::render(request, raw, source)?.body
    } else {
        if integration["passthroughBehavior"] == "NEVER"
            || integration["passthroughBehavior"] == "WHEN_NO_TEMPLATES"
                && templates.is_some_and(|v| !v.is_empty())
        {
            return Err(failure(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "Unsupported Media Type",
            ));
        }
        raw.to_owned()
    };
    let document = serde_json::from_str::<Value>(&body).ok();
    let code = document
        .as_ref()
        .and_then(|v| v.get("statusCode"))
        .and_then(|v| {
            v.as_str()
                .map(str::to_owned)
                .or_else(|| v.as_u64().map(|n| n.to_string()))
        });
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
                    code.as_ref().is_some_and(|code| {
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
        } else if source.starts_with("integration.response.header.") {
            None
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
        .and_then(Value::as_str);
    let body = if let Some(source) = chosen {
        let result = template::render(request, &body, source)?;
        if let Some(code) = result.status {
            status = StatusCode::from_u16(code).map_err(|_| configuration())?;
        }
        for name in result.headers.keys() {
            headers.remove(name);
        }
        for (name, value) in &result.headers {
            headers.append(name.clone(), value.clone());
        }
        result.body
    } else {
        String::new()
    };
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
