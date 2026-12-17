use super::*;
pub(super) use crate::gateway::template::json_path;

pub(super) struct Rendered {
    pub body: Vec<u8>,
    pub status: Option<u16>,
    pub headers: HeaderMap,
}

pub(super) fn render(request: &Request<'_>, body: &str, source: &str) -> Result<Rendered, Error> {
    let mut document = json!({"apiId":request.aid,"accountId":request.ctx.account,"resourceId":request.node["id"],"resourcePath":request.node["path"],"path":format!("/{}{}",request.stage["stageName"].as_str().unwrap_or_default(),request.path),"httpMethod":request.method.as_str(),"stage":request.stage["stageName"],"requestId":request.id,"extendedRequestId":request.id,"requestTimeEpoch":chrono::Utc::now().timestamp_millis(),"identity":{"sourceIp":request.peer.ip().to_string(),"userAgent":request.headers.get("user-agent").and_then(|v|v.to_str().ok())}});
    if let Some(key) = &request.api_key {
        for (name, value) in key.as_object().expect("identity") {
            document["identity"][name] = value.clone();
        }
    }
    if let Some(auth) = request.authorization.as_ref() {
        document["authorizer"] = auth["context"].clone();
        if let Some(principal) = auth.get("principalId") {
            document["authorizer"]["principalId"] = principal.clone();
        }
    }
    let parameters: Value = request
        .parameters
        .iter()
        .map(|(key, value)| (key.clone(), Value::String(value.0.clone())))
        .collect();
    let rendered = crate::gateway::template::render_with_parameters(
        body,
        source,
        &document,
        &request.stage["variables"],
        request.headers,
        request.uri,
        &parameters,
        false,
    )?;
    Ok(Rendered {
        body: rendered.body.into_bytes(),
        status: rendered.status,
        headers: rendered.headers,
    })
}
