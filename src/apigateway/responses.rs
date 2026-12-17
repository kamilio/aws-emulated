use super::*;

const TYPES: &[(&str, Option<&str>)] = &[
    ("DEFAULT_4XX", None), ("DEFAULT_5XX", None),
    ("RESOURCE_NOT_FOUND", Some("404")), ("BAD_REQUEST_PARAMETERS", Some("400")),
    ("BAD_REQUEST_BODY", Some("400")), ("INTEGRATION_FAILURE", Some("504")),
    ("INTEGRATION_TIMEOUT", Some("504")), ("API_CONFIGURATION_ERROR", Some("500")),
    ("REQUEST_TOO_LARGE", Some("413")), ("UNSUPPORTED_MEDIA_TYPE", Some("415")),
    ("ACCESS_DENIED", Some("403")), ("AUTHORIZER_CONFIGURATION_ERROR", Some("500")),
    ("AUTHORIZER_FAILURE", Some("500")), ("EXPIRED_TOKEN", Some("403")),
    ("INVALID_API_KEY", Some("403")), ("INVALID_SIGNATURE", Some("403")),
    ("MISSING_AUTHENTICATION_TOKEN", Some("403")), ("QUOTA_EXCEEDED", Some("429")),
    ("THROTTLED", Some("429")), ("UNAUTHORIZED", Some("401")),
    ("WAF_FILTERED", Some("403")),
];
fn default(kind: &str) -> Result<Value, Error> {
    let (_, status) = TYPES.iter().find(|(name, _)| *name == kind)
        .ok_or_else(|| invalid("Invalid gateway response type"))?;
    let mut value = json!({"responseType":kind,"defaultResponse":true,"responseParameters":{},"responseTemplates":{"application/json":"{\"message\":$context.error.messageString}"}});
    if let Some(status) = status { value["statusCode"] = json!(status); }
    Ok(value)
}
fn get(db: &Connection, aid: &str, kind: &str) -> Result<Value, Error> {
    let fallback = default(kind)?;
    match resource(db, aid, "gatewayresponses", kind) {
        Ok(value) => Ok(value),
        Err(e) if e.status == StatusCode::NOT_FOUND => Ok(fallback),
        Err(e) => Err(e),
    }
}
fn validate(value: &Value) -> Result<(), Error> {
    if let Some(status) = value.get("statusCode") {
        let status = status.as_str().ok_or_else(|| invalid("Invalid status code"))?;
        if status.len() != 3 || status.parse::<u16>().ok().is_none_or(|v| !(100..=599).contains(&v)) {
            return Err(invalid("Invalid status code"));
        }
    }
    for field in ["responseParameters", "responseTemplates"] {
        let entries = value[field].as_object().ok_or_else(|| invalid(format!("Invalid {field}")))?;
        for (key, value) in entries {
            let text = value.as_str().ok_or_else(|| invalid(format!("Invalid {field}")))?;
            if field == "responseParameters" {
                let header = key.strip_prefix("gatewayresponse.header.").ok_or_else(|| invalid("Invalid gateway response header"))?;
                header.parse::<axum::http::HeaderName>().map_err(|_| invalid("Invalid header name"))?;
                let literal = text.strip_prefix('\'').and_then(|s| s.strip_suffix('\''));
                if let Some(literal) = literal {
                    literal.parse::<axum::http::HeaderValue>().map_err(|_| invalid("Invalid header value"))?;
                } else if !matches!(text, "context.error.message" | "context.error.responseType" | "context.requestId") {
                    return Err(Error::unsupported("Gateway response parameter expression"));
                }
            } else if key.is_empty() { return Err(invalid("Invalid template content type")); }
        }
    }
    Ok(())
}
pub(super) fn control(db: &Connection, ctx: &Context, aid: &str, method: &Method, uri: &Uri, p: &[&str], input: &Value) -> Result<(StatusCode, Value), Error> {
    if p.len() == 3 && *method == Method::GET {
        let mut values = TYPES.iter().map(|(kind,_)| get(db,aid,kind)).collect::<Result<Vec<_>,_>>()?;
        for value in &mut values { value["id"] = value["responseType"].clone(); }
        let mut output = page(ctx,uri,values)?;
        for value in output["item"].as_array_mut().expect("items") { value.as_object_mut().expect("response").remove("id"); }
        return Ok((StatusCode::OK,output));
    }
    if p.len() != 4 { return Err(missing()); }
    let kind = p[3];
    let mut value = get(db,aid,kind)?;
    match *method {
        Method::GET => return Ok((StatusCode::OK,value)),
        Method::DELETE => { delete(db,aid,"gatewayresponses",kind)?; return Ok((StatusCode::ACCEPTED,json!({}))); }
        Method::PUT => {
            value = default(kind)?;
            for key in ["statusCode","responseParameters","responseTemplates"] {
                if let Some(v) = input.get(key) { value[key] = v.clone(); }
            }
        }
        Method::PATCH => {
            let mut patch = input.clone();
            if let Some(ops) = patch["patchOperations"].as_array_mut() {
                for op in ops {
                    if let Some(path) = op["path"].as_str() {
                        op["path"] = json!(path.replacen("/parameters/", "/responseParameters/", 1).replacen("/templates/", "/responseTemplates/", 1));
                    }
                }
            }
            validation::patch(&mut value,&patch,&["statusCode","responseParameters","responseTemplates"])?;
        }
        _ => return Err(Error::unsupported("Gateway response operation")),
    }
    validate(&value)?;
    value["defaultResponse"] = json!(false);
    save(db,aid,"gatewayresponses",kind,&value)?;
    Ok((StatusCode::OK,value))
}

pub(super) fn render(error: Error, configs: &[Value], request_id: &str) -> Response {
    let kind = match error.status.as_u16() {
        400 if error.message == "Invalid request body" => "BAD_REQUEST_BODY",
        400 => "BAD_REQUEST_PARAMETERS", 404 => "RESOURCE_NOT_FOUND",
        413 => "REQUEST_TOO_LARGE", 415 => "UNSUPPORTED_MEDIA_TYPE",
        504 => "INTEGRATION_TIMEOUT", 502 => "INTEGRATION_FAILURE",
        500 => "API_CONFIGURATION_ERROR", _ => return error_response(error),
    };
    let fallback = if error.status.is_server_error() { "DEFAULT_5XX" } else { "DEFAULT_4XX" };
    let Some(config) = configs.iter().find(|v| v["responseType"] == kind)
        .or_else(|| configs.iter().find(|v| v["responseType"] == fallback)) else { return error_response(error); };
    let status = config["statusCode"].as_str().and_then(|s| s.parse::<u16>().ok()).and_then(|s| StatusCode::from_u16(s).ok()).unwrap_or(error.status);
    let template = config["responseTemplates"]["application/json"].as_str().unwrap_or("{\"message\":$context.error.messageString}");
    let body = template.replace("$context.error.messageString", &json!(error.message).to_string())
        .replace("$context.error.message", &error.message).replace("$context.error.responseType", kind)
        .replace("$context.error.validationErrorString", &error.message).replace("$context.requestId", request_id);
    let mut response = (status, [("content-type","application/json")], body).into_response();
    for (key, value) in config["responseParameters"].as_object().into_iter().flatten() {
        let Some(name) = key.strip_prefix("gatewayresponse.header.") else { continue; };
        let text = value.as_str().unwrap_or_default();
        let value = match text {
            "context.error.message" => error.message.as_str(), "context.error.responseType" => kind,
            "context.requestId" => request_id, _ => text.strip_prefix('\'').and_then(|s| s.strip_suffix('\'')).unwrap_or_default(),
        };
        if let (Ok(name),Ok(value)) = (name.parse::<axum::http::HeaderName>(),value.parse::<axum::http::HeaderValue>()) { response.headers_mut().insert(name,value); }
    }
    response
}
