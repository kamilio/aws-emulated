//! Bucket CORS configuration and browser request evaluation.
use super::*;

struct Rule {
    origins: Vec<String>,
    methods: Vec<String>,
    headers: Vec<String>,
    expose: Vec<String>,
    age: Option<i32>,
}
fn invalid_request(message: &str) -> Error {
    s3_error(StatusCode::BAD_REQUEST, "InvalidRequest", message)
}
pub(super) fn validate(body: &[u8]) -> Result<(), Error> {
    parse(body).map(|_| ())
}
fn parse(body: &[u8]) -> Result<Vec<Rule>, Error> {
    if body.len() > 64 * 1024 {
        return Err(invalid_request("CORS configuration exceeds 64 KiB"));
    }
    let document = xml(body)?;
    let root = document.root_element();
    if !root.has_tag_name("CORSConfiguration") {
        return Err(invalid_request("Expected CORSConfiguration"));
    }
    let mut rules = Vec::new();
    for node in root.children().filter(|n| n.is_element()) {
        if !node.has_tag_name("CORSRule") {
            return Err(invalid_request("Expected CORSRule"));
        }
        let mut rule = Rule {
            origins: vec![],
            methods: vec![],
            headers: vec![],
            expose: vec![],
            age: None,
        };
        let mut seen = BTreeSet::new();
        for field in node.children().filter(|n| n.is_element()) {
            if field.children().any(|n| n.is_element()) {
                return Err(invalid_request("CORS fields must be text"));
            }
            let value = field.text().unwrap_or_default();
            // These fields are returned as HTTP header values after matching.
            if value.contains(['\r', '\n']) {
                return Err(invalid_request("CORS fields cannot contain line breaks"));
            }
            match field.tag_name().name() {
                "ID" => {
                    if !seen.insert("ID") || value.chars().count() > 255 {
                        return Err(invalid_request(
                            "CORS rule ID must occur once and have at most 255 characters",
                        ));
                    }
                }
                "AllowedOrigin" => {
                    if value.is_empty() || value.matches('*').count() > 1 {
                        return Err(invalid_request(
                            "AllowedOrigin must be nonempty and contain at most one wildcard",
                        ));
                    }
                    rule.origins.push(value.into());
                }
                "AllowedMethod" => {
                    if !matches!(value, "GET" | "PUT" | "HEAD" | "POST" | "DELETE") {
                        return Err(invalid_request(
                            "Unsupported HTTP method in CORS configuration",
                        ));
                    }
                    rule.methods.push(value.into());
                }
                "AllowedHeader" | "ExposeHeader" => {
                    let expose = field.has_tag_name("ExposeHeader");
                    if value.is_empty()
                        || value.matches('*').count() > usize::from(!expose)
                        || axum::http::HeaderName::from_bytes(value.as_bytes()).is_err()
                    {
                        return Err(invalid_request("Invalid allowed or exposed CORS header"));
                    }
                    if expose {
                        rule.expose.push(value.into());
                    } else {
                        rule.headers.push(value.into());
                    }
                }
                "MaxAgeSeconds" => {
                    if !seen.insert("MaxAgeSeconds") {
                        return Err(invalid_request("MaxAgeSeconds may occur once"));
                    }
                    let age = value.parse::<i32>().map_err(|_| {
                        invalid_request("MaxAgeSeconds must be a nonnegative integer")
                    })?;
                    if age < 0 {
                        return Err(invalid_request(
                            "MaxAgeSeconds must be a nonnegative integer",
                        ));
                    }
                    rule.age = Some(age);
                }
                _ => return Err(invalid_request("Unknown CORS rule field")),
            }
        }
        if rule.origins.is_empty() || rule.methods.is_empty() {
            return Err(invalid_request(
                "CORS rules require AllowedOrigin and AllowedMethod",
            ));
        }
        rules.push(rule);
    }
    if rules.is_empty() || rules.len() > 100 {
        return Err(invalid_request(
            "CORS configuration requires 1 to 100 rules",
        ));
    }
    Ok(rules)
}
fn matches(pattern: &str, value: &str) -> bool {
    match pattern.split_once('*') {
        Some((prefix, suffix)) => {
            value.len() >= prefix.len() + suffix.len()
                && value.starts_with(prefix)
                && value.ends_with(suffix)
        }
        None => pattern == value,
    }
}
fn selected(
    config: &Value,
    origin: &str,
    method: &str,
    headers: &[&str],
) -> Result<Option<Rule>, Error> {
    let Some(body) = config["cors"].as_str() else {
        return Ok(None);
    };
    Ok(parse(body.as_bytes())?.into_iter().find(|rule| {
        rule.origins.iter().any(|pattern| matches(pattern, origin))
            && rule
                .methods
                .iter()
                .any(|allowed| allowed.eq_ignore_ascii_case(method))
            && headers.iter().all(|name| {
                rule.headers.iter().any(|pattern| {
                    matches(&pattern.to_ascii_lowercase(), &name.to_ascii_lowercase())
                })
            })
    }))
}
fn insert(response: &mut Response, name: &'static str, value: &str) -> Result<(), Error> {
    response.headers_mut().insert(
        name,
        value
            .parse()
            .map_err(|_| invalid_request("Invalid CORS response header"))?,
    );
    Ok(())
}
fn vary(response: &mut Response, preflight: bool) -> Result<(), Error> {
    let required = if preflight {
        &[
            "Origin",
            "Access-Control-Request-Headers",
            "Access-Control-Request-Method",
        ][..]
    } else {
        &["Origin"][..]
    };
    let mut values = response
        .headers()
        .get_all("vary")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(str::to_owned)
        .collect::<Vec<_>>();
    for name in required {
        if !values.iter().any(|v| v.eq_ignore_ascii_case(name)) {
            values.push((*name).into());
        }
    }
    insert(response, "vary", &values.join(", "))
}
fn allowed(response: &mut Response, rule: &Rule, origin: &str) -> Result<(), Error> {
    insert(
        response,
        "access-control-allow-origin",
        if rule.origins.iter().any(|v| v == "*") {
            "*"
        } else {
            origin
        },
    )?;
    insert(response, "access-control-allow-credentials", "true")?;
    if !rule.expose.is_empty() {
        insert(
            response,
            "access-control-expose-headers",
            &rule.expose.join(", "),
        )?;
    }
    Ok(())
}
pub(super) fn preflight(config: &Value, headers: &HeaderMap) -> Result<Response, Error> {
    let origin = header(headers, "origin").trim();
    if origin.is_empty() {
        return Err(s3_error(
            StatusCode::BAD_REQUEST,
            "BadRequest",
            "Insufficient information. Origin request header needed.",
        ));
    }
    let method = header(headers, "access-control-request-method").trim();
    let requested = header(headers, "access-control-request-headers")
        .split(',')
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .collect::<Vec<_>>();
    if requested
        .iter()
        .any(|value| axum::http::HeaderName::from_bytes(value.as_bytes()).is_err())
    {
        return Err(invalid_request("Invalid requested CORS header name"));
    }
    let Some(rule) = selected(config, origin, method, &requested)? else {
        return Err(s3_error(
            StatusCode::FORBIDDEN,
            "AccessForbidden",
            if config.get("cors").is_some() {
                "CORSResponse: This CORS request is not allowed."
            } else {
                "CORSResponse: CORS is not enabled for this bucket."
            },
        ));
    };
    let mut response = response(StatusCode::OK, &[], vec![])?;
    allowed(&mut response, &rule, origin)?;
    insert(
        &mut response,
        "access-control-allow-methods",
        &rule.methods.join(", "),
    )?;
    if !requested.is_empty() {
        insert(
            &mut response,
            "access-control-allow-headers",
            &requested.join(", "),
        )?;
    }
    if let Some(age) = rule.age {
        insert(&mut response, "access-control-max-age", &age.to_string())?;
    }
    vary(&mut response, true)?;
    Ok(response)
}
pub(super) fn apply(
    config: &Value,
    method: &Method,
    headers: &HeaderMap,
    response: &mut Response,
) -> Result<(), Error> {
    if method == Method::OPTIONS {
        return vary(response, true);
    }
    let origin = header(headers, "origin").trim();
    // Also vary responses without Origin and disallowed origins: a cache must not
    // reuse either answer when a later request comes from an allowed origin.
    if config.get("cors").is_some() || !origin.is_empty() {
        vary(response, false)?;
    }
    if origin.is_empty() {
        return Ok(());
    }
    if let Some(rule) = selected(config, origin, method.as_str(), &[])? {
        allowed(response, &rule, origin)?;
    }
    Ok(())
}
