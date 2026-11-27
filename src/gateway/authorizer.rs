use super::*;
use serde_json::json;
fn invalid_response() -> Error {
    failure(StatusCode::INTERNAL_SERVER_ERROR, "Internal Server Error")
}
fn denied() -> Error {
    failure(StatusCode::FORBIDDEN, "Forbidden")
}

pub(crate) fn authorizer_response(
    value: &Value,
    arn: &str,
    simple: bool,
    scalar_context: bool,
) -> Result<Value, Error> {
    if !value.is_object() || value.to_string().len() > 1024 * 1024 {
        return Err(invalid_response());
    }
    let context = value.get("context").cloned().unwrap_or(json!({}));
    let fields = context.as_object().ok_or_else(invalid_response)?;
    if scalar_context
        && (fields.contains_key("claims")
            || fields
                .values()
                .any(|v| !v.is_string() && !v.is_number() && !v.is_boolean()))
    {
        return Err(invalid_response());
    }
    if simple && value.get("isAuthorized").is_some() {
        return match value["isAuthorized"].as_bool() {
            Some(true) => Ok(json!({"context":context})),
            Some(false) => Err(denied()),
            None => Err(invalid_response()),
        };
    }
    let principal = value["principalId"]
        .as_str()
        .filter(|v| !v.is_empty())
        .ok_or_else(invalid_response)?;
    let policy = value["policyDocument"]
        .as_object()
        .ok_or_else(invalid_response)?;
    if policy
        .keys()
        .any(|k| !["Version", "Statement", "Id"].contains(&k.as_str()))
        || policy
            .get("Version")
            .is_some_and(|v| v != "2012-10-17" && v != "2008-10-17")
    {
        return Err(invalid_response());
    }
    let statements = match policy.get("Statement") {
        Some(Value::Array(v)) if !v.is_empty() => v.clone(),
        Some(v) if v.is_object() => vec![v.clone()],
        _ => return Err(invalid_response()),
    };
    let mut allow = false;
    let mut deny = false;
    for statement in statements {
        let fields = statement.as_object().ok_or_else(invalid_response)?;
        // Reject unsupported conditions instead of turning a conditional allow into
        // an unconditional one. Every statement is validated, even after a match.
        if fields
            .keys()
            .any(|k| !["Effect", "Action", "Resource", "Sid"].contains(&k.as_str()))
        {
            return Err(invalid_response());
        }
        let effect = statement["Effect"]
            .as_str()
            .filter(|v| matches!(*v, "Allow" | "Deny"))
            .ok_or_else(invalid_response)?;
        let actions = strings(&statement["Action"])?;
        let resources = strings(&statement["Resource"])?;
        if actions
            .iter()
            .any(|p| wildcard(&p.to_ascii_lowercase(), "execute-api:invoke"))
            && resources.iter().any(|p| wildcard(p, arn))
        {
            if effect == "Deny" {
                deny = true;
            } else {
                allow = true;
            }
        }
    }
    if deny || !allow {
        return Err(denied());
    }
    let mut output = json!({"context":context,"principalId":principal});
    if scalar_context && let Some(key) = value.get("usageIdentifierKey") {
        if !key.is_string() {
            return Err(invalid_response());
        }
        output["usageIdentifierKey"] = key.clone();
    }
    Ok(output)
}
fn strings(value: &Value) -> Result<Vec<&str>, Error> {
    match value {
        Value::String(s) if !s.is_empty() => Ok(vec![s]),
        Value::Array(values) if !values.is_empty() => values
            .iter()
            .map(|v| {
                v.as_str()
                    .filter(|v| !v.is_empty())
                    .ok_or_else(invalid_response)
            })
            .collect(),
        _ => Err(invalid_response()),
    }
}
fn wildcard(pattern: &str, value: &str) -> bool {
    let pattern = pattern.as_bytes();
    let value = value.as_bytes();
    let (mut p, mut v, mut star, mut retry) = (0, 0, None, 0);
    while v < value.len() {
        if p < pattern.len() && (pattern[p] == b'?' || pattern[p] == value[v]) {
            p += 1;
            v += 1;
        } else if p < pattern.len() && pattern[p] == b'*' {
            star = Some(p);
            p += 1;
            retry = v;
        } else if let Some(last) = star {
            p = last + 1;
            retry += 1;
            v = retry;
        } else {
            return false;
        }
    }
    while p < pattern.len() && pattern[p] == b'*' {
        p += 1;
    }
    p == pattern.len()
}
