use super::*;

pub(super) fn configuration(value: &Value) -> Result<(), Error> {
    if required(value, "name")?.len() > 128 {
        return Err(invalid("Invalid authorizer name"));
    }
    let token = match required(value, "type")? {
        "TOKEN" => true,
        "REQUEST" => false,
        _ => {
            return Err(Error::unsupported(
                "REST authorizer type; TOKEN and REQUEST are supported",
            ));
        }
    };
    validation::lambda_arn(required(value, "authorizerUri")?)?;
    let ttl = value["authorizerResultTtlInSeconds"]
        .as_u64()
        .filter(|v| *v <= 3600)
        .ok_or_else(|| invalid("Authorizer TTL must be between 0 and 3600"))?;
    let sources = sources(value)?;
    if (token || ttl > 0) && sources.is_empty() {
        return Err(invalid("identitySource is required"));
    }
    if token && (sources.len() != 1 || !sources[0].starts_with("method.request.header.")) {
        return Err(invalid(
            "TOKEN authorizers require a single header identity source",
        ));
    }
    for source in sources {
        if let Some(name) = source.strip_prefix("method.request.header.") {
            axum::http::HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| invalid("Invalid identity header"))?;
        } else if let Some(name) = source.strip_prefix("method.request.querystring.") {
            if name.is_empty()
                || name
                    .chars()
                    .any(|v| v.is_whitespace() || "?&=#".contains(v))
            {
                return Err(invalid("Invalid identity query parameter"));
            }
        } else if let Some(name) = source.strip_prefix("stageVariables.") {
            if name.is_empty() || !name.bytes().all(|v| v.is_ascii_alphanumeric() || v == b'_') {
                return Err(invalid("Invalid identity stage variable"));
            }
        } else if ![
            "context.httpMethod",
            "context.path",
            "context.resourcePath",
            "context.stage",
            "context.identity.sourceIp",
        ]
        .contains(&source)
        {
            return Err(invalid("Unsupported identity source"));
        }
    }
    if let Some(pattern) = value.get("identityValidationExpression") {
        let pattern = pattern
            .as_str()
            .ok_or_else(|| invalid("Invalid identity validation expression"))?;
        if token && !pattern.is_empty() {
            expression(pattern)?;
        }
    }
    if let Some(role) = value.get("authorizerCredentials").filter(|v| !v.is_null()) {
        let role = role
            .as_str()
            .ok_or_else(|| invalid("Invalid authorizer credentials"))?;
        if !role.is_empty()
            && !(role.starts_with("arn:") && role.contains(":iam::") && role.contains(":role/"))
        {
            return Err(invalid("Invalid authorizer role ARN"));
        }
    }
    for key in ["providerARNs", "jwtConfiguration"] {
        if value.get(key).is_some() {
            return Err(invalid(format!(
                "{key} does not apply to Lambda authorizers"
            )));
        }
    }
    Ok(())
}
pub(super) fn sources(value: &Value) -> Result<Vec<&str>, Error> {
    match value.get("identitySource") {
        None => Ok(Vec::new()),
        Some(Value::String(v)) if v.is_empty() => Ok(Vec::new()),
        Some(Value::String(v)) => Ok(v.split(',').map(str::trim).collect()),
        _ => Err(invalid("Invalid identity source")),
    }
}
pub(super) fn expression(pattern: &str) -> Result<regex::Regex, Error> {
    regex::Regex::new(pattern)
        .map_err(|_| invalid("Unsupported or invalid identity validation expression"))
}
pub(super) fn method(db: &Connection, aid: &str, value: &Value) -> Result<(), Error> {
    validation::method(value)?;
    if value["authorizationType"] == "CUSTOM" {
        resource(db, aid, "authorizers", required(value, "authorizerId")?)?;
    }
    Ok(())
}
pub(super) fn control(
    db: &Connection,
    ctx: &Context,
    aid: &str,
    method: &Method,
    uri: &Uri,
    parts: &[&str],
    input: &Value,
) -> Result<(StatusCode, Value), Error> {
    if parts.len() == 3 {
        return match *method {
            Method::GET => Ok((
                StatusCode::OK,
                page(ctx, uri, resources(db, aid, "authorizers")?)?,
            )),
            Method::POST => {
                let mut value = input.clone();
                value["id"] = json!(id());
                value
                    .as_object_mut()
                    .expect("authorizer")
                    .entry("authorizerResultTtlInSeconds")
                    .or_insert(json!(300));
                configuration(&value)?;
                save(db, aid, "authorizers", required(&value, "id")?, &value)?;
                Ok((StatusCode::CREATED, value))
            }
            _ => Err(Error::unsupported("Authorizer operation")),
        };
    }
    if parts.len() != 4 {
        return Err(missing());
    }
    let id = parts[3];
    let mut value = resource(db, aid, "authorizers", id)?;
    match *method {
        Method::GET => Ok((StatusCode::OK, value)),
        Method::PATCH => {
            validation::patch(
                &mut value,
                input,
                &[
                    "name",
                    "type",
                    "authType",
                    "authorizerUri",
                    "authorizerCredentials",
                    "identitySource",
                    "identityValidationExpression",
                    "authorizerResultTtlInSeconds",
                ],
            )?;
            configuration(&value)?;
            save(db, aid, "authorizers", id, &value)?;
            Ok((StatusCode::OK, value))
        }
        Method::DELETE => {
            for node in resources(db, aid, "resources")? {
                if node["resourceMethods"]
                    .as_object()
                    .into_iter()
                    .flatten()
                    .any(|(_, v)| v["authorizerId"] == id && v["authorizationType"] == "CUSTOM")
                {
                    return Err(conflict("Authorizer is referenced by a method"));
                }
            }
            delete(db, aid, "authorizers", id)?;
            Ok((StatusCode::ACCEPTED, json!({})))
        }
        _ => Err(Error::unsupported("Authorizer operation")),
    }
}
pub(super) fn flush(db: &Connection, aid: &str, stage: &str) -> Result<(), Error> {
    db.execute("INSERT INTO rest_gateway_authorizer_generations(api,stage,generation) VALUES(?1,?2,?3) ON CONFLICT(api,stage) DO UPDATE SET generation=excluded.generation",params![aid,stage,uuid::Uuid::new_v4().to_string()])?;
    db.execute(
        "DELETE FROM rest_gateway_authorizer_cache WHERE api=?1 AND stage=?2",
        params![aid, stage],
    )?;
    Ok(())
}
