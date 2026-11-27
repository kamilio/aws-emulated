use super::*;

pub(super) fn configuration(value: &Value) -> Result<(), Error> {
    if required(value, "name")?.len() > 128 {
        return Err(invalid("Invalid authorizer name"));
    }
    let cognito = value["type"] == "COGNITO_USER_POOLS";
    let token = match required(value, "type")? {
        "TOKEN" | "COGNITO_USER_POOLS" => true,
        "REQUEST" => false,
        _ => {
            return Err(Error::unsupported(
                "REST authorizer type; TOKEN, REQUEST and COGNITO_USER_POOLS are supported",
            ));
        }
    };
    if cognito {
        let providers = value["providerARNs"]
            .as_array()
            .filter(|v| !v.is_empty() && v.len() <= 1000)
            .ok_or_else(|| invalid("providerARNs must contain 1–1000 user pools"))?;
        for provider in providers {
            pool(
                provider
                    .as_str()
                    .ok_or_else(|| invalid("Invalid user pool ARN"))?,
            )?;
        }
        if value
            .get("authorizerUri")
            .is_some_and(|v| !v.is_null() && v != "")
        {
            return Err(invalid("Cognito authorizers do not invoke Lambda"));
        }
    } else {
        validation::lambda_arn(required(value, "authorizerUri")?)?;
    }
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
            "Token authorizers require a single header identity source",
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
        if value.get(key).is_some() && !(cognito && key == "providerARNs") {
            return Err(invalid(format!(
                "{key} does not apply to this authorizer type"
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
    models::attachments(db, aid, value)?;
    if matches!(
        value["authorizationType"].as_str(),
        Some("CUSTOM" | "COGNITO_USER_POOLS")
    ) {
        let authorizer = resource(db, aid, "authorizers", required(value, "authorizerId")?)?;
        if (value["authorizationType"] == "COGNITO_USER_POOLS")
            != (authorizer["type"] == "COGNITO_USER_POOLS")
        {
            return Err(invalid("Method and authorizer types must match"));
        }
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
                    "providerARNs",
                ],
            )?;
            configuration(&value)?;
            for node in resources(db, aid, "resources")? {
                for (_, method) in node["resourceMethods"].as_object().into_iter().flatten() {
                    if method["authorizerId"] == id
                        && (method["authorizationType"] == "COGNITO_USER_POOLS")
                            != (value["type"] == "COGNITO_USER_POOLS")
                    {
                        return Err(invalid("Method and authorizer types must match"));
                    }
                }
            }
            save(db, aid, "authorizers", id, &value)?;
            Ok((StatusCode::OK, value))
        }
        Method::DELETE => {
            for node in resources(db, aid, "resources")? {
                if node["resourceMethods"]
                    .as_object()
                    .into_iter()
                    .flatten()
                    .any(|(_, v)| {
                        v["authorizerId"] == id
                            && matches!(
                                v["authorizationType"].as_str(),
                                Some("CUSTOM" | "COGNITO_USER_POOLS")
                            )
                    })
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

pub(super) fn pool(arn: &str) -> Result<(&str, &str, &str), Error> {
    let parts = arn.split(':').collect::<Vec<_>>();
    if parts.len() != 6
        || parts[0] != "arn"
        || !["aws", "aws-cn", "aws-us-gov"].contains(&parts[1])
        || parts[2] != "cognito-idp"
        || parts[3].is_empty()
        || parts[4].len() != 12
        || !parts[4].bytes().all(|v| v.is_ascii_digit())
    {
        return Err(invalid("Invalid user pool ARN"));
    }
    let pool = parts[5]
        .strip_prefix("userpool/")
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid("Invalid user pool ARN"))?;
    let variable = pool
        .strip_prefix("${stageVariables.")
        .and_then(|v| v.strip_suffix('}'));
    let valid = if let Some(variable) = variable {
        !variable.is_empty()
            && variable
                .bytes()
                .all(|v| v.is_ascii_alphanumeric() || v == b'_')
    } else {
        pool.strip_prefix(&format!("{}_", parts[3]))
            .is_some_and(|v| !v.is_empty() && v.bytes().all(|v| v.is_ascii_alphanumeric()))
    };
    let partition = if parts[3].starts_with("cn-") {
        "aws-cn"
    } else if parts[3].starts_with("us-gov-") {
        "aws-us-gov"
    } else {
        "aws"
    };
    if !valid || parts[1] != partition {
        return Err(invalid("Invalid user pool ARN"));
    }
    Ok((parts[3], parts[4], pool))
}
