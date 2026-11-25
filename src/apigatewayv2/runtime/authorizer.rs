use super::*;
use sha2::{Digest, Sha256};

fn invalid_response() -> Error {
    failure(StatusCode::INTERNAL_SERVER_ERROR, "Internal Server Error")
}
fn denied() -> Error {
    failure(StatusCode::FORBIDDEN, "Forbidden")
}
fn unauthorized() -> Error {
    failure(StatusCode::UNAUTHORIZED, "Unauthorized")
}

pub(super) async fn authorize(
    store: &Store,
    runtimes: &std::sync::Arc<crate::lambda::Runtimes>,
    request: &Request<'_>,
    config: &Value,
) -> Result<Value, Error> {
    let sources = identities(request, config)?;
    let version = required(config, "authorizerPayloadFormatVersion")?;
    let arn = format!(
        "arn:{}:execute-api:{}:{}:{}/{}/{}/{}",
        request.ctx.partition(),
        request.ctx.region,
        request.ctx.account,
        request.api,
        request.stage["stageName"].as_str().expect("stage"),
        request.method,
        request.route_path.trim_start_matches('/')
    );
    let ttl = config["authorizerResultTtlInSeconds"]
        .as_i64()
        .unwrap_or(300);
    let stage = request.stage["stageName"].as_str().expect("stage");
    // Hash ordered identities together with the deployed configuration. Cache keys
    // never contain raw tokens, and changed configurations cannot reuse old results.
    let key = format!(
        "{:x}",
        Sha256::digest(json!([config, sources]).to_string().as_bytes())
    );
    let generation = if ttl > 0 && !sources.is_empty() {
        let db = store.lock()?;
        db.execute(
            "DELETE FROM apigateway_authorizer_cache WHERE expires<=?1",
            [chrono::Utc::now().timestamp()],
        )?;
        db.execute("INSERT OR IGNORE INTO apigateway_authorizer_generations(api,stage,generation) SELECT ?1,?2,?3 WHERE EXISTS(SELECT 1 FROM apigateway_resources WHERE api=?1 AND kind='stages' AND id=?2)",params![request.api,stage,uuid::Uuid::new_v4().to_string()])?;
        let generation: Option<String> = db.query_row("SELECT generation FROM apigateway_authorizer_generations WHERE api=?1 AND stage=?2",params![request.api,stage],|r|r.get(0)).optional()?;
        let cached: Option<String> = db.query_row("SELECT document FROM apigateway_authorizer_cache WHERE api=?1 AND stage=?2 AND key=?3",params![request.api,stage,key],|r|r.get(0)).optional()?;
        if let Some(cached) = cached {
            return evaluate(&serde_json::from_str(&cached)?, config, &arn);
        }
        generation
    } else {
        None
    };
    let mut event = lambda::event(request, version);
    event.as_object_mut().expect("event").remove("body");
    event
        .as_object_mut()
        .expect("event")
        .remove("isBase64Encoded");
    event["type"] = json!("REQUEST");
    if version == "2.0" {
        event["routeArn"] = json!(arn);
        event["identitySource"] = json!(sources);
    } else {
        event["methodArn"] = json!(arn);
        event["identitySource"] = json!(sources.join(","));
        event["authorizationToken"] = json!(sources.join(","));
    }
    let invocation = {
        let db = store.lock()?;
        crate::lambda::ServiceInvocation::prepare(&db,&request.ctx,&json!({"FunctionName":validation::lambda_arn(required(config,"authorizerUri")?)?,"Payload":event}),None)
            .map_err(|_|invalid_response())?
    };
    let runtimes = runtimes.clone();
    let id = request.id.clone();
    let output = tokio::time::timeout(
        Duration::from_secs(10),
        tokio::spawn(async move { invocation.invoke(&runtimes, &id).await }),
    )
    .await
    .map_err(|_| invalid_response())?
    .map_err(|_| invalid_response())?
    .map_err(|error| {
        if serde_json::from_str::<Value>(&error.message)
            .ok()
            .is_some_and(|v| v["errorMessage"] == "Unauthorized")
        {
            unauthorized()
        } else {
            invalid_response()
        }
    })?;
    let value = &output["Payload"];
    let result = evaluate(value, config, &arn);
    // Denials are valid responses too; errors are never cached. Reevaluate cached
    // policies for every route instead of reusing a decision for a different ARN.
    if (result.is_ok()
        || result
            .as_ref()
            .is_err_and(|e| e.status == StatusCode::FORBIDDEN))
        && let Some(generation) = generation
    {
        let db = store.lock()?;
        db.execute("INSERT INTO apigateway_authorizer_cache(api,stage,key,document,expires) SELECT ?1,?2,?3,?4,?5 WHERE EXISTS(SELECT 1 FROM apigateway_authorizer_generations WHERE api=?1 AND stage=?2 AND generation=?6) ON CONFLICT(api,stage,key) DO UPDATE SET document=excluded.document,expires=excluded.expires", params![request.api,stage,key,value.to_string(),chrono::Utc::now().timestamp()+ttl,generation])?;
    }
    result
}

fn identities(request: &Request<'_>, config: &Value) -> Result<Vec<String>, Error> {
    let mut values = Vec::new();
    for source in config["identitySource"].as_array().into_iter().flatten() {
        let source = source.as_str().ok_or_else(invalid_response)?;
        let value = if let Some(name) = source.strip_prefix("$request.header.") {
            let headers = request.headers.get_all(name).iter().collect::<Vec<_>>();
            if headers.len() != 1 {
                return Err(unauthorized());
            }
            headers[0].to_str().map_err(|_| unauthorized())?.to_owned()
        } else if let Some(name) = source.strip_prefix("$request.querystring.") {
            let query =
                url::form_urlencoded::parse(request.uri.query().unwrap_or_default().as_bytes())
                    .filter(|(k, _)| k == name)
                    .map(|(_, v)| v.into_owned())
                    .collect::<Vec<_>>();
            if query.len() != 1 {
                return Err(unauthorized());
            }
            query.into_iter().next().expect("one value")
        } else if let Some(name) = source.strip_prefix("$stageVariables.") {
            request.stage["stageVariables"][name]
                .as_str()
                .unwrap_or_default()
                .to_owned()
        } else {
            match source {
                "$context.routeKey" => request.route["routeKey"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned(),
                "$context.httpMethod" => request.method.to_string(),
                "$context.path" => request.raw_path.into(),
                "$context.stage" => request.stage["stageName"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned(),
                "$context.identity.sourceIp" => request.peer.ip().to_string(),
                _ => return Err(invalid_response()),
            }
        };
        if value.trim().is_empty() {
            return Err(unauthorized());
        }
        values.push(value);
    }
    Ok(values)
}

fn evaluate(value: &Value, config: &Value, arn: &str) -> Result<Value, Error> {
    if !value.is_object() || value.to_string().len() > 1024 * 1024 {
        return Err(invalid_response());
    }
    let context = value.get("context").cloned().unwrap_or(json!({}));
    let fields = context.as_object().ok_or_else(invalid_response)?;
    if config["authorizerPayloadFormatVersion"] == "1.0"
        && (fields.contains_key("claims")
            || fields
                .values()
                .any(|v| !v.is_string() && !v.is_number() && !v.is_boolean()))
    {
        return Err(invalid_response());
    }
    if config["enableSimpleResponses"] == true && value.get("isAuthorized").is_some() {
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
    Ok(json!({"context":context,"principalId":principal}))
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
