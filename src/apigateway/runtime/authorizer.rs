use super::*;
use sha2::{Digest, Sha256};
fn unauthorized() -> Error {
    failure(StatusCode::UNAUTHORIZED, "Unauthorized")
}
fn invalid_response() -> Error {
    failure(StatusCode::INTERNAL_SERVER_ERROR, "Internal Server Error")
}

pub(super) async fn authorize(
    store: &Store,
    #[cfg(feature = "lambda")] runtimes: &std::sync::Arc<crate::lambda::Runtimes>,
    request: &Request<'_>,
    config: &Value,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    let ttl = config["authorizerResultTtlInSeconds"]
        .as_i64()
        .unwrap_or(300);
    let token = config["type"] == "TOKEN";
    // REQUEST identity sources are mandatory only when caching is enabled.
    let identities = if ttl > 0 || token {
        identities(request, config)?
    } else {
        Vec::new()
    };
    if token
        && let Some(pattern) = config["identityValidationExpression"]
            .as_str()
            .filter(|v| !v.is_empty())
        && !authorizers::expression(pattern)?.is_match(&identities[0])
    {
        return Err(unauthorized());
    }
    let stage = required(request.stage, "stageName")?;
    let arn = format!(
        "arn:{}:execute-api:{}:{}:{}/{}/{}/{}",
        request.ctx.partition(),
        request.ctx.region,
        request.ctx.account,
        request.aid,
        stage,
        request.method,
        request.path.trim_start_matches('/')
    );
    let key = format!(
        "{:x}",
        Sha256::digest(json!([config, identities]).to_string().as_bytes())
    );
    let generation = if ttl > 0 {
        let db = store.lock()?;
        db.execute(
            "DELETE FROM rest_gateway_authorizer_cache WHERE expires<=?1",
            [chrono::Utc::now().timestamp()],
        )?;
        db.execute("INSERT OR IGNORE INTO rest_gateway_authorizer_generations(api,stage,generation) SELECT ?1,?2,?3 WHERE EXISTS(SELECT 1 FROM rest_gateway_resources WHERE api=?1 AND kind='stages' AND id=?2)",params![request.aid,stage,uuid::Uuid::new_v4().to_string()])?;
        let generation:Option<String>=db.query_row("SELECT generation FROM rest_gateway_authorizer_generations WHERE api=?1 AND stage=?2",params![request.aid,stage],|r|r.get(0)).optional()?;
        let cached:Option<String>=db.query_row("SELECT document FROM rest_gateway_authorizer_cache WHERE api=?1 AND stage=?2 AND key=?3",params![request.aid,stage,key],|r|r.get(0)).optional()?;
        if let Some(cached) = cached {
            return crate::gateway::authorizer_response(
                &serde_json::from_str(&cached)?,
                &arn,
                false,
                true,
            );
        }
        generation
    } else {
        None
    };
    let event = if token {
        json!({"type":"TOKEN","authorizationToken":identities[0],"methodArn":arn})
    } else {
        let mut value = event(request)?;
        value["type"] = json!("REQUEST");
        value["methodArn"] = json!(arn);
        value
    };
    if event.to_string().len() > 6 * 1024 * 1024 {
        return Err(invalid_response());
    }
    let mut uri = required(config, "authorizerUri")?.to_owned();
    for (key, value) in request.stage["variables"].as_object().into_iter().flatten() {
        uri = uri.replace(
            &format!("${{stageVariables.{key}}}"),
            value.as_str().unwrap_or_default(),
        );
    }
    let input = json!({"FunctionName":validation::lambda_arn(&uri)?,"Payload":event});
    let output = tokio::time::timeout(
        Duration::from_secs(29),
        lambda_backend::invoke(store, #[cfg(feature = "lambda")] runtimes, request, &request.ctx, &input,
            #[cfg(feature = "discovery")] services),
    ).await.map_err(|_| invalid_response())?.map_err(|_| invalid_response())?;
    if output.get("FunctionError").is_some() {
        return Err(if output["Payload"]["errorMessage"] == "Unauthorized" {
            unauthorized()
        } else {
            invalid_response()
        });
    }
    let value = &output["Payload"];
    let result = crate::gateway::authorizer_response(value, &arn, false, true);
    if (result.is_ok()
        || result
            .as_ref()
            .is_err_and(|e| e.status == StatusCode::FORBIDDEN))
        && let Some(generation) = generation
    {
        let db = store.lock()?;
        db.execute("INSERT INTO rest_gateway_authorizer_cache(api,stage,key,document,expires) SELECT ?1,?2,?3,?4,?5 WHERE EXISTS(SELECT 1 FROM rest_gateway_authorizer_generations WHERE api=?1 AND stage=?2 AND generation=?6) ON CONFLICT(api,stage,key) DO UPDATE SET document=excluded.document,expires=excluded.expires",params![request.aid,stage,key,value.to_string(),chrono::Utc::now().timestamp()+ttl,generation])?;
    }
    result
}
fn identities(request: &Request<'_>, config: &Value) -> Result<Vec<String>, Error> {
    let mut values = Vec::new();
    for source in authorizers::sources(config)? {
        let value = if let Some(name) = source.strip_prefix("method.request.header.") {
            let headers = request.headers.get_all(name).iter().collect::<Vec<_>>();
            if headers.len() != 1 {
                return Err(unauthorized());
            }
            headers[0].to_str().map_err(|_| unauthorized())?.to_owned()
        } else if let Some(name) = source.strip_prefix("method.request.querystring.") {
            let values =
                url::form_urlencoded::parse(request.uri.query().unwrap_or_default().as_bytes())
                    .filter(|(k, _)| k == name)
                    .map(|(_, v)| v.into_owned())
                    .collect::<Vec<_>>();
            if values.len() != 1 {
                return Err(unauthorized());
            }
            values[0].clone()
        } else if let Some(name) = source.strip_prefix("stageVariables.") {
            request.stage["variables"][name]
                .as_str()
                .unwrap_or_default()
                .to_owned()
        } else {
            match source {
                "context.httpMethod" => request.method.to_string(),
                "context.path" => format!(
                    "/{stage}{}",
                    request.path,
                    stage = request.stage["stageName"].as_str().unwrap_or_default()
                ),
                "context.resourcePath" => {
                    request.node["path"].as_str().unwrap_or_default().to_owned()
                }
                "context.stage" => request.stage["stageName"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned(),
                "context.identity.sourceIp" => request.peer.ip().to_string(),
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
