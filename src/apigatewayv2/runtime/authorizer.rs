use super::*;
use sha2::{Digest, Sha256};

fn invalid_response() -> Error {
    failure(StatusCode::INTERNAL_SERVER_ERROR, "Internal Server Error")
}
fn unauthorized() -> Error {
    failure(StatusCode::UNAUTHORIZED, "Unauthorized")
}

pub(super) async fn authorize(
    store: &Store,
    #[cfg(feature = "lambda")] runtimes: &std::sync::Arc<crate::lambda::Runtimes>,
    request: &Request<'_>,
    config: &Value,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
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
    if event.to_string().len() > 6 * 1024 * 1024 {
        return Err(invalid_response());
    }
    let input = json!({"FunctionName":validation::lambda_arn(required(config,"authorizerUri")?)?,"Payload":event});
    let output = tokio::time::timeout(
        Duration::from_secs(10),
        lambda::invoke_function(store, #[cfg(feature = "lambda")] runtimes, request, &input,
            #[cfg(feature = "discovery")] services),
    ).await.map_err(|_| invalid_response())?.map_err(|error| {
        if error.status == StatusCode::NOT_IMPLEMENTED && error.code == "GatewayException" { error } else { invalid_response() }
    })?;
    if output.get("FunctionError").is_some() {
        return Err(if output["Payload"]["errorMessage"] == "Unauthorized" {
            unauthorized()
        } else {
            invalid_response()
        });
    }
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
    crate::gateway::authorizer_response(
        value,
        arn,
        config["enableSimpleResponses"] == true,
        config["authorizerPayloadFormatVersion"] == "1.0",
    )
}
