use super::*;
use std::{collections::BTreeSet, time::Duration};

pub(super) fn identity_sources(value: &Value) -> Result<(), Error> {
    let values = value
        .as_array()
        .filter(|v| v.len() <= 10)
        .ok_or_else(|| invalid("Invalid identity sources"))?;
    for source in values {
        let source = source
            .as_str()
            .ok_or_else(|| invalid("Invalid identity source"))?;
        if let Some(header) = source.strip_prefix("$request.header.") {
            axum::http::HeaderName::from_bytes(header.as_bytes())
                .map_err(|_| invalid("Invalid identity header"))?;
        } else if let Some(query) = source.strip_prefix("$request.querystring.") {
            if query.is_empty()
                || query.len() > 256
                || query
                    .chars()
                    .any(|v| v.is_whitespace() || "?&=#".contains(v))
            {
                return Err(invalid("Invalid identity query parameter"));
            }
        } else if let Some(name) = source.strip_prefix("$stageVariables.") {
            if name.is_empty() || !name.bytes().all(|v| v.is_ascii_alphanumeric() || v == b'_') {
                return Err(invalid("Invalid identity stage variable"));
            }
        } else if ![
            "$context.routeKey",
            "$context.httpMethod",
            "$context.path",
            "$context.stage",
            "$context.identity.sourceIp",
        ]
        .contains(&source)
        {
            return Err(invalid("Unsupported identity source"));
        }
    }
    Ok(())
}
pub(super) fn configuration(value: &Value) -> Result<(), Error> {
    required(value, "name")?;
    match required(value, "authorizerType")? {
        "JWT" => {
            identity_sources(&value["identitySource"])?;
            let sources = value["identitySource"].as_array().expect("validated array");
            if sources.len() != 1
                || !sources[0]
                    .as_str()
                    .expect("source")
                    .starts_with("$request.")
            {
                return Err(invalid(
                    "JWT authorizers require one header or query identity source",
                ));
            }
            jwt_configuration(&value["jwtConfiguration"])?;
            required(&value["jwtConfiguration"], "issuer")?;
            if value["jwtConfiguration"].get("audience").is_none() {
                return Err(invalid("JWT audience is required"));
            }
            if [
                "authorizerUri",
                "authorizerPayloadFormatVersion",
                "authorizerResultTtlInSeconds",
                "enableSimpleResponses",
            ]
            .iter()
            .any(|k| value.get(k).is_some())
            {
                return Err(invalid("Lambda authorizer fields require REQUEST type"));
            }
        }
        "REQUEST" => {
            validation::lambda_arn(required(value, "authorizerUri")?)?;
            let version = required(value, "authorizerPayloadFormatVersion")?;
            if value["enableSimpleResponses"] == true && version != "2.0" {
                return Err(invalid(
                    "Simple authorizer responses require payload format 2.0",
                ));
            }
            if value.get("jwtConfiguration").is_some() {
                return Err(invalid("JWT configuration requires JWT type"));
            }
        }
        _ => return Err(Error::unsupported("Authorizer type")),
    }
    Ok(())
}
pub(super) fn jwt_configuration(value: &Value) -> Result<(), Error> {
    for (key, value) in value
        .as_object()
        .ok_or_else(|| invalid("Invalid jwtConfiguration"))?
    {
        match key.as_str() {
            "issuer" => {
                let uri = endpoint(
                    value
                        .as_str()
                        .ok_or_else(|| invalid("Invalid JWT issuer"))?,
                )?;
                if uri.query().is_some() {
                    return Err(invalid("JWT issuer must not contain a query"));
                }
            }
            "audience" => {
                if value.as_array().is_none_or(|v| {
                    v.is_empty()
                        || v.len() > 50
                        || v.iter()
                            .any(|v| v.as_str().is_none_or(|v| v.is_empty() || v.len() > 512))
                }) {
                    return Err(invalid("Invalid JWT audience"));
                }
            }
            _ => return Err(invalid("Invalid JWT configuration field")),
        }
    }
    Ok(())
}
fn endpoint(raw: &str) -> Result<url::Url, Error> {
    let uri = url::Url::parse(raw).map_err(|_| invalid("Invalid JWT endpoint"))?;
    if !matches!(uri.scheme(), "http" | "https")
        || uri.host_str().is_none()
        || !uri.username().is_empty()
        || uri.password().is_some()
        || uri.fragment().is_some()
    {
        return Err(invalid("Invalid JWT endpoint"));
    }
    Ok(uri)
}
fn unauthorized() -> Error {
    let mut e = Error::new("UnauthorizedException", "Unauthorized");
    e.status = StatusCode::UNAUTHORIZED;
    e
}
fn forbidden() -> Error {
    let mut e = Error::new("ForbiddenException", "Forbidden");
    e.status = StatusCode::FORBIDDEN;
    e
}

pub(super) async fn authorize(
    store: &Store,
    authorizer: &Value,
    route: &Value,
    headers: &HeaderMap,
    uri: &Uri,
) -> Result<Value, Error> {
    let source = authorizer["identitySource"][0]
        .as_str()
        .ok_or_else(unauthorized)?;
    let token = if let Some(name) = source.strip_prefix("$request.header.") {
        let values = headers.get_all(name).iter().collect::<Vec<_>>();
        if values.len() != 1 {
            return Err(unauthorized());
        }
        values[0].to_str().map_err(|_| unauthorized())?.to_owned()
    } else if let Some(name) = source.strip_prefix("$request.querystring.") {
        let values = url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
            .filter(|(key, _)| key == name)
            .map(|(_, v)| v.into_owned())
            .collect::<Vec<_>>();
        if values.len() != 1 {
            return Err(unauthorized());
        }
        values.into_iter().next().expect("one token")
    } else {
        return Err(unauthorized());
    };
    let token = token.trim();
    let token = token
        .split_once(' ')
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("Bearer"))
        .map(|(_, token)| token.trim())
        .unwrap_or(token);
    if token.len() > 16 * 1024 {
        return Err(unauthorized());
    }
    let parts = token.split('.').collect::<Vec<_>>();
    if parts.len() != 3 {
        return Err(unauthorized());
    }
    let header: Value = serde_json::from_slice(
        &URL_SAFE_NO_PAD
            .decode(parts[0])
            .map_err(|_| unauthorized())?,
    )
    .map_err(|_| unauthorized())?;
    let claims: Value = serde_json::from_slice(
        &URL_SAFE_NO_PAD
            .decode(parts[1])
            .map_err(|_| unauthorized())?,
    )
    .map_err(|_| unauthorized())?;
    if !claims.is_object()
        || !header.is_object()
        || header
            .get("crit")
            .is_some_and(|v| v.as_array().is_none_or(|v| !v.is_empty()))
    {
        return Err(unauthorized());
    }
    let algorithm = match header["alg"].as_str() {
        Some("RS256") => &ring::signature::RSA_PKCS1_2048_8192_SHA256,
        Some("RS384") => &ring::signature::RSA_PKCS1_2048_8192_SHA384,
        Some("RS512") => &ring::signature::RSA_PKCS1_2048_8192_SHA512,
        _ => return Err(unauthorized()),
    };
    let kid = header["kid"]
        .as_str()
        .filter(|v| !v.is_empty() && v.len() <= 256)
        .ok_or_else(unauthorized)?;
    let issuer = required(&authorizer["jwtConfiguration"], "issuer")?;
    if claims["iss"] != issuer {
        return Err(unauthorized());
    }
    let now = chrono::Utc::now().timestamp_millis() as f64 / 1000.0;
    if claims["exp"].as_f64().is_none_or(|v| v <= now) {
        return Err(unauthorized());
    }
    for field in ["nbf", "iat"] {
        if claims
            .get(field)
            .is_some_and(|v| v.as_f64().is_none_or(|v| v > now))
        {
            return Err(unauthorized());
        }
    }
    let audiences = &authorizer["jwtConfiguration"]["audience"];
    let matches = |v: &str| {
        audiences
            .as_array()
            .is_some_and(|values| values.iter().any(|value| value == v))
    };
    let audience = match claims.get("aud") {
        Some(Value::String(v)) => matches(v),
        Some(Value::Array(values)) => {
            values.iter().all(Value::is_string)
                && values.iter().filter_map(Value::as_str).any(matches)
        }
        None => claims["client_id"].as_str().is_some_and(matches),
        _ => false,
    };
    if !audience {
        return Err(unauthorized());
    }
    let signature = URL_SAFE_NO_PAD
        .decode(parts[2])
        .map_err(|_| unauthorized())?;
    let keys = keys(store, issuer).await.map_err(|error| {
        tracing::warn!(code=%error.code,"JWT public key retrieval failed");
        unauthorized()
    })?;
    let message = format!("{}.{}", parts[0], parts[1]);
    let verified = keys["keys"].as_array().is_some_and(|keys| {
        keys.iter().any(|key| {
            if key["kid"] != kid
                || key["kty"] != "RSA"
                || key.get("alg").is_some_and(|v| v != &header["alg"])
                || key.get("use").is_some_and(|v| v != "sig")
                || key.get("key_ops").is_some_and(|v| {
                    v.as_array()
                        .is_none_or(|v| !v.iter().any(|v| v == "verify"))
                })
            {
                return false;
            }
            let Some(n) = key["n"]
                .as_str()
                .and_then(|v| URL_SAFE_NO_PAD.decode(v).ok())
            else {
                return false;
            };
            let Some(e) = key["e"]
                .as_str()
                .and_then(|v| URL_SAFE_NO_PAD.decode(v).ok())
            else {
                return false;
            };
            ring::signature::RsaPublicKeyComponents { n: &n, e: &e }
                .verify(algorithm, message.as_bytes(), &signature)
                .is_ok()
        })
    });
    if !verified {
        return Err(unauthorized());
    }
    let mut scopes = BTreeSet::new();
    for field in ["scope", "scp"] {
        match &claims[field] {
            Value::String(value) => scopes.extend(value.split_whitespace().map(str::to_owned)),
            Value::Array(values) => {
                scopes.extend(values.iter().filter_map(Value::as_str).map(str::to_owned))
            }
            _ => {}
        }
    }
    if route["authorizationScopes"].as_array().is_some_and(|v| {
        !v.is_empty()
            && !v
                .iter()
                .filter_map(Value::as_str)
                .any(|v| scopes.contains(v))
    }) {
        return Err(forbidden());
    }
    let claims = claims
        .as_object()
        .expect("claims")
        .iter()
        .map(|(key, value)| {
            (
                key.clone(),
                json!(
                    value
                        .as_str()
                        .map(str::to_owned)
                        .unwrap_or_else(|| value.to_string())
                ),
            )
        })
        .collect::<serde_json::Map<_, _>>();
    Ok(json!({"claims":claims,"scopes":scopes}))
}
async fn keys(store: &Store, issuer: &str) -> Result<Value, Error> {
    if let Some(keys) = crate::cognito_catalog::keys(store, issuer)? {
        return Ok(keys);
    }
    let now = chrono::Utc::now().timestamp();
    let cached: Option<String> = store
        .lock()?
        .query_row(
            "SELECT document FROM apigateway_jwks WHERE issuer=?1 AND expires>?2",
            params![issuer, now],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(cached) = cached {
        return Ok(serde_json::from_str(&cached)?);
    }
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()
        .map_err(|_| unauthorized())?;
    let discovery = fetch(
        &client,
        &format!(
            "{}/.well-known/openid-configuration",
            issuer.trim_end_matches('/')
        ),
    )
    .await?;
    if discovery["issuer"] != issuer {
        return Err(unauthorized());
    }
    let keys = fetch(&client, required(&discovery, "jwks_uri")?).await?;
    if keys["keys"]
        .as_array()
        .is_none_or(|v| v.is_empty() || v.len() > 100)
    {
        return Err(unauthorized());
    }
    let db = store.lock()?;
    db.execute("DELETE FROM apigateway_jwks WHERE expires<=?1", [now])?;
    db.execute("INSERT INTO apigateway_jwks(issuer,document,expires) VALUES(?1,?2,?3) ON CONFLICT(issuer) DO UPDATE SET document=excluded.document,expires=excluded.expires",params![issuer,keys.to_string(),now+7200])?;
    Ok(keys)
}
async fn fetch(client: &reqwest::Client, raw: &str) -> Result<Value, Error> {
    let mut response = client
        .get(endpoint(raw)?)
        .send()
        .await
        .map_err(|_| unauthorized())?;
    if !response.status().is_success() {
        return Err(unauthorized());
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| unauthorized())? {
        if body.len() + chunk.len() > 1024 * 1024 {
            return Err(unauthorized());
        }
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&body).map_err(|_| unauthorized())
}
