use super::*;
use crate::gateway::jwt::{Jwt, fetch};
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
    ctx: &Context,
    authorizer: &Value,
    route: &Value,
    headers: &HeaderMap,
    uri: &Uri,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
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
    let jwt = Jwt::parse(&token)?;
    let claims = &jwt.claims;
    let issuer = required(&authorizer["jwtConfiguration"], "issuer")?;
    if claims["iss"] != issuer {
        return Err(unauthorized());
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
    let keys = keys(
        store,
        ctx,
        issuer,
        #[cfg(feature = "discovery")]
        services,
    )
    .await
    .map_err(|error| {
        tracing::warn!(code=%error.code,"JWT public key retrieval failed");
        unauthorized()
    })?;
    jwt.verify(&keys, &["RS256", "RS384", "RS512"])?;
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
async fn keys(
    store: &Store,
    ctx: &Context,
    issuer: &str,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    #[cfg(not(feature = "discovery"))]
    let _ = ctx;
    if crate::cognito_catalog::native_issuer(issuer) {
        let remote = {
            let db = store.lock()?;
            let bound: Option<bool> = db
                .query_row(
                    "SELECT remote FROM apigateway_cognito_backends WHERE issuer=?1",
                    [issuer],
                    |r| r.get(0),
                )
                .optional()?;
            #[cfg(feature = "discovery")]
            let discovered = services.is_some();
            #[cfg(not(feature = "discovery"))]
            let discovered = false;
            if bound.is_some() || !discovered {
                bound
            } else {
                let local: bool = db.query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name IN ('cognito_issuers','cognito_resources'))",
                    [], |r| r.get(0),
                )?;
                db.execute(
                    "INSERT INTO apigateway_cognito_backends(issuer,remote) VALUES(?1,?2)",
                    params![issuer, !local],
                )?;
                Some(!local)
            }
        };
        match remote {
            Some(true) => {
                #[cfg(feature = "discovery")]
                {
                    // A JWT issuer is public and account-independent. Never fall
                    // back to AWS or cached keys after binding a native owner.
                    let keys = services
                        .ok_or_else(unauthorized)?
                        .json(
                            ctx,
                            "cognito-idp",
                            "AwsEmulatedCognito.GetSigningKeys",
                            &json!({"Issuer":issuer}),
                        )
                        .await?;
                    if keys.is_null() {
                        return Err(unauthorized());
                    }
                    return Ok(keys);
                }
                #[cfg(not(feature = "discovery"))]
                return Err(unauthorized());
            }
            Some(false) => {
                return crate::cognito_catalog::keys(store, issuer)?.ok_or_else(unauthorized);
            }
            None => {}
        }
    }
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
