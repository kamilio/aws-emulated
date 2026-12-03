use super::*;
use crate::gateway::jwt::{Jwt, fetch};
fn unauthorized() -> Error {
    failure(StatusCode::UNAUTHORIZED, "Unauthorized")
}

pub(super) async fn authorize(
    store: &Store,
    request: &Request<'_>,
    config: &Value,
    method: &Value,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    let source = required(config, "identitySource")?
        .strip_prefix("method.request.header.")
        .ok_or_else(unauthorized)?;
    let headers = request.headers.get_all(source).iter().collect::<Vec<_>>();
    if headers.len() != 1 {
        return Err(unauthorized());
    }
    let jwt = Jwt::parse(headers[0].to_str().map_err(|_| unauthorized())?)?;
    let issuer = jwt.claims["iss"].as_str().ok_or_else(unauthorized)?;
    if !matches!(jwt.claims["token_use"].as_str(), Some("id" | "access")) {
        return Err(unauthorized());
    }
    let mut accepted = None;
    for provider in config["providerARNs"].as_array().into_iter().flatten() {
        let mut arn = provider.as_str().ok_or_else(unauthorized)?.to_owned();
        for (key, value) in request.stage["variables"].as_object().into_iter().flatten() {
            arn = arn.replace(
                &format!("${{stageVariables.{key}}}"),
                value.as_str().unwrap_or_default(),
            );
        }
        let (region, account, pool) = authorizers::pool(&arn).map_err(|_| unauthorized())?;
        if crate::cognito_catalog::issuer(region, pool) != issuer {
            continue;
        }
        // Bind native verification on its first use. Without discovery or a
        // saved binding, retain the existing local/public-issuer lookup.
        let remote = {
            let db = store.lock()?;
            let bound: bool = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM rest_gateway_backends WHERE api=?1 AND service='cognito-idp')",
                [request.aid], |r| r.get(0),
            )?;
            #[cfg(feature = "discovery")]
            let discovered = services.is_some();
            #[cfg(not(feature = "discovery"))]
            let discovered = false;
            if bound || discovered {
                !local_backend(&db, request.aid, "cognito-idp")?
            } else {
                false
            }
        };
        if remote {
            #[cfg(feature = "discovery")]
            {
                let mut context = request.ctx.clone();
                context.region = region.into();
                context.account = account.into();
                let keys = services
                    .ok_or_else(unauthorized)?
                    .json(
                        &context,
                        "cognito-idp",
                        "AwsEmulatedCognito.GetSigningKeys",
                        &json!({"Issuer":issuer,"UserPoolArn":arn}),
                    )
                    .await
                    .map_err(|_| unauthorized())?;
                if keys.is_null() {
                    continue;
                }
                // Older owners return unscoped keys and ignore UserPoolArn.
                // Require their explicit scope acknowledgement before trusting them.
                if keys["UserPoolArn"] != arn {
                    return Err(unauthorized());
                }
                accepted = Some(keys);
            }
            #[cfg(not(feature = "discovery"))]
            return Err(unauthorized());
        } else {
            // The issuer URL alone omits the account, so match the known owner.
            {
                let db = store.lock()?;
                let exists:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='cognito_resources')",[],|r|r.get(0))?;
                if exists {
                    let owner:Option<String>=db.query_row("SELECT account FROM cognito_resources WHERE kind='pool' AND region=?1 AND id=?2",params![region,pool],|r|r.get(0)).optional()?;
                    if owner.is_some_and(|v| v != account) {
                        continue;
                    }
                }
            }
            accepted = Some(keys(store, issuer).await.map_err(|_| unauthorized())?);
        }
        break;
    }
    let keys = accepted.ok_or_else(unauthorized)?;
    jwt.verify(&keys, &["RS256"])?;
    if let Some(pattern) = config["identityValidationExpression"]
        .as_str()
        .filter(|v| !v.is_empty())
    {
        // AWS documents aud-only validation. Access-token client_id is not a substitute.
        let audience = jwt.claims["aud"].as_str().ok_or_else(unauthorized)?;
        if !authorizers::expression(pattern)?.is_match(audience) {
            return Err(unauthorized());
        }
    }
    let scopes = jwt.claims["scope"]
        .as_str()
        .unwrap_or_default()
        .split_whitespace()
        .collect::<Vec<_>>();
    if method["authorizationScopes"].as_array().is_some_and(|v| {
        !v.is_empty()
            && !v
                .iter()
                .filter_map(Value::as_str)
                .any(|v| scopes.contains(&v))
    }) {
        return Err(unauthorized());
    }
    let claims = jwt
        .claims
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
    Ok(json!({"context":{"claims":claims}}))
}
async fn keys(store: &Store, issuer: &str) -> Result<Value, Error> {
    if let Some(keys) = crate::cognito_catalog::keys(store, issuer)? {
        return Ok(keys);
    }
    let now = chrono::Utc::now().timestamp();
    let cached: Option<String> = store
        .lock()?
        .query_row(
            "SELECT document FROM rest_gateway_jwks WHERE issuer=?1 AND expires>?2",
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
    let keys = fetch(&client, &format!("{issuer}/.well-known/jwks.json")).await?;
    if keys["keys"]
        .as_array()
        .is_none_or(|v| v.is_empty() || v.len() > 100)
    {
        return Err(unauthorized());
    }
    let db = store.lock()?;
    db.execute("DELETE FROM rest_gateway_jwks WHERE expires<=?1", [now])?;
    db.execute("INSERT INTO rest_gateway_jwks(issuer,document,expires) VALUES(?1,?2,?3) ON CONFLICT(issuer) DO UPDATE SET document=excluded.document,expires=excluded.expires",params![issuer,keys.to_string(),now+7200])?;
    Ok(keys)
}
