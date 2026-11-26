use super::*;
use axum::{
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use base64::{Engine, engine::general_purpose::STANDARD};

pub(super) fn validate_client(
    db: &Connection,
    ctx: &Context,
    pool: &str,
    client: &Value,
) -> Result<(), Error> {
    let mut flows = Vec::new();
    if let Some(values) = client.get("AllowedOAuthFlows") {
        for flow in values
            .as_array()
            .ok_or_else(|| invalid("AllowedOAuthFlows must be an array"))?
        {
            if !matches!(
                flow.as_str(),
                Some("code" | "implicit" | "client_credentials")
            ) || flows.contains(flow)
            {
                return Err(Error::new(
                    "InvalidOAuthFlowException",
                    "Invalid or duplicate OAuth flow",
                ));
            }
            flows.push(flow.clone());
        }
    }
    let machine = flows.contains(&json!("client_credentials"));
    if machine && (flows.len() != 1 || !client["ClientSecret"].is_string()) {
        return Err(Error::new(
            "InvalidOAuthFlowException",
            "Client credentials requires a confidential client and cannot be combined with other flows",
        ));
    }
    if client["AllowedOAuthFlowsUserPoolClient"] == true {
        if flows.is_empty() {
            return Err(invalid("At least one OAuth flow is required"));
        }
        if (flows.contains(&json!("code")) || flows.contains(&json!("implicit")))
            && client["CallbackURLs"].as_array().is_none_or(Vec::is_empty)
        {
            return Err(invalid(
                "Authorization-code and implicit clients require a callback URL",
            ));
        }
    }
    if let Some(values) = client.get("AllowedOAuthScopes") {
        let valid = resource_servers::scopes(db, ctx, pool)?;
        let values = values
            .as_array()
            .filter(|v| v.len() <= 50)
            .ok_or_else(|| invalid("AllowedOAuthScopes must contain at most 50 scopes"))?;
        let mut seen = std::collections::BTreeSet::new();
        for value in values {
            let name = value
                .as_str()
                .filter(|s| resource_servers::scope_token(s))
                .ok_or_else(|| invalid("Invalid OAuth scope"))?;
            let builtin = built_in_scope(name);
            if !seen.insert(name) || machine && builtin {
                return Err(invalid(
                    "Client credentials accepts only distinct custom resource scopes",
                ));
            }
            if !builtin && !valid.contains(name) {
                return Err(Error::new(
                    "ScopeDoesNotExistException",
                    "OAuth scope does not exist in this user pool",
                ));
            }
        }
    }
    Ok(())
}
pub(super) fn error(code: &str, message: impl Into<String>) -> Error {
    let mut error = Error::new(code, message);
    if code == "invalid_client" {
        error.status = StatusCode::UNAUTHORIZED;
    }
    error
}
pub(super) fn parameters(body: &[u8]) -> Result<Value, Error> {
    let mut values = serde_json::Map::new();
    for (key, value) in url::form_urlencoded::parse(body) {
        if values.insert(key.into_owned(), json!(value)).is_some() {
            return Err(error("invalid_request", "Duplicate form parameter"));
        }
    }
    Ok(Value::Object(values))
}
fn form(body: &[u8], headers: &HeaderMap) -> Result<Value, Error> {
    if !headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| {
            v.split(';').next().is_some_and(|v| {
                v.trim()
                    .eq_ignore_ascii_case("application/x-www-form-urlencoded")
            })
        })
    {
        return Err(error(
            "invalid_request",
            "Use application/x-www-form-urlencoded",
        ));
    }
    let mut values = parameters(body)?.as_object().expect("parameters").clone();
    if headers.get_all("authorization").iter().count() > 1 {
        return Err(error("invalid_request", "Multiple Authorization headers"));
    }
    if let Some(header) = headers.get("authorization") {
        let header = header
            .to_str()
            .map_err(|_| error("invalid_client", "Invalid authorization"))?;
        let (_, credentials) = header
            .split_once(' ')
            .filter(|(s, _)| s.eq_ignore_ascii_case("Basic"))
            .ok_or_else(|| error("invalid_client", "Use HTTP Basic authentication"))?;
        if values.contains_key("client_secret") {
            return Err(error(
                "invalid_request",
                "Use only one client authentication method",
            ));
        }
        let decoded = STANDARD
            .decode(credentials)
            .ok()
            .and_then(|v| String::from_utf8(v).ok())
            .ok_or_else(|| error("invalid_client", "Invalid Basic credentials"))?;
        let (id, secret) = decoded
            .split_once(':')
            .ok_or_else(|| error("invalid_client", "Invalid Basic credentials"))?;
        let component = |value: &str| -> Result<String, Error> {
            let encoded = format!("value={value}");
            let entries = url::form_urlencoded::parse(encoded.as_bytes()).collect::<Vec<_>>();
            if entries.len() != 1 {
                return Err(error("invalid_client", "Invalid encoded Basic credentials"));
            }
            Ok(entries[0].1.to_string())
        };
        let id = component(id)?;
        if values
            .get("client_id")
            .is_some_and(|value| value != &json!(id))
        {
            return Err(error("invalid_request", "Conflicting client IDs"));
        }
        values.insert("client_id".into(), json!(id));
        values.insert("client_secret".into(), json!(component(secret)?));
    }
    Ok(Value::Object(values))
}
pub(super) fn built_in_scope(name: &str) -> bool {
    matches!(
        name,
        "openid" | "email" | "phone" | "profile" | "aws.cognito.signin.user.admin"
    )
}
pub(super) fn allowed_scopes(
    db: &Connection,
    ctx: &Context,
    client: &Value,
) -> Result<std::collections::BTreeSet<String>, Error> {
    let custom = resource_servers::scopes(db, ctx, required(client, "UserPoolId")?)?;
    Ok(client["AllowedOAuthScopes"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .filter(|scope| built_in_scope(scope) || custom.contains(*scope))
        .map(str::to_owned)
        .collect())
}
fn issue(db: &Connection, input: &Value, requested_pool: Option<&str>) -> Result<Value, Error> {
    let parameter = |name| {
        required(input, name).map_err(|_| error("invalid_request", format!("{name} is required")))
    };
    let grant = parameter("grant_type")?;
    if !matches!(
        grant,
        "client_credentials" | "authorization_code" | "refresh_token"
    ) {
        return Err(error(
            "unsupported_grant_type",
            "Unsupported OAuth grant type",
        ));
    }
    let id = parameter("client_id")?;
    let caller = Context {
        account: String::new(),
        region: String::new(),
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    let (ctx, client) = public_resource(db, &caller, "client", id).map_err(|e| {
        if e.code == "ResourceNotFoundException" {
            error("invalid_client", "Invalid client credentials")
        } else {
            e
        }
    })?;
    let pool = required(&client, "UserPoolId")?;
    if requested_pool.is_some_and(|requested| requested != pool) {
        return Err(error("invalid_client", "Invalid client credentials"));
    }
    if let Some(expected) = client["ClientSecret"].as_str() {
        let supplied = input["client_secret"]
            .as_str()
            .ok_or_else(|| error("invalid_client", "Client secret is required"))?;
        let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, b"aws-emulated OAuth client proof");
        let proof = ring::hmac::sign(&key, expected.as_bytes());
        ring::hmac::verify(&key, supplied.as_bytes(), proof.as_ref())
            .map_err(|_| error("invalid_client", "Invalid client credentials"))?;
    } else if grant == "client_credentials" || input.get("client_secret").is_some() {
        return Err(error("invalid_client", "Invalid client credentials"));
    }
    if grant == "authorization_code" {
        return redeem(db, &ctx, &client, input);
    }
    if grant == "refresh_token" {
        let (user_id, document) = auth::session(
            db,
            &crypto::digest(parameter("refresh_token")?),
            "refresh",
            pool,
            id,
        )?
        .ok_or_else(|| error("invalid_grant", "Invalid or expired refresh token"))?;
        let user = load(db, &ctx, "user", &user_id).map_err(|e| {
            if e.code == "ResourceNotFoundException" {
                error("invalid_grant", "Invalid refresh token")
            } else {
                e
            }
        })?;
        if user["Enabled"] != true {
            return Err(error("invalid_grant", "User is disabled"));
        }
        let pool = load(db, &ctx, "pool", pool)?;
        let response = auth::tokens(
            db,
            &ctx,
            &pool,
            &client,
            &user_id,
            &user,
            Some(&document),
            None,
        )
        .map_err(|e| {
            if e.code == "NotAuthorizedException" {
                error("invalid_grant", e.message)
            } else {
                e
            }
        })?;
        return Ok(token_fields(&response));
    }
    if client["AllowedOAuthFlowsUserPoolClient"] != true
        || !client["AllowedOAuthFlows"]
            .as_array()
            .is_some_and(|flows| flows.contains(&json!("client_credentials")))
    {
        return Err(error(
            "unauthorized_client",
            "Client credentials is not enabled for this client",
        ));
    }
    let allowed = client["AllowedOAuthScopes"]
        .as_array()
        .ok_or_else(|| error("invalid_scope", "Client has no allowed scopes"))?;
    let requested = input["scope"].as_str().unwrap_or_default();
    let scopes = if requested.trim().is_empty() {
        allowed.iter().filter_map(Value::as_str).collect::<Vec<_>>()
    } else {
        requested.split_ascii_whitespace().collect::<Vec<_>>()
    };
    if scopes.is_empty() {
        return Err(error(
            "invalid_scope",
            "At least one custom scope is required",
        ));
    }
    let valid = resource_servers::scopes(db, &ctx, pool)?;
    let mut effective = Vec::new();
    for scope in scopes {
        if !allowed.contains(&json!(scope)) || !valid.contains(scope) {
            return Err(error(
                "invalid_scope",
                "Scope is not available to this client",
            ));
        }
        if !effective.contains(&scope) {
            effective.push(scope);
        }
    }
    let now = chrono::Utc::now().timestamp();
    let lifetime = auth::duration(&client, "AccessToken");
    let claims = json!({"sub":id,"client_id":id,"iss":crate::cognito_catalog::issuer(&ctx.region,pool),"token_use":"access","scope":effective.join(" "),"auth_time":now,"iat":now,"exp":now+lifetime,"jti":uuid::Uuid::new_v4().to_string(),"version":2});
    let key = crypto::key(db, &ctx, pool, "access")?;
    Ok(
        json!({"access_token":crypto::sign(&key,&claims)?,"token_type":"Bearer","expires_in":lifetime}),
    )
}

fn token_fields(response: &Value) -> Value {
    let auth = &response["AuthenticationResult"];
    let mut token = json!({"access_token":auth["AccessToken"],"token_type":auth["TokenType"],"expires_in":auth["ExpiresIn"]});
    if let Some(value) = auth.get("IdToken") {
        token["id_token"] = value.clone();
    }
    if let Some(value) = auth.get("RefreshToken") {
        token["refresh_token"] = value.clone();
    }
    token
}
fn redeem(db: &Connection, ctx: &Context, client: &Value, input: &Value) -> Result<Value, Error> {
    let id = required(client, "ClientId")?;
    let pool_id = required(client, "UserPoolId")?;
    if client["AllowedOAuthFlowsUserPoolClient"] != true
        || !client["AllowedOAuthFlows"]
            .as_array()
            .is_some_and(|flows| flows.contains(&json!("code")))
    {
        return Err(error(
            "unauthorized_client",
            "Authorization code flow is not enabled",
        ));
    }
    let code = crypto::digest(
        required(input, "code").map_err(|_| error("invalid_request", "code is required"))?,
    );
    let (user_id, mut document) = auth::session(db, &code, "oauth-code", pool_id, id)?
        .ok_or_else(|| error("invalid_grant", "Invalid or expired authorization code"))?;
    if document["redirectUri"] != input["redirect_uri"]
        || !client["CallbackURLs"]
            .as_array()
            .is_some_and(|urls| urls.contains(&document["redirectUri"]))
    {
        return Err(error("invalid_grant", "Redirect URI does not match"));
    }
    if let Some(challenge) = document["codeChallenge"].as_str() {
        let verifier = input["code_verifier"]
            .as_str()
            .filter(|v| {
                (43..=128).contains(&v.len())
                    && v.bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"-._~".contains(&b))
            })
            .ok_or_else(|| error("invalid_grant", "Invalid PKCE verifier"))?;
        if crypto::digest(verifier) != challenge {
            return Err(error("invalid_grant", "Invalid PKCE verifier"));
        }
    }
    let user = load(db, ctx, "user", &user_id).map_err(|e| {
        if e.code == "ResourceNotFoundException" {
            error("invalid_grant", "User no longer exists")
        } else {
            e
        }
    })?;
    if user["Enabled"] != true || user["UserStatus"] != "CONFIRMED" {
        return Err(error("invalid_grant", "User cannot sign in"));
    }
    let allowed = allowed_scopes(db, ctx, client)?;
    document["oauthScopes"]
        .as_array_mut()
        .ok_or_else(|| Error::internal("Invalid saved authorization scopes"))?
        .retain(|scope| scope.as_str().is_some_and(|scope| allowed.contains(scope)));
    db.execute("DELETE FROM cognito_sessions WHERE token=?1", [code])?;
    let pool = load(db, ctx, "pool", pool_id)?;
    let response = auth::tokens(
        db,
        ctx,
        &pool,
        client,
        &user_id,
        &user,
        None,
        Some(&document),
    )?;
    Ok(token_fields(&response))
}
pub(super) async fn token(
    store: std::sync::Arc<Store>,
    pool: Option<String>,
    headers: &HeaderMap,
    body: &[u8],
) -> Response {
    let parsed = form(body, headers);
    let result = match parsed {
        Ok(input) => tokio::task::spawn_blocking(move || {
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            tx.execute("DELETE FROM cognito_sessions WHERE expires<=?1", [now()])?;
            let value = issue(&tx, &input, pool.as_deref())?;
            tx.commit()?;
            Ok(value)
        })
        .await
        .map_err(|_| Error::internal("OAuth token worker failed"))
        .and_then(|value| value),
        Err(error) => Err(error),
    };
    let mut response = match result {
        Ok(value) => axum::Json(value).into_response(),
        Err(error) => {
            let code = if error.status.is_server_error() {
                "server_error"
            } else {
                error.code.as_str()
            };
            let mut response = (
                error.status,
                axum::Json(json!({"error":code,"error_description":error.message})),
            )
                .into_response();
            if error.status == StatusCode::UNAUTHORIZED {
                response.headers_mut().insert(
                    "www-authenticate",
                    "Basic realm=\"cognito\"".parse().expect("header"),
                );
            }
            response
        }
    };
    response
        .headers_mut()
        .insert("access-control-allow-origin", "*".parse().expect("header"));
    response
        .headers_mut()
        .insert("cache-control", "no-store".parse().expect("header"));
    response
        .headers_mut()
        .insert("pragma", "no-cache".parse().expect("header"));
    response
}
