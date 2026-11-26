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
            let builtin = matches!(
                name,
                "openid" | "email" | "phone" | "profile" | "aws.cognito.signin.user.admin"
            );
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
fn error(code: &str, message: impl Into<String>) -> Error {
    let mut error = Error::new(code, message);
    if code == "invalid_client" {
        error.status = StatusCode::UNAUTHORIZED;
    }
    error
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
    let mut values = serde_json::Map::new();
    for (key, value) in url::form_urlencoded::parse(body) {
        if values.insert(key.into_owned(), json!(value)).is_some() {
            return Err(error("invalid_request", "Duplicate form parameter"));
        }
    }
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
fn issue(db: &Connection, input: &Value, requested_pool: Option<&str>) -> Result<Value, Error> {
    let parameter = |name| {
        required(input, name).map_err(|_| error("invalid_request", format!("{name} is required")))
    };
    let grant = parameter("grant_type")?;
    if grant != "client_credentials" {
        return Err(error(
            "unsupported_grant_type",
            "This endpoint currently supports client_credentials",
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
    let expected = client["ClientSecret"]
        .as_str()
        .ok_or_else(|| error("invalid_client", "A confidential client is required"))?;
    let supplied = input["client_secret"]
        .as_str()
        .ok_or_else(|| error("invalid_client", "Client secret is required"))?;
    let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, b"aws-emulated OAuth client proof");
    let proof = ring::hmac::sign(&key, expected.as_bytes());
    ring::hmac::verify(&key, supplied.as_bytes(), proof.as_ref())
        .map_err(|_| error("invalid_client", "Invalid client credentials"))?;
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
        .insert("cache-control", "no-store".parse().expect("header"));
    response
        .headers_mut()
        .insert("pragma", "no-cache".parse().expect("header"));
    response
}
