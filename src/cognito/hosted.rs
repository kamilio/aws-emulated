use super::*;
use axum::{
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{Html, IntoResponse, Response},
};

const COOKIE: &str = "aws_mock_login_csrf";
pub(super) fn handles(path: &str) -> bool {
    matches!(
        path,
        "oauth2/authorize" | "login" | "oauth2/userInfo" | ".well-known/openid-configuration"
    )
}
fn cookie(headers: &HeaderMap) -> Option<&str> {
    headers
        .get("cookie")?
        .to_str()
        .ok()?
        .split(';')
        .find_map(|part| {
            let (name, value) = part.trim().split_once('=')?;
            (name == COOKIE
                && value.len() == 43
                && value
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b)))
            .then_some(value)
        })
}
fn escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}
fn login_page(
    pool: &str,
    client: &Value,
    session: &str,
    username: &str,
    message: &str,
) -> Response {
    let title = escape(client["ClientName"].as_str().unwrap_or("Application"));
    let action = format!("/_aws/cognito/{pool}/login");
    Html(format!(r#"<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>Sign in — {title}</title><style>body{{font:16px system-ui,sans-serif;background:#f4f5f7;color:#18202c;margin:0}}main{{max-width:360px;margin:8vh auto;padding:32px;background:white;border:1px solid #dce0e5;border-radius:12px}}h1{{margin:0 0 8px}}p{{line-height:1.5}}label{{display:block;margin:18px 0 6px}}input{{box-sizing:border-box;width:100%;font:inherit;padding:10px;border:1px solid #8993a1;border-radius:5px}}button{{width:100%;margin-top:24px;padding:12px;background:#204db6;color:white;font:inherit;border:0;border-radius:5px;cursor:pointer}}.error{{color:#a11b25}}</style></head><body><main><h1>Sign in</h1><p>{title}</p><p class="error" role="alert">{message}</p><form method="post" action="{action}"><input type="hidden" name="session" value="{session}"><label for="username">Username or email</label><input id="username" name="username" value="{username}" autocomplete="username" maxlength="128" required><label for="password">Password</label><input id="password" name="password" type="password" autocomplete="current-password" required><button type="submit">Sign in</button></form></main></body></html>"#,
        message=escape(message), action=escape(&action), session=escape(session), username=escape(username))).into_response()
}
fn redirect(uri: &str, values: &[(&str, &str)]) -> Result<Response, Error> {
    let mut uri = url::Url::parse(uri)
        .map_err(|_| oauth::error("invalid_request", "Invalid callback URI"))?;
    for (name, value) in values {
        uri.query_pairs_mut().append_pair(name, value);
    }
    Ok((StatusCode::FOUND, [("location", uri.as_str())]).into_response())
}
fn code_client(client: &Value) -> Result<(), Error> {
    if !client["SupportedIdentityProviders"]
        .as_array()
        .is_some_and(|providers| providers.contains(&json!("COGNITO")))
    {
        return Err(oauth::error(
            "unauthorized_client",
            "Native user-pool sign-in is not enabled",
        ));
    }
    if client["AllowedOAuthFlowsUserPoolClient"] != true
        || !client["AllowedOAuthFlows"]
            .as_array()
            .is_some_and(|flows| flows.contains(&json!("code")))
    {
        return Err(oauth::error(
            "unauthorized_client",
            "Authorization code flow is not enabled",
        ));
    }
    Ok(())
}
fn authorize(
    db: &Connection,
    ctx: &Context,
    pool: &Value,
    uri: &Uri,
    headers: &HeaderMap,
) -> Result<Response, Error> {
    let input = oauth::parameters(uri.query().unwrap_or_default().as_bytes())?;
    let client_id = required(&input, "client_id")
        .map_err(|_| oauth::error("invalid_request", "client_id is required"))?;
    let client = load(db, ctx, "client", client_id).map_err(|error| {
        if error.code == "ResourceNotFoundException" {
            oauth::error("invalid_client", "Client does not exist in this pool")
        } else {
            error
        }
    })?;
    if client["UserPoolId"] != pool["Id"] {
        return Err(oauth::error(
            "invalid_client",
            "Client does not exist in this pool",
        ));
    }
    let callback = required(&input, "redirect_uri")
        .map_err(|_| oauth::error("invalid_request", "redirect_uri is required"))?;
    if !client["CallbackURLs"]
        .as_array()
        .is_some_and(|urls| urls.contains(&json!(callback)))
    {
        return Err(oauth::error(
            "invalid_request",
            "Callback URI is not registered for this client",
        ));
    }
    code_client(&client)?;
    if input["response_type"] != "code" {
        return Err(oauth::error(
            "unsupported_response_type",
            "Only authorization code responses are supported",
        ));
    }
    if input.get("idp_identifier").is_some()
        || input["identity_provider"]
            .as_str()
            .is_some_and(|provider| provider != "COGNITO")
    {
        return Err(oauth::error(
            "invalid_request",
            "Federated identity providers are not supported",
        ));
    }
    if input["prompt"] == "none" {
        let mut values = vec![("error", "login_required")];
        if let Some(state) = input["state"].as_str() {
            values.push(("state", state));
        }
        return redirect(callback, &values);
    }
    if input["prompt"]
        .as_str()
        .is_some_and(|prompt| prompt != "login")
    {
        return Err(oauth::error("invalid_request", "Unsupported prompt"));
    }
    let allowed = oauth::allowed_scopes(db, ctx, &client)?;
    let requested = input["scope"].as_str().unwrap_or_default();
    let mut scopes = Vec::new();
    for scope in if requested.trim().is_empty() {
        allowed.iter().map(String::as_str).collect::<Vec<_>>()
    } else {
        requested.split_ascii_whitespace().collect()
    } {
        if allowed.contains(scope) && !scopes.contains(&scope.to_owned()) {
            scopes.push(scope.to_owned());
        }
    }
    if !scopes.iter().any(|scope| scope == "openid")
        && scopes
            .iter()
            .any(|scope| matches!(scope.as_str(), "email" | "phone" | "profile"))
    {
        return Err(oauth::error(
            "invalid_scope",
            "Profile scopes require openid",
        ));
    }
    let csrf = cookie(headers)
        .map(str::to_owned)
        .map_or_else(crypto::random, Ok)?;
    let mut document =
        json!({"redirectUri":callback,"oauthScopes":scopes,"csrf":crypto::digest(&csrf)});
    copy(&input, &mut document, &["state", "nonce"]);
    if let Some(challenge) = input.get("code_challenge") {
        let challenge = challenge
            .as_str()
            .filter(|value| {
                value.len() == 43
                    && value
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
            })
            .ok_or_else(|| oauth::error("invalid_request", "Invalid PKCE challenge"))?;
        if input["code_challenge_method"] != "S256" {
            return Err(oauth::error("invalid_request", "PKCE requires S256"));
        }
        document["codeChallenge"] = json!(challenge);
    } else if input.get("code_challenge_method").is_some() {
        return Err(oauth::error(
            "invalid_request",
            "code_challenge is required",
        ));
    }
    let session = crypto::random()?;
    let pool_id = required(pool, "Id")?;
    auth::save_session(
        db,
        &crypto::digest(&session),
        "oauth-request",
        pool_id,
        client_id,
        "",
        now() + 600.0,
        &document,
    )?;
    let mut response = login_page(
        pool_id,
        &client,
        &session,
        input["login_hint"].as_str().unwrap_or_default(),
        "",
    );
    response.headers_mut().insert(
        "set-cookie",
        format!(
            "{COOKIE}={csrf}; Path=/_aws/cognito/{pool_id}/; Max-Age=600; HttpOnly; SameSite=Lax"
        )
        .parse()
        .map_err(|_| Error::internal("Invalid login cookie"))?,
    );
    Ok(response)
}
fn login(
    db: &Connection,
    ctx: &Context,
    pool: &Value,
    headers: &HeaderMap,
    body: &[u8],
    endpoint: &str,
) -> Result<Response, Error> {
    if headers.get_all("origin").iter().count() > 1 {
        return Err(oauth::error("invalid_request", "Multiple Origin headers"));
    }
    if let Some(origin) = headers.get("origin") {
        let expected = url::Url::parse(endpoint)
            .map_err(|_| Error::internal("Invalid server endpoint"))?
            .origin()
            .ascii_serialization();
        if origin.to_str().ok() != Some(expected.as_str()) {
            let mut error = oauth::error("invalid_request", "Invalid login origin");
            error.status = StatusCode::FORBIDDEN;
            return Err(error);
        }
    }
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
        return Err(oauth::error(
            "invalid_request",
            "Use application/x-www-form-urlencoded",
        ));
    }
    let input = oauth::parameters(body)?;
    let supplied = required(&input, "session")
        .map_err(|_| oauth::error("invalid_request", "Login session is required"))?;
    let token = crypto::digest(supplied);
    let pool_id = required(pool, "Id")?;
    let row:Option<(String,String)>=db.query_row("SELECT client_id,document FROM cognito_sessions WHERE token=?1 AND kind='oauth-request' AND pool_id=?2 AND expires>?3",params![token,pool_id,now()],|row|Ok((row.get(0)?,row.get(1)?))).optional()?;
    let (client_id, document) = row.ok_or_else(|| {
        oauth::error(
            "invalid_request",
            "Login session has expired or was already used",
        )
    })?;
    let mut document: Value = serde_json::from_str(&document)?;
    if cookie(headers).is_none_or(|cookie| document["csrf"] != crypto::digest(cookie)) {
        let mut error = oauth::error("invalid_request", "Login cookie does not match the session");
        error.status = StatusCode::FORBIDDEN;
        return Err(error);
    }
    let client = load(db, ctx, "client", &client_id)?;
    code_client(&client)?;
    if !client["CallbackURLs"]
        .as_array()
        .is_some_and(|urls| urls.contains(&document["redirectUri"]))
    {
        return Err(oauth::error(
            "invalid_request",
            "Callback URI is no longer registered",
        ));
    }
    let username = required(&input, "username")
        .map_err(|_| oauth::error("invalid_request", "Username is required"))?;
    let password = required(&input, "password")
        .map_err(|_| oauth::error("invalid_request", "Password is required"))?;
    let (user_id, user, _) = match auth::password_user(db, ctx, pool, &client, username, password) {
        Ok(value) => value,
        Err(error) if !error.status.is_server_error() => {
            return Ok(login_page(
                pool_id,
                &client,
                supplied,
                username,
                "Incorrect username or password.",
            ));
        }
        Err(error) => return Err(error),
    };
    if user["UserStatus"] != "CONFIRMED" {
        return Ok(login_page(
            pool_id,
            &client,
            supplied,
            username,
            "This account requires a password change or confirmation before sign-in.",
        ));
    }
    document
        .as_object_mut()
        .expect("authorization")
        .remove("csrf");
    document["authTime"] = json!(chrono::Utc::now().timestamp());
    let code = crypto::random()?;
    auth::save_session(
        db,
        &crypto::digest(&code),
        "oauth-code",
        pool_id,
        &client_id,
        &user_id,
        now() + 300.0,
        &document,
    )?;
    db.execute("DELETE FROM cognito_sessions WHERE token=?1", [token])?;
    let mut values = vec![("code", code.as_str())];
    if let Some(state) = document["state"].as_str() {
        values.push(("state", state));
    }
    redirect(required(&document, "redirectUri")?, &values)
}
fn userinfo(
    db: &Connection,
    ctx: &Context,
    pool: &Value,
    headers: &HeaderMap,
) -> Result<Response, Error> {
    let supplied = headers
        .get("authorization")
        .filter(|_| headers.get_all("authorization").iter().count() == 1)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split_once(' '))
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("Bearer"))
        .map(|(_, value)| value);
    let result = supplied
        .ok_or_else(|| denied("Bearer token is required"))
        .and_then(|token| auth::authenticate(db, ctx, token, "openid"));
    let user = match result {
        Ok(user) if user.pool["Id"] == pool["Id"] => user,
        Err(error) if error.status.is_server_error() => return Err(error),
        _ => {
            return Ok((
                StatusCode::UNAUTHORIZED,
                [("www-authenticate", "Bearer error=\"invalid_token\"")],
                axum::Json(json!({"error":"invalid_token"})),
            )
                .into_response());
        }
    };
    let mut attributes =
        auth::oidc_attributes(&user.user, &user.client, user.claims["scope"].as_str())?;
    attributes.insert("username".into(), user.user["Username"].clone());
    Ok(axum::Json(Value::Object(attributes)).into_response())
}
#[allow(clippy::too_many_arguments)]
pub(super) async fn request(
    store: std::sync::Arc<Store>,
    pool_id: String,
    path: String,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Vec<u8>,
    endpoint: String,
) -> Response {
    let cors = matches!(
        path.as_str(),
        "oauth2/userInfo" | ".well-known/openid-configuration"
    );
    let secure = endpoint.starts_with("https://");
    let result=tokio::task::spawn_blocking(move || -> Result<Response,Error> {
        let mut db=store.lock()?;
        let tx=db.transaction()?;
        tx.execute("DELETE FROM cognito_sessions WHERE expires<=?1",[now()])?;
        let caller=Context::from_request(&headers,&uri,&endpoint);
        let (ctx,pool)=public_resource(&tx,&caller,"pool",&pool_id)?;
        let response=match (method,path.as_str()) {
            (Method::GET,".well-known/openid-configuration")=>{
                let base=format!("{}/_aws/cognito/{pool_id}",endpoint.trim_end_matches('/'));
                let mut scopes=resource_servers::scopes(&tx,&ctx,&pool_id)?;
                scopes.extend(["openid","email","phone","profile","aws.cognito.signin.user.admin"].map(str::to_owned));
                axum::Json(json!({"issuer":crate::cognito_catalog::issuer(&ctx.region,&pool_id),"jwks_uri":format!("{base}/.well-known/jwks.json"),"authorization_endpoint":format!("{base}/oauth2/authorize"),"token_endpoint":format!("{base}/oauth2/token"),"userinfo_endpoint":format!("{base}/oauth2/userInfo"),"response_types_supported":["code"],"grant_types_supported":["authorization_code","refresh_token","client_credentials"],"subject_types_supported":["public"],"token_endpoint_auth_methods_supported":["client_secret_basic","client_secret_post","none"],"id_token_signing_alg_values_supported":["RS256"],"code_challenge_methods_supported":["S256"],"scopes_supported":scopes})).into_response()
            }
            (Method::GET,"oauth2/authorize")=>authorize(&tx,&ctx,&pool,&uri,&headers)?,
            (Method::POST,"login")=>login(&tx,&ctx,&pool,&headers,&body,&endpoint)?,
            (Method::OPTIONS,"oauth2/userInfo")=>(StatusCode::NO_CONTENT,[("access-control-allow-methods","GET, POST, OPTIONS"),("access-control-allow-headers","Authorization, Content-Type")]).into_response(),
            (Method::GET|Method::POST,"oauth2/userInfo")=>userinfo(&tx,&ctx,&pool,&headers)?,
            _=>StatusCode::METHOD_NOT_ALLOWED.into_response(),
        };
        tx.commit()?;
        Ok(response)
    }).await.map_err(|_|Error::internal("Hosted login worker failed")).and_then(|value|value);
    let mut response = match result {
        Ok(response) => response,
        Err(error) => {
            let status = if error.code == "ResourceNotFoundException" {
                StatusCode::NOT_FOUND
            } else {
                error.status
            };
            let code = if status.is_server_error() {
                "server_error"
            } else if error.code.chars().next().is_some_and(char::is_uppercase) {
                "invalid_request"
            } else {
                &error.code
            };
            (
                status,
                axum::Json(json!({"error":code,"error_description":error.message})),
            )
                .into_response()
        }
    };
    if cors {
        response
            .headers_mut()
            .insert("access-control-allow-origin", "*".parse().expect("header"));
    }
    if secure
        && let Some(cookie) = response
            .headers()
            .get("set-cookie")
            .and_then(|v| v.to_str().ok())
    {
        let cookie = format!("{cookie}; Secure").parse().expect("cookie");
        response.headers_mut().insert("set-cookie", cookie);
    }
    for (name, value) in [
        ("cache-control", "no-store"),
        ("pragma", "no-cache"),
        ("referrer-policy", "same-origin"),
        (
            "content-security-policy",
            "default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; frame-ancestors 'none'",
        ),
    ] {
        response.headers_mut().insert(
            axum::http::HeaderName::from_static(name),
            value.parse().expect("header"),
        );
    }
    response
}
