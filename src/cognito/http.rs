use super::*;
use axum::{
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
};

pub async fn request(
    store: std::sync::Arc<Store>,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: &[u8],
    endpoint: &str,
) -> Option<Response> {
    request_discovered(
        store,
        method,
        uri,
        headers,
        body,
        endpoint,
        #[cfg(feature = "discovery")]
        None,
    )
    .await
}

pub async fn request_discovered(
    store: std::sync::Arc<Store>,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: &[u8],
    endpoint: &str,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Option<Response> {
    if headers
        .get("authorization")
        .and_then(|h| h.to_str().ok())
        .is_some_and(|h| h.contains("Credential="))
        || uri.query().is_some_and(|q| {
            url::form_urlencoded::parse(q.as_bytes())
                .any(|(key, _)| matches!(key.as_ref(), "X-Amz-Credential" | "AWSAccessKeyId"))
        })
    {
        return None;
    }
    if matches!(uri.path(), "/" | "/cognito-idp") {
        let requested_headers = headers
            .get("access-control-request-headers")
            .and_then(|value| value.to_str().ok())
            .unwrap_or("");
        if method == Method::OPTIONS
            && requested_headers
                .split(',')
                .any(|h| h.trim().eq_ignore_ascii_case("x-amz-target"))
        {
            let allowed = "content-type,x-amz-target,x-amz-user-agent,x-amz-date,x-amzn-trace-id,amz-sdk-invocation-id,amz-sdk-request";
            if headers
                .get("access-control-request-method")
                .is_none_or(|v| v != "POST")
                || requested_headers.split(',').any(|name| {
                    !allowed
                        .split(',')
                        .any(|allowed| name.trim().eq_ignore_ascii_case(allowed))
                })
            {
                return Some(StatusCode::FORBIDDEN.into_response());
            }
            return Some(
                (
                    StatusCode::NO_CONTENT,
                    [
                        ("access-control-allow-origin", "*"),
                        ("access-control-allow-methods", "POST, OPTIONS"),
                        ("access-control-allow-headers", allowed),
                    ],
                )
                    .into_response(),
            );
        }
        if let Some(action) = headers
            .get("x-amz-target")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("AWSCognitoIdentityProviderService."))
            && headers.contains_key("origin")
        {
            let public = matches!(
                action,
                "SignUp"
                    | "ConfirmSignUp"
                    | "ResendConfirmationCode"
                    | "ForgotPassword"
                    | "ConfirmForgotPassword"
                    | "InitiateAuth"
                    | "RespondToAuthChallenge"
                    | "GetUser"
                    | "GlobalSignOut"
                    | "ChangePassword"
                    | "DeleteUser"
                    | "RevokeToken"
            );
            if !public {
                return Some(
                    Error::new(
                        "MissingAuthenticationTokenException",
                        "Missing Authentication Token",
                    )
                    .json_response(),
                );
            }
            let result = if method != Method::POST {
                Err(invalid("Cognito JSON APIs require POST"))
            } else {
                match serde_json::from_slice::<Value>(body) {
                    Ok(input) => {
                        let ctx = Context::from_request(headers, uri, endpoint);
                        super::dispatch_discovered(
                            store,
                            ctx,
                            action.to_owned(),
                            input,
                            #[cfg(feature = "discovery")]
                            services,
                        )
                        .await
                    }
                    Err(_) => Err(invalid("Invalid JSON request")),
                }
            };
            let mut response = match result {
                Ok(output) => axum::Json(output).into_response(),
                Err(error) => error.json_response(),
            };
            response.headers_mut().insert(
                "content-type",
                "application/x-amz-json-1.1".parse().expect("content type"),
            );
            response
                .headers_mut()
                .insert("access-control-allow-origin", "*".parse().expect("origin"));
            response.headers_mut().insert(
                "access-control-expose-headers",
                "x-amzn-RequestId,x-amzn-ErrorType,x-amzn-ErrorMessage,Date"
                    .parse()
                    .expect("headers"),
            );
            return Some(response);
        }
    }
    let pool_path = uri.path().strip_prefix("/_aws/cognito/");
    if let Some(pool) = pool_path.and_then(|path| path.strip_suffix("/confirmUser")) {
        if method != Method::GET {
            return Some(StatusCode::METHOD_NOT_ALLOWED.into_response());
        }
        let result = match verification::link_request(&store, pool, uri, endpoint) {
            Ok((ctx, input)) => super::dispatch(store, ctx, "ConfirmSignUp".into(), input).await,
            Err(error) => Err(error),
        };
        let (status, body) = match result {
            Ok(_) => (
                StatusCode::OK,
                "<p>Email address confirmed. You can sign in.</p>",
            ),
            Err(error) => (
                error.status,
                "<p>This confirmation link is invalid or has expired. Request a new link from the application.</p>",
            ),
        };
        return Some(
            (
                status,
                [
                    ("content-type", "text/html; charset=utf-8"),
                    ("cache-control", "no-store"),
                ],
                body,
            )
                .into_response(),
        );
    }

    if let Some((pool, path)) = pool_path.and_then(|path| path.split_once('/'))
        && !pool.is_empty()
        && hosted::handles(path)
    {
        return Some(
            hosted::request(
                store,
                pool.to_owned(),
                path.to_owned(),
                method.clone(),
                uri.clone(),
                headers.clone(),
                body.to_vec(),
                endpoint.to_owned(),
            )
            .await,
        );
    }
    let token_pool = pool_path.and_then(|path| path.strip_suffix("/oauth2/token"));
    if (method == Method::POST
        && matches!(uri.path(), "/oauth2/token" | "/cognito-idp/oauth2/token"))
        || token_pool.is_some()
    {
        if token_pool.is_some_and(|pool| pool.is_empty() || pool.contains('/')) {
            return None;
        }
        if method == Method::OPTIONS {
            return Some(
                (
                    StatusCode::NO_CONTENT,
                    [
                        ("access-control-allow-origin", "*"),
                        ("access-control-allow-methods", "POST, OPTIONS"),
                        (
                            "access-control-allow-headers",
                            "Authorization, Content-Type",
                        ),
                    ],
                )
                    .into_response(),
            );
        }
        if method != Method::POST {
            return Some(StatusCode::METHOD_NOT_ALLOWED.into_response());
        }
        return Some(oauth::token(store, token_pool.map(str::to_owned), headers, body).await);
    }
    let pool = pool_path?.strip_suffix("/.well-known/jwks.json")?;
    if pool.contains('/') || pool.is_empty() {
        return None;
    }
    if method != Method::GET {
        return Some(StatusCode::METHOD_NOT_ALLOWED.into_response());
    }
    let pool = pool.to_owned();
    let result = tokio::task::spawn_blocking(move || -> Result<Value, Error> {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let ctx = Context {
            account: String::new(),
            region: String::new(),
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let (ctx, _) = public_resource(&tx, &ctx, "pool", &pool)?;
        let access = crypto::key(&tx, &ctx, &pool, "access")?;
        let identity = crypto::key(&tx, &ctx, &pool, "id")?;
        tx.commit()?;
        Ok(json!({"keys":[access["public"],identity["public"]]}))
    })
    .await
    .map_err(|_| Error::internal("Cognito key worker failed"))
    .and_then(|v| v);
    Some(match result {
        Ok(keys) => (
            [
                ("cache-control", "public, max-age=7200"),
                ("access-control-allow-origin", "*"),
            ],
            axum::Json(keys),
        )
            .into_response(),
        Err(error) if error.code == "ResourceNotFoundException" => (
            StatusCode::NOT_FOUND,
            axum::Json(json!({"message":"User pool does not exist"})),
        )
            .into_response(),
        Err(error) => error.json_response(),
    })
}
