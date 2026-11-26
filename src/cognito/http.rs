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
