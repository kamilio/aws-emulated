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
    let token_pool = pool_path.and_then(|path| path.strip_suffix("/oauth2/token"));
    if (method == Method::POST
        && matches!(uri.path(), "/oauth2/token" | "/cognito-idp/oauth2/token"))
        || token_pool.is_some()
    {
        if token_pool.is_some_and(|pool| pool.is_empty() || pool.contains('/')) {
            return None;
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
            [("cache-control", "public, max-age=7200")],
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
