use super::*;
use axum::{
    body::Bytes,
    extract::State,
    http::{HeaderMap, Method, Uri},
    response::{IntoResponse, Response},
};
use std::sync::Arc;
pub fn cbor_action(uri: &Uri) -> Option<&str> {
    uri.path()
        .strip_prefix("/service/Route53Resolver/operation/")
}
pub async fn http(
    store: &Store,
    services: Option<&Discovery>,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: &[u8],
) -> Response {
    let result = async {
        if *method != Method::POST {
            return Err(Error::unsupported("Resolver HTTP method"));
        }
        let action = cbor_action(uri)
            .or_else(|| {
                headers
                    .get("x-amz-target")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| {
                        v.strip_prefix("Route53Resolver.")
                            .or_else(|| v.strip_prefix("AwsEmulatedResolver."))
                    })
            })
            .ok_or_else(|| Error::unsupported("Resolver target"))?;
        let mut ctx = Context::from_request(headers, uri, "");
        ctx.resolve_credentials_discovered(store, services, headers, uri)
            .await?;
        let input = if cbor_action(uri).is_some() {
            crate::rpc_cbor::decode(body)?
        } else {
            serde_json::from_slice(body)?
        };
        if headers
            .get("x-amz-target")
            .is_some_and(|v| v.as_bytes().starts_with(b"AwsEmulatedResolver."))
        {
            return dns::handle(store, &ctx, action, &input, services).await;
        }
        handle(store, &ctx, action, &input, services).await
    }
    .await;
    respond(uri, result)
}
pub fn respond(uri: &Uri, result: Result<Value, Error>) -> Response {
    if cbor_action(uri).is_some() {
        return crate::rpc_cbor::respond(result);
    }
    match result {
        Ok(value) => axum::Json(value).into_response(),
        Err(error) => error.json_response(),
    }
}
pub fn router(
    data: impl AsRef<std::path::Path>,
    services: Option<Discovery>,
) -> Result<axum::Router, Box<dyn std::error::Error>> {
    let store = Arc::new(Store::open(data.as_ref())?);
    Ok(axum::Router::new()
        .fallback(
            |State((store, services)): State<(Arc<Store>, Option<Discovery>)>,
             method: Method,
             uri: Uri,
             headers: HeaderMap,
             body: Bytes| async move {
                http(&store, services.as_ref(), &method, &uri, &headers, &body).await
            },
        )
        .layer(axum::extract::DefaultBodyLimit::max(1024 * 1024))
        .layer(axum::middleware::from_fn(crate::request_metadata::capture))
        .with_state((store, services)))
}
