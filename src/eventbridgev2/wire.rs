use super::*;
use axum::{
    body::Bytes,
    extract::State,
    http::{HeaderMap, Method, Uri},
    response::Response,
};
use std::sync::Arc;

pub fn action(uri: &Uri) -> Option<&str> {
    uri.path().strip_prefix("/service/AWSEventsV2/operation/")
}
pub fn respond(result: Result<Value, Error>) -> Response {
    let result = result.map_err(|mut e| {
        if e.code == "InternalError" {
            e.code = "InternalException".into();
        }
        e
    });
    crate::rpc_cbor::respond_with_timestamps(
        result,
        &[
            "CreationTime",
            "LastModifiedTime",
            "RetentionWindowStartTime",
            "StartingPoint",
            "EndPoint",
        ],
    )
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
        if method != Method::POST
            || headers
                .get("smithy-protocol")
                .is_none_or(|v| v != "rpc-v2-cbor")
        {
            return Err(invalid("Expected POST with smithy-protocol: rpc-v2-cbor"));
        }
        if body.len() > 1024 * 1024 {
            return Err(invalid("Request exceeds 1 MiB"));
        }
        let action = action(uri)
            .filter(|s| !s.is_empty() && !s.contains('/'))
            .ok_or_else(|| invalid("Invalid operation path"))?;
        let mut ctx = Context::from_request(headers, uri, "");
        ctx.resolve_credentials_discovered(store, services, headers, uri)
            .await?;
        let input = crate::rpc_cbor::decode(body)?;
        handle(store, &ctx, action, &input, services).await
    }
    .await;
    respond(result)
}
/// Embed the V2 service independently, optionally discovering KMS and identity services.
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
