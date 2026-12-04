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
    if let Err(error) = &result {
        if error.code == "SerializationException" {
            return crate::rpc_cbor::respond_value(error.status, json!({"__type":error.code}), &[]);
        }
    }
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
    endpoint: &str,
    services: Option<&Discovery>,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: &[u8],
) -> Response {
    if headers.get("x-amz-target").is_some_and(|v|v=="AwsEmulatedEventsV2.PutServiceEvent") {
        use axum::response::IntoResponse;
        let result=async {
            if method!=Method::POST {return Err(Error::unsupported("V2 service event method"));}
            let mut ctx=Context::from_request(headers,uri,endpoint);
            ctx.resolve_credentials_discovered(store,services,headers,uri).await?;
            sources::put_service_event(store,&ctx,&serde_json::from_slice(body)?)
        }.await;
        return match result {Ok(v)=>axum::Json(v).into_response(),Err(e)=>e.json_response()};
    }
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
        let mut ctx = Context::from_request(headers, uri, endpoint);
        ctx.resolve_credentials_discovered(store, services, headers, uri)
            .await?;
        let raw = crate::rpc_cbor::parse(body)?;
        let mut input = crate::rpc_cbor::convert(raw.clone(), 0)?;
        shapes::check(action, &raw)?;
        if input.is_null() { input = json!({}); }
        if ctx.endpoint.is_empty() && action == "CreateEventSource" && input["Configuration"].get("WebhookEventsConfiguration").is_some() {
            if let Some(host) = headers.get("host").and_then(|v| v.to_str().ok()).or_else(||uri.authority().map(|v|v.as_str())) {
                ctx.endpoint = format!("http://{host}");
            }
        }
        dispatch(store, &ctx, action, &input, services).await
    }
    .await;
    respond(result)
}
struct HttpState {
    store: Arc<Store>,
    services: Option<Discovery>,
    worker: tokio::task::JoinHandle<()>,
    sources: tokio::task::JoinHandle<()>,
}
impl Drop for HttpState {
    fn drop(&mut self) {
        self.worker.abort();
        self.sources.abort();
    }
}
/// Embed the V2 service and delivery worker; targets resolve through discovery.
pub fn router(
    data: impl AsRef<std::path::Path>,
    services: Option<Discovery>,
) -> Result<axum::Router, Box<dyn std::error::Error>> {
    tokio::runtime::Handle::try_current()?;
    let store = Arc::new(Store::open(data.as_ref())?);
    let worker = super::worker(&store, "", services.clone());
    let sources = super::sources::worker(&store, services.clone());
    let state = Arc::new(HttpState {
        sources,
        store,
        services,
        worker,
    });
    Ok(axum::Router::new()
        .fallback(
            |State(state): State<Arc<HttpState>>,
             method: Method,
             uri: Uri,
             headers: HeaderMap,
             body: Bytes| async move {
                http(
                    &state.store,
                    "",
                    state.services.as_ref(),
                    &method,
                    &uri,
                    &headers,
                    &body,
                )
                .await
            },
        )
        .layer(axum::middleware::from_fn_with_state(state.clone(), |State(state):State<Arc<HttpState>>,request:axum::extract::Request,next:axum::middleware::Next| async move {
            if super::webhook_host_id(request.uri(),request.headers()).is_some() {
                super::webhook_http(&state.store,"",state.services.as_ref(),request).await
            } else {next.run(request).await}
        }))
        .layer(axum::extract::DefaultBodyLimit::max(1024 * 1024))
        .layer(axum::middleware::from_fn(crate::request_metadata::capture))
        .with_state(state))
}
