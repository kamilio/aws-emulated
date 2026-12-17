//! HTTP request metadata shared by AWS responses and audit records.
#[cfg(any(feature = "sns", feature = "sqs", feature = "discovery", feature = "logs", feature = "iam", feature = "elasticache", feature = "secretsmanager", feature = "kms", feature = "ssm", feature = "sts", feature = "dynamodb", feature = "stepfunctions"))]
use axum::extract::ConnectInfo;
use axum::{extract::Request, middleware::Next, response::Response};
#[cfg(any(feature = "sns", feature = "sqs", feature = "discovery", feature = "logs", feature = "iam", feature = "elasticache", feature = "secretsmanager", feature = "kms", feature = "ssm", feature = "sts", feature = "dynamodb", feature = "stepfunctions"))]
use std::net::SocketAddr;

/// Set by the listener, never by client-controlled forwarding headers.
#[derive(Clone, Copy)]
pub struct SecureTransport(pub bool);

struct Metadata {
    #[cfg(feature = "sqs")]
    trace_header: Option<String>,
    id: String,
    secure: Option<bool>,
    #[cfg(all(feature = "discovery", any(feature = "rdsdata", feature = "secretsmanager", feature = "ssm")))]
    caller_headers: axum::http::HeaderMap,
    #[cfg(any(feature = "sns", feature = "sqs", feature = "discovery", feature = "logs", feature = "iam", feature = "elasticache", feature = "secretsmanager", feature = "kms", feature = "ssm", feature = "sts", feature = "dynamodb", feature = "stepfunctions"))]
    peer: Option<SocketAddr>,
    #[cfg(any(feature = "sns", feature = "sqs", feature = "discovery", feature = "logs", feature = "iam", feature = "elasticache", feature = "secretsmanager", feature = "kms", feature = "ssm", feature = "sts", feature = "dynamodb", feature = "stepfunctions"))]
    user_agent: Option<String>,
}

tokio::task_local! {
    static REQUEST: Metadata;
}

/// Scope metadata to this request's future, including across asynchronous service calls.
/// Only the connection peer supplies the address; forwarding and request-ID headers
/// are client input and never replace the server's metadata.
pub async fn capture(request: Request, next: Next) -> Response {
    let metadata = Metadata {
        #[cfg(feature = "sqs")]
        trace_header: request.headers().get("x-amzn-trace-id")
            .and_then(|h| h.to_str().ok()).map(str::to_owned),
        id: uuid::Uuid::new_v4().to_string(),
        secure: request.extensions().get::<SecureTransport>().map(|v|v.0),
        #[cfg(all(feature = "discovery", any(feature = "rdsdata", feature = "secretsmanager", feature = "ssm")))]
        caller_headers: ["authorization", "x-amz-security-token", "x-amz-date", "user-agent"]
            .into_iter().filter_map(|name|request.headers().get(name).map(|value|(axum::http::HeaderName::from_static(name),value.clone()))).collect(),
        #[cfg(any(feature = "sns", feature = "sqs", feature = "discovery", feature = "logs", feature = "iam", feature = "elasticache", feature = "secretsmanager", feature = "kms", feature = "ssm", feature = "sts", feature = "dynamodb", feature = "stepfunctions"))]
        peer: request
            .extensions()
            .get::<ConnectInfo<SocketAddr>>()
            .map(|peer| peer.0),
        #[cfg(any(feature = "sns", feature = "sqs", feature = "discovery", feature = "logs", feature = "iam", feature = "elasticache", feature = "secretsmanager", feature = "kms", feature = "ssm", feature = "sts", feature = "dynamodb", feature = "stepfunctions"))]
        user_agent: request
            .headers()
            .get("user-agent")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned),
    };
    REQUEST.scope(metadata, next.run(request)).await
}

/// Reuse the server's ID within a request; direct library calls get a fresh ID.
pub fn id() -> String {
    REQUEST
        .try_with(|metadata| metadata.id.clone())
        .unwrap_or_else(|_| uuid::Uuid::new_v4().to_string())
}

#[cfg(feature = "discovery")]
pub(crate) fn audit(event: &mut serde_json::Value) {
    let _ = REQUEST.try_with(|metadata| {
        if let Some(peer) = metadata.peer {
            event["sourceIPAddress"] = serde_json::json!(peer.ip().to_string());
        }
        if let Some(agent) = &metadata.user_agent {
            event["userAgent"] = serde_json::json!(agent);
        }
    });
}

#[cfg(any(feature = "sns", feature = "sqs", feature = "iam", feature = "logs", feature = "aps", feature = "elasticache", feature = "rdsdata", feature = "secretsmanager", feature = "kms", feature = "ssm", feature = "sts", feature = "dynamodb", feature = "stepfunctions"))]
pub(crate) fn policy_context(context: &mut std::collections::BTreeMap<String, serde_json::Value>) {
    let _ = REQUEST.try_with(|metadata| {
        if let Some(secure) = metadata.secure {
            context.insert("aws:securetransport".into(),serde_json::json!(secure));
        }
        if let Some(peer) = metadata.peer {
            context.insert(
                "aws:sourceip".into(),
                serde_json::json!(peer.ip().to_string()),
            );
        }
        if let Some(agent) = &metadata.user_agent {
            context.insert("aws:useragent".into(), serde_json::json!(agent));
        }
    });
}

// Caller credentials live only for this HTTP request; background service work uses its own identity.
#[cfg(all(feature = "discovery", any(feature = "rdsdata", feature = "secretsmanager", feature = "ssm")))]
pub(crate) fn caller_headers() -> axum::http::HeaderMap {
    REQUEST.try_with(|metadata|metadata.caller_headers.clone()).unwrap_or_default()
}

#[cfg(feature = "sqs")]
pub(crate) fn trace_header() -> Option<String> {
    REQUEST.try_with(|m| m.trace_header.clone()).ok().flatten()
}
