use axum::{
    http::{HeaderMap, StatusCode, Uri},
    response::{IntoResponse, Response},
};

use serde_json::json;

pub struct Context {
    pub account: String,
    pub region: String,
    pub endpoint: String,
}

impl Context {
    pub fn from_request(headers: &HeaderMap, uri: &Uri, endpoint: &str) -> Self {
        let auth = headers
            .get("authorization")
            .and_then(|h| h.to_str().ok())
            .unwrap_or_default();
        let credential = auth
            .split("Credential=")
            .nth(1)
            .map(|s| s.split(',').next().unwrap_or_default().to_string())
            .or_else(|| {
                uri.query().and_then(|q| {
                    url::form_urlencoded::parse(q.as_bytes())
                        .find(|(k, _)| k == "X-Amz-Credential" || k == "AWSAccessKeyId")
                        .map(|(_, v)| v.into_owned())
                })
            })
            .unwrap_or_default();
        let parts: Vec<_> = credential.split('/').collect();
        let account = parts
            .first()
            .filter(|k| k.len() == 12 && k.bytes().all(|b| b.is_ascii_digit()))
            .copied()
            .unwrap_or("000000000000");
        Self {
            account: account.into(),
            region: parts
                .get(2)
                .filter(|r| !r.is_empty())
                .copied()
                .unwrap_or("us-east-1")
                .into(),
            endpoint: endpoint.into(),
        }
    }

    pub fn partition(&self) -> &str {
        if self.region.starts_with("cn-") {
            "aws-cn"
        } else if self.region.starts_with("us-gov-") {
            "aws-us-gov"
        } else {
            "aws"
        }
    }
}

#[derive(Debug)]
pub struct Error {
    pub code: String,
    pub message: String,
    pub status: StatusCode,
}

impl Error {
    pub fn new(code: &str, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            status: StatusCode::BAD_REQUEST,
        }
    }
    pub fn internal(message: impl Into<String>) -> Self {
        Self {
            code: "InternalError".into(),
            message: message.into(),
            status: StatusCode::INTERNAL_SERVER_ERROR,
        }
    }
    pub fn unsupported(action: &str) -> Self {
        Self {
            code: "NotImplemented".into(),
            message: format!("Operation {action} is not implemented"),
            status: StatusCode::NOT_IMPLEMENTED,
        }
    }
    pub fn json_response(&self) -> Response {
        (
            self.status,
            [
                ("content-type", "application/x-amz-json-1.0"),
                ("x-amzn-errortype", self.code.as_str()),
            ],
            axum::Json(json!({"__type":self.code,"message":self.message})),
        )
            .into_response()
    }
}

impl From<rusqlite::Error> for Error {
    fn from(error: rusqlite::Error) -> Self {
        tracing::error!(%error, "Database operation failed");
        Self::internal("Database operation failed")
    }
}

impl From<serde_json::Error> for Error {
    fn from(error: serde_json::Error) -> Self {
        Self::new("InvalidParameterValue", error.to_string())
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for Error {}
