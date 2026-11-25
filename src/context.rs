use axum::{
    http::{HeaderMap, StatusCode, Uri},
    response::{IntoResponse, Response},
};

use serde_json::json;

#[derive(Clone)]
pub struct Context {
    pub account: String,
    pub region: String,
    pub endpoint: String,
    pub identity: Option<serde_json::Value>,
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
            identity: None,
        }
    }

    /// Resolve locally issued credentials. AWS signatures and IAM policies are not enforced.
    pub fn resolve_credentials(
        &mut self,
        store: &crate::Store,
        headers: &HeaderMap,
        uri: &Uri,
    ) -> Result<(), Error> {
        use rusqlite::OptionalExtension;
        let auth = headers
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default();
        let key = auth
            .split("Credential=")
            .nth(1)
            .and_then(|value| value.split('/').next())
            .map(str::to_owned)
            .or_else(|| {
                uri.query().and_then(|query| {
                    url::form_urlencoded::parse(query.as_bytes())
                        .find(|(key, _)| key == "X-Amz-Credential" || key == "AWSAccessKeyId")
                        .map(|(_, value)| value.split('/').next().unwrap_or_default().to_owned())
                })
            })
            .unwrap_or_default();
        if !key.starts_with("AKIA") && !key.starts_with("ASIA") {
            return Ok(());
        }
        let rejected = |code: &str, message: &str| Error {
            code: code.into(),
            message: message.into(),
            status: StatusCode::FORBIDDEN,
        };
        let db = store.lock()?;
        let exists: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='local_credentials')", [], |row| row.get(0))?;
        let document: Option<String> = if exists {
            db.query_row(
                "SELECT document FROM local_credentials WHERE id=?1",
                [&key],
                |row| row.get(0),
            )
            .optional()?
        } else {
            None
        };
        let Some(document) = document else {
            return Ok(());
        };
        let mut credential: serde_json::Value = serde_json::from_str(&document)?;
        if credential["Status"] != "Active"
            || credential["Partition"].as_str() != Some(self.partition())
        {
            return Err(rejected(
                "InvalidClientTokenId",
                "The local access key is inactive or belongs to another partition",
            ));
        }
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock")
            .as_secs_f64();
        if credential["Expiration"]
            .as_f64()
            .is_some_and(|expiry| expiry <= now)
        {
            return Err(rejected("ExpiredToken", "The local session has expired"));
        }
        if let Some(expected) = credential["SessionToken"].as_str() {
            let token = headers
                .get("x-amz-security-token")
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned)
                .or_else(|| {
                    uri.query().and_then(|query| {
                        url::form_urlencoded::parse(query.as_bytes())
                            .find(|(key, _)| {
                                key == "X-Amz-Security-Token" || key == "SecurityToken"
                            })
                            .map(|(_, value)| value.into_owned())
                    })
                });
            if token.as_deref() != Some(expected) {
                return Err(rejected(
                    "InvalidClientTokenId",
                    "The local session token is missing or invalid",
                ));
            }
        }
        self.account = credential["Account"]
            .as_str()
            .ok_or_else(|| Error::internal("Invalid credential account"))?
            .into();
        self.identity = Some(
            json!({"Account":self.account,"Arn":credential["Arn"],"UserId":credential["UserId"]}),
        );
        if key.starts_with("AKIA") {
            let service = auth
                .split("Credential=")
                .nth(1)
                .and_then(|credential| credential.split('/').nth(3))
                .map(str::to_owned)
                .or_else(|| {
                    uri.query().and_then(|query| {
                        url::form_urlencoded::parse(query.as_bytes())
                            .find(|(key, _)| key == "X-Amz-Credential")
                            .and_then(|(_, value)| value.split('/').nth(3).map(str::to_owned))
                    })
                })
                .unwrap_or_else(|| "s3".into());
            credential["LastUsedDate"] = json!(now);
            credential["LastUsedRegion"] = json!(if service == "iam" {
                "N/A"
            } else {
                &self.region
            });
            credential["LastUsedService"] = json!(service);
            db.execute(
                "UPDATE local_credentials SET document=?2 WHERE id=?1",
                rusqlite::params![key, credential.to_string()],
            )?;
        }
        Ok(())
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
