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
    pub access_key: String,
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
                auth.strip_prefix("AWS ")
                    .and_then(|v| v.split_once(':'))
                    .map(|(key, _)| key.to_owned())
            })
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
            access_key: parts.first().copied().unwrap_or_default().into(),
        }
    }

    /// Resolve locally issued credentials. AWS signatures and IAM policies are not enforced.
    pub fn resolve_credentials(
        &mut self,
        store: &crate::Store,
        headers: &HeaderMap,
        uri: &Uri,
    ) -> Result<(), Error> {
        if !self.resolve_local_credentials(store, headers, uri)?
            && self.identity.is_none()
            && self.is_remote_credential(store)?
        {
            return Err(Error::new(
                "ServiceDisabled",
                "This credential requires its independent identity service",
            ));
        }
        Ok(())
    }

    pub(crate) fn is_remote_credential(&self, store: &crate::Store) -> Result<bool, Error> {
        if !self.access_key.starts_with("AKIA") && !self.access_key.starts_with("ASIA") {
            return Ok(false);
        }
        let db = store.lock()?;
        let exists: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='discovered_credentials')", [], |r| r.get(0))?;
        Ok(exists
            && db.query_row(
                "SELECT EXISTS(SELECT 1 FROM discovered_credentials WHERE id=?1)",
                [&self.access_key],
                |r| r.get(0),
            )?)
    }

    pub(crate) fn resolve_local_credentials(
        &mut self,
        store: &crate::Store,
        headers: &HeaderMap,
        uri: &Uri,
    ) -> Result<bool, Error> {
        use rusqlite::OptionalExtension;
        let auth = headers
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default();
        let key = &self.access_key;
        if !key.starts_with("AKIA") && !key.starts_with("ASIA") {
            return Ok(false);
        }
        let rejected = |code: &str, message: &str| Error {
            code: code.into(),
            message: message.into(),
            status: StatusCode::FORBIDDEN,
            details: serde_json::Map::new(),
        };
        let db = store.lock()?;
        let exists: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='local_credentials')", [], |row| row.get(0))?;
        let document: Option<String> = if exists {
            db.query_row(
                "SELECT document FROM local_credentials WHERE id=?1",
                [key],
                |row| row.get(0),
            )
            .optional()?
        } else {
            None
        };
        let Some(document) = document else {
            return Ok(false);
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
                                key == "X-Amz-Security-Token"
                                    || key == "SecurityToken"
                                    || key == "x-amz-security-token"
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
        for field in ["RoleArn", "SessionType", "PrincipalTags", "SessionTags", "TransitiveTagKeys", "SourceIdentity", "IssuerId", "IssuerArn", "Expiration", "SessionPolicy", "SessionPolicyArns"] {
            if let Some(value) = credential.get(field) {
                self.identity.as_mut().expect("resolved identity")[field] = value.clone();
            }
        }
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
        if service == "iam"
            && matches!(
                credential["SessionType"].as_str(),
                Some("Federation" | "Session")
            )
        {
            return Err(rejected(
                "InvalidClientTokenId",
                "The security token included in the request is invalid",
            ));
        }
        if key.starts_with("AKIA") {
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
        Ok(true)
    }

    #[cfg(any(feature = "ec2", feature = "rds", feature = "servicequotas"))]
    pub const DEFAULT_REGIONS: &[&str] = &[
        "ap-northeast-1",
        "ap-northeast-2",
        "ap-northeast-3",
        "ap-south-1",
        "ap-southeast-1",
        "ap-southeast-2",
        "ca-central-1",
        "eu-central-1",
        "eu-north-1",
        "eu-west-1",
        "eu-west-2",
        "eu-west-3",
        "sa-east-1",
        "us-east-1",
        "us-east-2",
        "us-west-1",
        "us-west-2",
    ];

    #[cfg(any(feature = "ec2", feature = "rds"))]
    pub fn regions(&self) -> (Vec<&'static str>, &'static str) {
        let partition = self.partition();
        let (mut names, suffix) = match partition {
            "aws-cn" => (vec!["cn-north-1", "cn-northwest-1"], "amazonaws.com.cn"),
            "aws-us-gov" => (vec!["us-gov-east-1", "us-gov-west-1"], "amazonaws.com"),
            _ => {
                let mut names = Self::DEFAULT_REGIONS.to_vec();
                names.extend([
                    "af-south-1",
                    "ap-east-1",
                    "ap-east-2",
                    "ap-south-2",
                    "ap-southeast-3",
                    "ap-southeast-4",
                    "ap-southeast-5",
                    "ap-southeast-6",
                    "ap-southeast-7",
                    "ca-west-1",
                    "eu-central-2",
                    "eu-south-1",
                    "eu-south-2",
                    "il-central-1",
                    "me-central-1",
                    "me-south-1",
                    "mx-central-1",
                ]);
                (names, "amazonaws.com")
            }
        };
        names.sort_unstable();

        (names, suffix)
    }

    #[cfg(any(feature = "ec2", feature = "route53resolver"))]
    pub fn owns_outpost_arn(&self, arn: &str) -> bool {
        let prefix = format!("arn:{}:outposts:{}:{}:outpost/op-", self.partition(), self.region, self.account);
        arn.strip_prefix(&prefix).is_some_and(|id| {
            id.len() == 17 && id.bytes().all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
        })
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
    /// Additional modeled error members, such as DynamoDB cancellation reasons.
    pub details: serde_json::Map<String, serde_json::Value>,
}

impl Error {
    pub fn new(code: &str, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            status: StatusCode::BAD_REQUEST,
            details: serde_json::Map::new(),
        }
    }
    pub fn internal(message: impl Into<String>) -> Self {
        Self {
            code: "InternalError".into(),
            message: message.into(),
            status: StatusCode::INTERNAL_SERVER_ERROR,
            details: serde_json::Map::new(),
        }
    }
    pub fn unsupported(action: &str) -> Self {
        Self {
            code: "NotImplemented".into(),
            message: format!("Operation {action} is not implemented"),
            status: StatusCode::NOT_IMPLEMENTED,
            details: serde_json::Map::new(),
        }
    }
    pub fn json_response(&self) -> Response {
        let mut body = self.details.clone();
        body.insert("__type".into(), json!(self.code));
        body.insert("message".into(), json!(self.message));
        (
            self.status,
            [
                ("content-type", "application/x-amz-json-1.0"),
                ("x-amzn-errortype", self.code.as_str()),
            ],
            axum::Json(body),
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
