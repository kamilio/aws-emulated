use super::Discovery;
use crate::{Context, Error, Store};
use axum::http::{HeaderMap, StatusCode, Uri};
use serde_json::{Value, json};

fn rejected(message: &str) -> Error {
    let mut error = Error::new("InvalidClientTokenId", message);
    error.status = StatusCode::FORBIDDEN;
    error
}

fn service(headers: &HeaderMap, uri: &Uri) -> String {
    headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split("Credential=").nth(1))
        .and_then(|v| v.split('/').nth(3))
        .map(str::to_owned)
        .or_else(|| {
            uri.query().and_then(|q| {
                url::form_urlencoded::parse(q.as_bytes())
                    .find(|(k, _)| k == "X-Amz-Credential")
                    .and_then(|(_, v)| v.split('/').nth(3).map(str::to_owned))
            })
        })
        .unwrap_or_else(|| "s3".into())
}
fn token(headers: &HeaderMap, uri: &Uri) -> Option<String> {
    headers
        .get("x-amz-security-token")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned)
        .or_else(|| {
            uri.query().and_then(|q| {
                url::form_urlencoded::parse(q.as_bytes())
                    .find(|(k, _)| {
                        matches!(
                            k.as_ref(),
                            "X-Amz-Security-Token" | "SecurityToken" | "x-amz-security-token"
                        )
                    })
                    .map(|(_, v)| v.into_owned())
            })
        })
}

impl Context {
    /// Resolve issued keys against their owning IAM/STS process without copying secrets.
    /// Local records remain authoritative, including deleted and inactive keys.
    pub async fn resolve_credentials_discovered(
        &mut self,
        store: &Store,
        services: Option<&Discovery>,
        headers: &HeaderMap,
        uri: &Uri,
    ) -> Result<(), Error> {
        let authority = if self.access_key.starts_with("AKIA") {
            "iam"
        } else if self.access_key.starts_with("ASIA") {
            "sts"
        } else {
            return Ok(());
        };
        if self.resolve_local_credentials(store, headers, uri)? || self.identity.is_some() {
            return Ok(());
        }
        let Some(services) = services else {
            return self.resolve_credentials(store, headers, uri);
        };
        let identity = services.json(self, authority, "AwsEmulatedCredentials.Resolve",
            &json!({"AccessKeyId":self.access_key,"SigningService":service(headers,uri),"SessionToken":token(headers,uri)})).await?;
        let account = identity["Account"]
            .as_str()
            .filter(|v| v.len() == 12 && v.bytes().all(|b| b.is_ascii_digit()))
            .ok_or_else(|| Error::internal("Invalid credential identity response"))?;
        if identity["Arn"].as_str().is_none() || identity["UserId"].as_str().is_none() {
            return Err(Error::internal("Invalid credential identity response"));
        }
        // Remember the binding, not the credential: removing discovery must not turn
        // an issued key back into an anonymous development credential after restart.
        store.lock()?.execute(
            "INSERT OR IGNORE INTO discovered_credentials(id) VALUES(?1)",
            [&self.access_key],
        )?;
        self.account = account.into();
        self.identity = Some(identity);
        Ok(())
    }
}

/// Private IPC validates only this database. It never forwards or returns key material.
pub fn resolve(store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let key = input["AccessKeyId"]
        .as_str()
        .filter(|v| v.len() <= 128 && v.bytes().all(|b| b.is_ascii_alphanumeric()))
        .ok_or_else(|| rejected("Invalid access key"))?;
    let service = input["SigningService"]
        .as_str()
        .filter(|v| {
            !v.is_empty()
                && v.len() <= 128
                && v.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
        .ok_or_else(|| rejected("Invalid signing service"))?;
    let mut headers = HeaderMap::new();
    headers.insert(
        "authorization",
        format!(
            "AWS4-HMAC-SHA256 Credential={key}/19700101/{}/{service}/aws4_request",
            ctx.region
        )
        .parse()
        .map_err(|_| rejected("Invalid credential request"))?,
    );
    if let Some(token) = input["SessionToken"].as_str() {
        headers.insert(
            "x-amz-security-token",
            token
                .parse()
                .map_err(|_| rejected("Invalid session token"))?,
        );
    }
    let uri = Uri::from_static("/");
    let mut caller = Context::from_request(&headers, &uri, "");
    if !caller.resolve_local_credentials(store, &headers, &uri)? {
        return Err(rejected("The local access key does not exist"));
    }
    caller
        .identity
        .ok_or_else(|| rejected("The local access key does not exist"))
}

/// Private EKS authentication callback verifies at the key owner without forwarding.
#[cfg(any(feature = "iam", feature = "sts"))]
pub async fn verify_eks_token(store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let field = |key| {
        input[key]
            .as_str()
            .ok_or_else(|| rejected("Invalid EKS verification request"))
    };
    let mut caller = ctx.clone();
    caller.endpoint = field("Endpoint")?.into();
    crate::eks_identity::verify(store, &caller, field("ClusterName")?, field("Token")?, None).await
}

/// Private native-service authentication verifies only the receiving owner's keys.
#[cfg(any(feature = "iam", feature = "sts"))]
pub async fn verify_msk_token(store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let field = |key| {
        input[key]
            .as_str()
            .ok_or_else(|| rejected("Invalid native-service verification request"))
    };
    crate::msk_identity::verify(
        store,
        ctx,
        field("Host")?,
        field("Mechanism")?,
        field("Payload")?.as_bytes(),
        None,
    )
    .await
    .map_err(|_| rejected("Invalid native-service authentication token"))
}

/// Verify a Function URL request at its key owner; payload bytes stay in Lambda.
#[cfg(any(feature = "iam", feature = "sts"))]
pub async fn verify_function_url_request(
    store: &Store,
    ctx: &Context,
    input: &Value,
) -> Result<Value, Error> {
    let field = |key| {
        input[key]
            .as_str()
            .ok_or_else(crate::lambda_url_identity::denied)
    };
    let method = field("Method")?
        .parse()
        .map_err(|_| crate::lambda_url_identity::denied())?;
    let uri = field("Uri")?
        .parse()
        .map_err(|_| crate::lambda_url_identity::denied())?;
    let mut headers = HeaderMap::new();
    let values: Vec<(String, String)> = serde_json::from_value(input["Headers"].clone())
        .map_err(|_| crate::lambda_url_identity::denied())?;
    for (name, value) in values {
        let name: axum::http::HeaderName = name
            .parse()
            .map_err(|_| crate::lambda_url_identity::denied())?;
        headers.append(
            name,
            value
                .parse()
                .map_err(|_| crate::lambda_url_identity::denied())?,
        );
    }
    crate::lambda_url_identity::signature::verify(
        store,
        ctx,
        &method,
        &uri,
        &headers,
        field("PayloadHash")?,
        None,
    )
    .await?
    .map(|(_, evidence)| evidence)
    .ok_or_else(crate::lambda_url_identity::denied)
}
