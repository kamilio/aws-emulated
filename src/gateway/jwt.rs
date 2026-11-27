use crate::Error;
use axum::http::StatusCode;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde_json::Value;

fn unauthorized() -> Error {
    let mut error = Error::new("UnauthorizedException", "Unauthorized");
    error.status = StatusCode::UNAUTHORIZED;
    error
}
pub(crate) struct Jwt<'a> {
    pub(crate) claims: Value,
    header: Value,
    message: &'a str,
    signature: Vec<u8>,
}
impl<'a> Jwt<'a> {
    pub(crate) fn parse(token: &'a str) -> Result<Self, Error> {
        let token = token.trim();
        let token = token
            .split_once(' ')
            .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("Bearer"))
            .map(|(_, token)| token.trim())
            .unwrap_or(token);
        if token.len() > 16 * 1024 {
            return Err(unauthorized());
        }
        let parts = token.split('.').collect::<Vec<_>>();
        if parts.len() != 3 {
            return Err(unauthorized());
        }
        let header: Value = serde_json::from_slice(
            &URL_SAFE_NO_PAD
                .decode(parts[0])
                .map_err(|_| unauthorized())?,
        )
        .map_err(|_| unauthorized())?;
        let claims: Value = serde_json::from_slice(
            &URL_SAFE_NO_PAD
                .decode(parts[1])
                .map_err(|_| unauthorized())?,
        )
        .map_err(|_| unauthorized())?;
        if !claims.is_object()
            || !header.is_object()
            || header
                .get("crit")
                .is_some_and(|v| v.as_array().is_none_or(|v| !v.is_empty()))
            || header.get("b64").is_some_and(|v| v != true)
            || !matches!(header["alg"].as_str(), Some("RS256" | "RS384" | "RS512"))
            || header["kid"]
                .as_str()
                .is_none_or(|v| v.is_empty() || v.len() > 256)
        {
            return Err(unauthorized());
        }
        let now = chrono::Utc::now().timestamp_millis() as f64 / 1000.0;
        if claims["exp"].as_f64().is_none_or(|v| v <= now) {
            return Err(unauthorized());
        }
        for field in ["nbf", "iat"] {
            if claims
                .get(field)
                .is_some_and(|v| v.as_f64().is_none_or(|v| v > now))
            {
                return Err(unauthorized());
            }
        }
        let signature = URL_SAFE_NO_PAD
            .decode(parts[2])
            .map_err(|_| unauthorized())?;
        Ok(Self {
            claims,
            header,
            message: token.rsplit_once('.').expect("JWT").0,
            signature,
        })
    }
    pub(crate) fn verify(&self, keys: &Value, algorithms: &[&str]) -> Result<(), Error> {
        // Public-key retrieval may have outlived the token's validity window.
        let now = chrono::Utc::now().timestamp_millis() as f64 / 1000.0;
        if self.claims["exp"].as_f64().is_none_or(|v| v <= now) {
            return Err(unauthorized());
        }
        let algorithm = self.header["alg"].as_str().ok_or_else(unauthorized)?;
        if !algorithms.contains(&algorithm) {
            return Err(unauthorized());
        }
        let algorithm = match algorithm {
            "RS256" => &ring::signature::RSA_PKCS1_2048_8192_SHA256,
            "RS384" => &ring::signature::RSA_PKCS1_2048_8192_SHA384,
            "RS512" => &ring::signature::RSA_PKCS1_2048_8192_SHA512,
            _ => return Err(unauthorized()),
        };
        let verified = keys["keys"].as_array().is_some_and(|keys| {
            keys.iter().any(|key| {
                if key["kid"] != self.header["kid"]
                    || key["kty"] != "RSA"
                    || key.get("alg").is_some_and(|v| v != &self.header["alg"])
                    || key.get("use").is_some_and(|v| v != "sig")
                    || key.get("key_ops").is_some_and(|v| {
                        v.as_array()
                            .is_none_or(|v| !v.iter().any(|v| v == "verify"))
                    })
                {
                    return false;
                }
                let Some(n) = key["n"]
                    .as_str()
                    .and_then(|v| URL_SAFE_NO_PAD.decode(v).ok())
                else {
                    return false;
                };
                let Some(e) = key["e"]
                    .as_str()
                    .and_then(|v| URL_SAFE_NO_PAD.decode(v).ok())
                else {
                    return false;
                };
                ring::signature::RsaPublicKeyComponents { n: &n, e: &e }
                    .verify(algorithm, self.message.as_bytes(), &self.signature)
                    .is_ok()
            })
        });
        if !verified {
            return Err(unauthorized());
        }
        Ok(())
    }
}
pub(crate) fn endpoint(raw: &str) -> Result<url::Url, Error> {
    let uri = url::Url::parse(raw).map_err(|_| unauthorized())?;
    if !matches!(uri.scheme(), "http" | "https")
        || uri.host_str().is_none()
        || !uri.username().is_empty()
        || uri.password().is_some()
        || uri.fragment().is_some()
    {
        return Err(unauthorized());
    }
    Ok(uri)
}
pub(crate) async fn fetch(client: &reqwest::Client, raw: &str) -> Result<Value, Error> {
    let mut response = client
        .get(endpoint(raw)?)
        .send()
        .await
        .map_err(|_| unauthorized())?;
    if !response.status().is_success() {
        return Err(unauthorized());
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| unauthorized())? {
        if body.len() + chunk.len() > 1024 * 1024 {
            return Err(unauthorized());
        }
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&body).map_err(|_| unauthorized())
}
