//! Public Cognito issuer keys shared with JWT consumers, including reduced builds.
#[cfg(any(
    feature = "cognito",
    feature = "apigatewayv2",
    feature = "apigateway",
    feature = "sts"
))]
use crate::{Error, Store};
#[cfg(any(
    feature = "cognito",
    feature = "apigatewayv2",
    feature = "apigateway",
    feature = "sts"
))]
use rusqlite::{OptionalExtension, params};
#[cfg(any(
    feature = "cognito",
    feature = "apigatewayv2",
    feature = "apigateway",
    feature = "sts"
))]
use serde_json::{Value, json};

pub(crate) fn issuer(region: &str, pool: &str) -> String {
    format!(
        "https://cognito-idp.{region}.amazonaws.com{}/{pool}",
        if region.starts_with("cn-") { ".cn" } else { "" }
    )
}

#[cfg(any(
    feature = "cognito",
    feature = "apigatewayv2",
    feature = "apigateway",
    feature = "sts"
))]
pub(crate) fn keys(store: &Store, issuer_url: &str) -> Result<Option<Value>, Error> {
    let db = store.lock()?;
    let exists: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='cognito_issuers')",
        [],
        |r| r.get(0),
    )?;
    if exists {
        let keys: Option<String> = db
            .query_row(
                "SELECT jwks FROM cognito_issuers WHERE issuer=?1",
                [issuer_url],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(keys) = keys {
            return Ok(Some(serde_json::from_str(&keys)?));
        }
    }
    // Recognize pools created before token support was added without falling through to AWS.
    let exists: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='cognito_resources')",[],|r|r.get(0))?;
    if exists {
        let parsed = match url::Url::parse(issuer_url) {
            Ok(url) => url,
            Err(_) => return Ok(None),
        };
        let pool = parsed.path().trim_start_matches('/');
        let region: Option<String> = db
            .query_row(
                "SELECT region FROM cognito_resources WHERE kind='pool' AND id=?1",
                params![pool],
                |r| r.get(0),
            )
            .optional()?;
        if region.is_some_and(|region| issuer(&region, pool) == issuer_url) {
            return Ok(Some(json!({"keys":[]})));
        }
    }
    Ok(None)
}

#[cfg(any(feature = "apigatewayv2", all(feature = "sts", feature = "discovery")))]
pub(crate) fn native_issuer(raw: &str) -> bool {
    let pool = raw.rsplit('/').next().unwrap_or("");
    pool.split_once('_')
        .is_some_and(|(region, _)| issuer(region, pool) == raw)
}
