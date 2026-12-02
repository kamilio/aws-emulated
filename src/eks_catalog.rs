//! Persisted Kubernetes public signing keys, available to STS without the EKS runtime.
use crate::{Error, Store};
use rusqlite::OptionalExtension;
use serde_json::{Value, json};

pub(crate) fn keys(store: &Store, issuer: &str) -> Result<Option<Value>, Error> {
    let db = store.lock()?;
    let exists: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='eks_clusters')",
        [],
        |row| row.get(0),
    )?;
    if !exists {
        return Ok(None);
    }
    let row: Option<(String, Option<String>)> = db.query_row(
        "SELECT json_extract(document,'$.status'),json_extract(internal,'$.oidcKeys') FROM eks_clusters WHERE json_extract(document,'$.identity.oidc.issuer')=?1",
        [issuer], |row| Ok((row.get(0)?, row.get(1)?)),
    ).optional()?;
    row.map(|(status, keys)| {
        if status != "ACTIVE" {
            return Ok(json!({"keys":[]}));
        }
        keys.map(|keys| serde_json::from_str(&keys).map_err(Into::into))
            .unwrap_or_else(|| Ok(json!({"keys":[]})))
    })
    .transpose()
}

#[cfg(all(feature = "sts", feature = "discovery"))]
pub(crate) fn native_issuer(raw: &str) -> bool {
    let Ok(url) = url::Url::parse(raw) else {
        return false;
    };
    // EKS advertises persistent loopback endpoints from this reserved local range.
    url.scheme() == "https"
        && url.port() == Some(6443)
        && matches!(url.host(), Some(url::Host::Ipv4(ip)) if ip.octets()[..2] == [127, 208])
        && url.origin().ascii_serialization() == raw
}
