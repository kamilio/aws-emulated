use super::*;
use base64::{
    Engine, alphabet,
    engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig},
};
use p256::ecdsa::signature::hazmat::PrehashVerifier;
use rsa::pkcs8::DecodePublicKey;
use sha1::Digest;
use std::{
    collections::BTreeMap,
    net::{IpAddr, Ipv4Addr},
};

fn denied(message: &str) -> Error {
    error("AccessDenied", message, StatusCode::FORBIDDEN)
}
pub(super) fn parameter(name: &str) -> bool {
    matches!(
        name,
        "Expires" | "Policy" | "Signature" | "Key-Pair-Id" | "Hash-Algorithm"
    )
}
pub(super) fn app_query(query: &str) -> String {
    query
        .split('&')
        .filter(|pair| {
            let name = pair.split('=').next().unwrap_or_default();
            !url::form_urlencoded::parse(format!("{name}=").as_bytes())
                .next()
                .is_some_and(|(k, _)| parameter(&k))
        })
        .collect::<Vec<_>>()
        .join("&")
}
fn decode(value: &str) -> Result<Vec<u8>, Error> {
    GeneralPurpose::new(
        &alphabet::STANDARD,
        GeneralPurposeConfig::new().with_decode_padding_mode(DecodePaddingMode::Indifferent),
    )
    .decode(value.replace('-', "+").replace('_', "=").replace('~', "/"))
    .map_err(|_| denied("Invalid CloudFront base64"))
}
fn verify_signature(
    pem: &str,
    algorithm: &str,
    policy: &[u8],
    signature: &[u8],
) -> Result<(), Error> {
    let digest = match algorithm {
        "SHA1" => sha1::Sha1::digest(policy).to_vec(),
        "SHA256" => sha2::Sha256::digest(policy).to_vec(),
        _ => return Err(denied("Unsupported CloudFront hash algorithm")),
    };
    let valid = if let Ok(key) = rsa::RsaPublicKey::from_public_key_pem(pem.trim()) {
        key.verify(
            if algorithm == "SHA1" {
                rsa::Pkcs1v15Sign::new::<sha1::Sha1>()
            } else {
                rsa::Pkcs1v15Sign::new::<sha2::Sha256>()
            },
            &digest,
            signature,
        )
        .is_ok()
    } else if let Ok(key) = p256::ecdsa::VerifyingKey::from_public_key_pem(pem.trim()) {
        p256::ecdsa::Signature::from_der(signature)
            .is_ok_and(|sig| key.verify_prehash(&digest, &sig).is_ok())
    } else {
        false
    };
    if valid {
        Ok(())
    } else {
        Err(denied("Signature does not match the policy"))
    }
}
fn resource_matches(pattern: &str, resource: &str) -> bool {
    if pattern == "*" {
        return true;
    }
    let Ok(actual) = resource.parse::<Uri>() else {
        return false;
    };
    let (Some(scheme), Some(authority)) = (actual.scheme_str(), actual.authority()) else {
        return false;
    };
    let (protocol, rest) = match pattern.split_once("://") {
        Some(v) => v,
        None if pattern.starts_with('*') => ("*", pattern),
        _ => return false,
    };
    if !matches!(protocol, "http" | "https" | "*") {
        return false;
    }
    let (domain, path) = rest
        .split_once('/')
        .map(|(d, p)| (d, Some(p)))
        .unwrap_or((rest, None));
    if domain.is_empty()
        || !serving::matches(protocol, &scheme.to_ascii_lowercase())
        || !serving::matches(
            &domain.to_ascii_lowercase(),
            &authority.as_str().to_ascii_lowercase(),
        )
    {
        return false;
    }
    if path.is_none() && domain.ends_with('*') {
        return true;
    }
    let path = format!("/{}", path.unwrap_or_default());
    let (path, query) = path
        .split_once('?')
        .map(|(p, q)| (p, Some(q)))
        .unwrap_or((&path, None));
    if !serving::matches(path, actual.path()) {
        return false;
    }
    match query {
        Some(q) => actual.query().is_some_and(|v| serving::matches(q, v)),
        None => actual.query().is_none() || path.ends_with('*'),
    }
}
fn ip_matches(ip: Option<IpAddr>, cidr: &str) -> bool {
    let Some(IpAddr::V4(ip)) = ip else {
        return false;
    };
    let Some((network, bits)) = cidr.split_once('/') else {
        return false;
    };
    let Ok(network) = network.parse::<Ipv4Addr>() else {
        return false;
    };
    if bits.is_empty() || !bits.bytes().all(|b| b.is_ascii_digit()) {
        return false;
    }
    let Ok(bits) = bits.parse::<u32>() else {
        return false;
    };
    if bits > 32 {
        return false;
    }
    let mask = u32::MAX.checked_shl(32 - bits).unwrap_or(0);
    u32::from(ip) & mask == u32::from(network) & mask
}
fn enforce(
    policy: &[u8],
    resource: &str,
    ip: Option<IpAddr>,
    signed_url: bool,
    custom: bool,
) -> Result<(), Error> {
    let value: Value =
        serde_json::from_slice(policy).map_err(|_| denied("Malformed policy document"))?;
    let statements = value["Statement"]
        .as_array()
        .filter(|s| s.len() == 1)
        .ok_or_else(|| denied("Policy must contain exactly one statement"))?;
    let statement = &statements[0];
    if let Some(pattern) = statement.get("Resource") {
        let pattern = pattern
            .as_str()
            .ok_or_else(|| denied("Invalid policy resource"))?;
        if (!signed_url && !pattern.starts_with("http://") && !pattern.starts_with("https://"))
            || !(if custom {
                resource_matches(pattern, resource)
            } else {
                pattern == resource
            })
        {
            return Err(denied(
                "The policy resource does not match the requested resource",
            ));
        }
    }
    let conditions = &statement["Condition"];
    let expires = conditions["DateLessThan"]["AWS:EpochTime"]
        .as_i64()
        .ok_or_else(|| denied("Policy is missing a valid DateLessThan condition"))?;
    let now = chrono::Utc::now().timestamp();
    if now >= expires {
        return Err(denied("The signed request has expired"));
    }
    if let Some(start) = conditions.get("DateGreaterThan") {
        let start = start["AWS:EpochTime"]
            .as_i64()
            .ok_or_else(|| denied("Invalid DateGreaterThan condition"))?;
        if now <= start {
            return Err(denied("The signed request is not yet valid"));
        }
    }
    if let Some(condition) = conditions.get("IpAddress")
        && !condition["AWS:SourceIp"]
            .as_str()
            .is_some_and(|cidr| ip_matches(ip, cidr))
    {
        return Err(denied("Source IP is not permitted by the policy"));
    }
    Ok(())
}
#[allow(clippy::too_many_arguments)]
pub(super) fn verify(
    db: &Connection,
    ctx: &Context,
    groups: &Value,
    uri: &Uri,
    headers: &HeaderMap,
    raw_path: &str,
    https: bool,
    host: &str,
    ip: Option<IpAddr>,
) -> Result<(), Error> {
    let mut query = BTreeMap::new();
    for (k, v) in url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes()) {
        if parameter(&k) && query.insert(k.into_owned(), v.into_owned()).is_some() {
            return Err(denied("Duplicate CloudFront signing parameter"));
        }
    }
    let signed_url = !query.is_empty();
    let mut cookies = BTreeMap::new();
    if !signed_url {
        for value in headers
            .get_all("cookie")
            .iter()
            .filter_map(|v| v.to_str().ok())
            .flat_map(|v| v.split(';'))
        {
            if let Some((name, value)) = value.trim().split_once('=')
                && let Some(name) = name.strip_prefix("CloudFront-")
                && parameter(name)
                && cookies
                    .insert(name.to_owned(), value.trim().to_owned())
                    .is_some()
            {
                return Err(denied("Duplicate CloudFront signing cookie"));
            }
        }
    }
    let values = if signed_url { &query } else { &cookies };
    let key = values
        .get("Key-Pair-Id")
        .ok_or_else(|| denied("Missing CloudFront signature"))?;
    let signature = values
        .get("Signature")
        .ok_or_else(|| denied("Missing CloudFront signature"))?;
    let pem = keys::trusted_pem(db, ctx, groups, key).map_err(|e| {
        if e.status == StatusCode::NOT_FOUND {
            denied("Unknown trusted key")
        } else {
            e
        }
    })?;
    let query = app_query(uri.query().unwrap_or_default());
    let resource = format!(
        "{}://{host}{raw_path}{}",
        if https { "https" } else { "http" },
        if query.is_empty() {
            String::new()
        } else {
            format!("?{query}")
        }
    );
    let policy = match (values.get("Policy"), values.get("Expires")) {
        (Some(policy), None) => decode(policy)?,
        (None, Some(expires)) => {
            let expires: i64 = expires
                .parse()
                .map_err(|_| denied("Invalid Expires value"))?;
            format!("{{\"Statement\":[{{\"Resource\":{},\"Condition\":{{\"DateLessThan\":{{\"AWS:EpochTime\":{expires}}}}}}}]}}",serde_json::to_string(&resource)?).into_bytes()
        }
        _ => return Err(denied("Supply exactly one of Policy or Expires")),
    };
    verify_signature(
        &pem,
        values
            .get("Hash-Algorithm")
            .map(String::as_str)
            .unwrap_or("SHA1"),
        &policy,
        &decode(signature)?,
    )?;
    enforce(
        &policy,
        &resource,
        ip,
        signed_url,
        values.contains_key("Policy"),
    )
}
