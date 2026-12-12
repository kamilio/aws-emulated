use super::*;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use std::time::Duration;

/// Validate an OIDC JWT against a registered local provider and issue role credentials.
/// Network discovery runs outside the database transaction; provider/trust state is checked again before issuance.
pub async fn assume_role_with_web_identity(
    store: &Store,
    ctx: &Context,
    input: &Value,
) -> Result<Value, Error> {
    assume_inner(
        store,
        ctx,
        input,
        #[cfg(feature = "discovery")]
        None,
    )
    .await
}

#[cfg(feature = "discovery")]
pub async fn assume_role_with_web_identity_discovered(
    store: &Store,
    ctx: &Context,
    input: &Value,
    services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    assume_inner(store, ctx, input, services).await
}

async fn assume_inner(
    store: &Store,
    ctx: &Context,
    input: &Value,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    for (key, _) in input
        .as_object()
        .ok_or_else(|| invalid("Invalid Query parameters"))?
    {
        if key == "ProviderId" {
            return Err(Error::unsupported(
                "Web identity OAuth access tokens",
            ));
        }
    }
    let role_arn = required(input, "RoleArn")?;
    // Unsigned web identity requests carry no signing region at a shared local endpoint.
    let partition = role_arn
        .split(':')
        .nth(1)
        .filter(|p| matches!(*p, "aws" | "aws-cn" | "aws-us-gov"))
        .ok_or_else(|| invalid("Invalid RoleArn partition"))?;
    let name = required(input, "RoleSessionName")?;
    valid_name(name, 64)?;
    let duration = duration(input, 3600, 43200)?;
    let token = required(input, "WebIdentityToken")?;
    if token.len() > 20000 {
        return Err(bad_token("Token exceeds 20000 bytes"));
    }
    let parts: Vec<_> = token.split('.').collect();
    if parts.len() != 3 {
        return Err(bad_token("Expected a signed JWT"));
    }
    let header: Value =
        serde_json::from_slice(&decode(parts[0])?).map_err(|_| bad_token("Invalid JWT header"))?;
    let claims: Value =
        serde_json::from_slice(&decode(parts[1])?).map_err(|_| bad_token("Invalid JWT claims"))?;
    if !header.is_object()
        || !claims.is_object()
        || header
            .get("crit")
            .is_some_and(|v| v.as_array().is_none_or(|v| !v.is_empty()))
    {
        return Err(bad_token("Unsupported JWT header or claims"));
    }
    let issuer = claims["iss"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| bad_token("Missing issuer"))?;
    let provider_name = issuer
        .strip_prefix("https://")
        .or_else(|| issuer.strip_prefix("http://"))
        .ok_or_else(|| bad_token("Invalid issuer"))?;
    let subject = claims["sub"]
        .as_str()
        .filter(|s| (1..=255).contains(&s.len()))
        .ok_or_else(|| bad_token("Invalid subject"))?;
    let audiences = claims
        .get("aud")
        .map(strings)
        .transpose()
        .map_err(|_| bad_token("Invalid audience"))?
        .filter(|v| !v.is_empty() && v.iter().all(|v| !v.is_empty()))
        .ok_or_else(|| bad_token("Missing audience"))?;
    let azp = claims
        .get("azp")
        .map(|v| {
            v.as_str()
                .filter(|v| !v.is_empty())
                .ok_or_else(|| bad_token("Invalid authorized party"))
        })
        .transpose()?;
    let audience = if let Some(azp) = azp {
        azp
    } else if audiences.len() == 1 {
        &audiences[0]
    } else {
        return Err(bad_token("Multiple audiences require an authorized party"));
    };
    valid_time(&claims)?;
    let source_identity = claims
        .get("https://aws.amazon.com/source_identity")
        .map(|v| {
            v.as_str()
                .ok_or_else(|| bad_token("Invalid source identity"))
        })
        .transpose()?;
    if let Some(source) = source_identity {
        valid_name(source, 64)?;
        if source.starts_with("aws:") {
            return Err(invalid("Source identity cannot start with aws:"));
        }
    }
    if claims.get("https://aws.amazon.com/tags").is_some() {
        return Err(Error::unsupported("Web identity session tags"));
    }
    let (account, _) = role_name(partition, role_arn)?;
    let provider_arn = format!("arn:{partition}:iam::{account}:oidc-provider/{provider_name}");
    #[cfg(feature = "discovery")]
    let remote_iam = {
        let db = store.lock()?;
        if remote_role(&db, role_arn)? && services.is_none() {
            return Err(Error::new(
                "ServiceDisabled",
                "This role requires IAM service discovery",
            ));
        }
        if discovered::uses_remote_catalog(&db, role_arn)? {
            services
        } else {
            None
        }
    };
    #[cfg(not(feature = "discovery"))]
    if remote_role(&*store.lock()?, role_arn)? {
        return Err(Error::new(
            "ServiceDisabled",
            "This role requires IAM service discovery",
        ));
    }
    #[cfg(feature = "discovery")]
    let mut owner = ctx.clone();
    #[cfg(feature = "discovery")]
    {
        owner.account = account.into();
        // Unsigned STS calls have no signing region. IAM is global within each partition.
        if owner.partition() != partition {
            owner.region = match partition {
                "aws-cn" => "cn-north-1",
                "aws-us-gov" => "us-gov-west-1",
                _ => "us-east-1",
            }
            .into();
        }
    }
    #[cfg(feature = "discovery")]
    let snapshot = if let Some(services) = remote_iam {
        Some(discovered::web_identity(services, &owner, role_arn, &provider_arn).await?)
    } else {
        None
    };
    #[cfg(not(feature = "discovery"))]
    let snapshot: Option<(Value, Value)> = None;
    let (role, provider) = if let Some(snapshot) = snapshot {
        snapshot
    } else {
        let db = store.lock()?;
        (
            role(&db, partition, role_arn)?,
            provider(&db, &provider_arn, issuer, audience)?,
        )
    };
    validate_provider(&provider, issuer, audience)?;
    if duration > role["MaxSessionDuration"].as_i64().unwrap_or(3600) {
        return Err(invalid(
            "DurationSeconds exceeds the role maximum session duration",
        ));
    }
    let (keys, key_source) = keys(
        store,
        ctx,
        issuer,
        #[cfg(feature = "discovery")]
        services,
    )
    .await?;
    verify(
        &header,
        &keys,
        format!("{}.{}", parts[0], parts[1]).as_bytes(),
        &decode(parts[2])?,
    )?;
    valid_time(&claims)?;
    #[cfg(feature = "discovery")]
    let verified = session_policy::verify_remote(&owner, input, services, remote_iam.is_some()).await?;
    #[cfg(not(feature = "discovery"))]
    let verified = false;
    // Read IAM again after potentially slow discovery/signature/policy verification.
    #[cfg(feature = "discovery")]
    let current = if let Some(services) = remote_iam {
        Some(discovered::web_identity(services, &owner, role_arn, &provider_arn).await?)
    } else {
        None
    };
    #[cfg(not(feature = "discovery"))]
    let current: Option<(Value, Value)> = None;
    valid_time(&claims)?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let (role, current_provider) = if let Some(current) = current {
        current
    } else {
        (
            super::role(&tx, partition, role_arn)?,
            self::provider(&tx, &provider_arn, issuer, audience)?,
        )
    };
    validate_provider(&current_provider, issuer, audience)?;
    if current_provider != provider {
        return Err(bad_token("Provider changed during token validation; retry"));
    }
    if duration > role["MaxSessionDuration"].as_i64().unwrap_or(3600) {
        return Err(invalid(
            "DurationSeconds exceeds the role maximum session duration",
        ));
    }
    let mut condition_claims = json!({"sub":subject,"aud":audience,"oaud":audiences});
    for field in ["amr", "email"] {
        if let Some(value) = claims.get(field) {
            strings(value).map_err(|_| bad_token("Invalid condition claim"))?;
            condition_claims[field] = value.clone();
        }
    }
    let source = json!({"Federated":provider_arn,"WebIdentityIssuer":provider_name,"WebIdentityClaims":condition_claims});
    let identity = json!({});
    trust(
        &role,
        ctx,
        &identity,
        &source,
        input,
        "sts:AssumeRoleWithWebIdentity",
        source_identity,
    )?;
    if source_identity.is_some() {
        trust(
            &role,
            ctx,
            &identity,
            &source,
            input,
            "sts:SetSourceIdentity",
            source_identity,
        )?;
    }
    let arn = format!(
        "arn:{}:sts::{account}:assumed-role/{}/{name}",
        partition,
        required(&role, "RoleName")?
    );
    let user_id = format!("{}:{name}", required(&role, "RoleId")?);
    let principal_tags: BTreeMap<_, _> = role["Tags"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|tag| Some((tag["Key"].as_str()?, tag["Value"].as_str()?)))
        .collect();
    let mut session = json!({"Account":account,"Partition":partition,"Status":"Active","Arn":arn,"UserId":user_id,"RoleArn":role_arn,"SessionType":"Role","PrincipalTags":principal_tags,"SessionTags":{},"TransitiveTagKeys":[]});
    if let Some(source) = source_identity {
        session["SourceIdentity"] = json!(source);
    }
    #[cfg(feature = "discovery")]
    if remote_iam.is_some() {
        tx.execute(
            "INSERT OR IGNORE INTO sts_remote_roles(arn) VALUES(?1)",
            [role_arn],
        )?;
    }
    if let Some(service) = key_source {
        tx.execute(
            "INSERT OR IGNORE INTO sts_issuer_sources(issuer,service) VALUES(?1,?2)",
            params![issuer, service],
        )?;
    }
    session_policy::apply(&tx, input, &mut session, verified)?;
    let credentials = issue(&tx, &mut session, duration)?;
    tx.commit()?;
    let mut result = json!({"Credentials":credentials,"AssumedRoleUser":{"Arn":arn,"AssumedRoleId":user_id},"SubjectFromWebIdentityToken":subject,"Audience":audience,"Provider":issuer,"PackedPolicySize":0});
    // AWS's packed binary format is private; do not invent a percentage for supplied policies.
    if session.get("SessionPolicy").is_some() || session.get("SessionPolicyArns").is_some() {
        result.as_object_mut().expect("response").remove("PackedPolicySize");
    }
    if let Some(source) = source_identity {
        result["SourceIdentity"] = json!(source);
    }
    Ok(result)
}
fn provider(db: &Connection, arn: &str, issuer: &str, audience: &str) -> Result<Value, Error> {
    let exists: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='iam_oidc_providers')",[],|r|r.get(0))?;
    let doc: Option<String> = if exists {
        db.query_row(
            "SELECT document FROM iam_oidc_providers WHERE arn=?1",
            [arn],
            |r| r.get(0),
        )
        .optional()?
    } else {
        None
    };
    let doc: Value = serde_json::from_str(&doc.ok_or_else(|| {
        bad_token("No registered OpenID Connect provider for this role account")
    })?)?;
    validate_provider(&doc, issuer, audience)?;
    Ok(doc)
}
fn validate_provider(doc: &Value, issuer: &str, audience: &str) -> Result<(), Error> {
    if doc["Issuer"] != issuer
        || !doc["ClientIDList"]
            .as_array()
            .is_some_and(|v| v.iter().any(|v| v == audience))
    {
        return Err(bad_token(
            "Issuer or audience does not match the registered provider",
        ));
    }
    Ok(())
}
fn valid_time(claims: &Value) -> Result<(), Error> {
    let now = chrono::Utc::now().timestamp_millis() as f64 / 1000.0;
    let exp = claims["exp"]
        .as_f64()
        .filter(|v| v.is_finite())
        .ok_or_else(|| bad_token("Missing token expiration"))?;
    if exp <= now {
        return Err(Error::new(
            "ExpiredToken",
            "The web identity token has expired",
        ));
    }
    // Issuers may run on another host; expiration remains strict above.
    for field in ["nbf", "iat"] {
        if claims
            .get(field)
            .is_some_and(|v| v.as_f64().is_none_or(|v| !v.is_finite() || v > now + 5.0))
        {
            return Err(bad_token("Token is not yet valid"));
        }
    }
    Ok(())
}
fn decode(value: &str) -> Result<Vec<u8>, Error> {
    URL_SAFE_NO_PAD
        .decode(value)
        .map_err(|_| bad_token("Invalid JWT encoding"))
}
fn bad_token(message: &str) -> Error {
    Error::new("InvalidIdentityToken", message)
}
fn verify(header: &Value, keys: &Value, message: &[u8], signature: &[u8]) -> Result<(), Error> {
    let kid = header["kid"]
        .as_str()
        .filter(|v| !v.is_empty() && v.len() <= 256)
        .ok_or_else(|| bad_token("Missing signing key ID"))?;
    let algorithm = header["alg"]
        .as_str()
        .ok_or_else(|| bad_token("Missing signing algorithm"))?;
    if !matches!(
        algorithm,
        "RS256" | "RS384" | "RS512" | "ES256" | "ES384" | "ES512"
    ) {
        return Err(bad_token("Unsupported signing algorithm"));
    }
    let verified = keys["keys"].as_array().is_some_and(|keys| {
        keys.iter().any(|key| {
            if key["kid"] != kid
                || key.get("alg").is_some_and(|v| v != algorithm)
                || key.get("use").is_some_and(|v| v != "sig")
                || key.get("key_ops").is_some_and(|v| {
                    v.as_array()
                        .is_none_or(|v| !v.iter().any(|v| v == "verify"))
                })
            {
                return false;
            }
            if algorithm.starts_with("RS") && key["kty"] == "RSA" {
                let (Some(n), Some(e)) = (
                    key["n"].as_str().and_then(|v| decode(v).ok()),
                    key["e"].as_str().and_then(|v| decode(v).ok()),
                ) else {
                    return false;
                };
                let algorithm = match algorithm {
                    "RS256" => &ring::signature::RSA_PKCS1_2048_8192_SHA256,
                    "RS384" => &ring::signature::RSA_PKCS1_2048_8192_SHA384,
                    _ => &ring::signature::RSA_PKCS1_2048_8192_SHA512,
                };
                ring::signature::RsaPublicKeyComponents { n: &n, e: &e }
                    .verify(algorithm, message, signature)
                    .is_ok()
            } else if algorithm.starts_with("ES") && key["kty"] == "EC" {
                let (curve, size) = match algorithm {
                    "ES256" => ("P-256", 32),
                    "ES384" => ("P-384", 48),
                    _ => ("P-521", 66),
                };
                if key["crv"] != curve {
                    return false;
                }
                let (Some(x), Some(y)) = (
                    key["x"].as_str().and_then(|v| decode(v).ok()),
                    key["y"].as_str().and_then(|v| decode(v).ok()),
                ) else {
                    return false;
                };
                if x.len() != size || y.len() != size || signature.len() != size * 2 {
                    return false;
                }
                let mut point = vec![4];
                point.extend(x);
                point.extend(y);
                if algorithm == "ES512" {
                    use p521::ecdsa::{Signature, VerifyingKey, signature::Verifier};
                    match (
                        VerifyingKey::from_sec1_bytes(&point),
                        Signature::from_slice(signature),
                    ) {
                        (Ok(key), Ok(signature)) => key.verify(message, &signature).is_ok(),
                        _ => false,
                    }
                } else {
                    let algorithm = if algorithm == "ES256" {
                        &ring::signature::ECDSA_P256_SHA256_FIXED
                    } else {
                        &ring::signature::ECDSA_P384_SHA384_FIXED
                    };
                    ring::signature::UnparsedPublicKey::new(algorithm, &point)
                        .verify(message, signature)
                        .is_ok()
                }
            } else {
                false
            }
        })
    });
    if !verified {
        return Err(bad_token("JWT signature verification failed"));
    }
    Ok(())
}
async fn keys(
    store: &Store,
    _ctx: &Context,
    issuer: &str,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<(Value, Option<String>), Error> {
    let source: Option<String> = store
        .lock()?
        .query_row(
            "SELECT service FROM sts_issuer_sources WHERE issuer=?1",
            [issuer],
            |row| row.get(0),
        )
        .optional()?;
    if source.as_deref().is_none_or(|value| value == "local") {
        if let Some(keys) = crate::cognito_catalog::keys(store, issuer)? {
            return Ok((keys, Some("local".into())));
        }
        if let Some(keys) = crate::eks_catalog::keys(store, issuer)? {
            return Ok((keys, Some("local".into())));
        }
        if source.is_some() {
            return Err(bad_token("The local signing-key issuer no longer exists"));
        }
    }
    #[cfg(feature = "discovery")]
    if let Some(services) = services {
        if let Some((keys, service)) =
            discovered::signing_keys(store, services, _ctx, issuer, source.as_deref()).await?
        {
            return Ok((keys, Some(service)));
        }
    }
    if source.is_some() {
        return Err(Error::new(
            "ServiceDisabled",
            "This signing-key issuer requires service discovery",
        ));
    }
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()
        .map_err(|_| bad_token("Could not initialize identity provider client"))?;
    let discovery = fetch(
        &client,
        &format!(
            "{}/.well-known/openid-configuration",
            issuer.trim_end_matches('/')
        ),
    )
    .await?;
    if discovery["issuer"] != issuer {
        return Err(bad_token("Discovery issuer does not match"));
    }
    let uri = discovery["jwks_uri"]
        .as_str()
        .ok_or_else(|| bad_token("Missing JWKS endpoint"))?;
    let keys = fetch(&client, uri).await?;
    if keys["keys"]
        .as_array()
        .is_none_or(|v| v.is_empty() || v.len() > 200)
    {
        return Err(bad_token("Invalid signing key set"));
    }
    Ok((keys, None))
}
async fn fetch(client: &reqwest::Client, raw: &str) -> Result<Value, Error> {
    let url = url::Url::parse(raw).map_err(|_| bad_token("Invalid identity endpoint"))?;
    let loopback = url.host_str().is_some_and(|host| {
        host == "localhost"
            || host
                .trim_matches(['[', ']'])
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback())
    });
    if url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
        || (url.scheme() != "https" && !(url.scheme() == "http" && loopback))
    {
        return Err(bad_token(
            "Identity endpoints require HTTPS or loopback HTTP",
        ));
    }
    let mut response = client.get(url).send().await.map_err(|_| {
        Error::new(
            "IDPCommunicationError",
            "Could not reach the identity provider",
        )
    })?;
    if !response.status().is_success() {
        return Err(Error::new(
            "IDPCommunicationError",
            "Identity provider returned an unsuccessful response",
        ));
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| {
        Error::new(
            "IDPCommunicationError",
            "Could not read the identity provider response",
        )
    })? {
        if body.len() + chunk.len() > 1024 * 1024 {
            return Err(bad_token("Identity provider response is too large"));
        }
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&body).map_err(|_| bad_token("Invalid identity provider JSON"))
}
