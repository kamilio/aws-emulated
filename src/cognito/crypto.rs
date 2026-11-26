use super::*;
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use ring::{
    pbkdf2,
    rand::{SecureRandom, SystemRandom},
    signature,
};
use rsa::{pkcs8::EncodePrivateKey, traits::PublicKeyParts};
use std::num::NonZeroU32;

pub(super) fn random() -> Result<String, Error> {
    let mut bytes = [0; 32];
    SystemRandom::new()
        .fill(&mut bytes)
        .map_err(|_| Error::internal("Random generation failed"))?;
    Ok(URL_SAFE_NO_PAD.encode(bytes))
}
pub(super) fn digest(value: &str) -> String {
    URL_SAFE_NO_PAD.encode(ring::digest::digest(
        &ring::digest::SHA256,
        value.as_bytes(),
    ))
}
pub(super) fn password(password: &str) -> Result<Value, Error> {
    let mut salt = [0; 32];
    SystemRandom::new()
        .fill(&mut salt)
        .map_err(|_| Error::internal("Random generation failed"))?;
    let mut hash = [0; 32];
    pbkdf2::derive(
        pbkdf2::PBKDF2_HMAC_SHA256,
        NonZeroU32::new(600_000).expect("iterations"),
        &salt,
        password.as_bytes(),
        &mut hash,
    );
    Ok(json!({"salt":STANDARD.encode(salt),"hash":STANDARD.encode(hash)}))
}
pub(super) fn verify_password(password: &str, saved: &Value) -> bool {
    let Some(salt) = saved["salt"].as_str().and_then(|v| STANDARD.decode(v).ok()) else {
        return false;
    };
    let Some(hash) = saved["hash"].as_str().and_then(|v| STANDARD.decode(v).ok()) else {
        return false;
    };
    pbkdf2::verify(
        pbkdf2::PBKDF2_HMAC_SHA256,
        NonZeroU32::new(600_000).expect("iterations"),
        &salt,
        password.as_bytes(),
        &hash,
    )
    .is_ok()
}
pub(super) fn secret_hash(
    client: &Value,
    username: &str,
    supplied: Option<&str>,
) -> Result<(), Error> {
    if let Some(secret) = client["ClientSecret"].as_str() {
        let supplied = supplied
            .and_then(|v| STANDARD.decode(v).ok())
            .ok_or_else(|| denied("Client secret hash is required"))?;
        let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, secret.as_bytes());
        ring::hmac::verify(
            &key,
            format!("{username}{}", required(client, "ClientId")?).as_bytes(),
            &supplied,
        )
        .map_err(|_| denied("Invalid client secret hash"))?;
    } else if supplied.is_some() {
        return Err(denied("This client has no secret"));
    }
    Ok(())
}
pub(super) fn key(db: &Connection, ctx: &Context, pool: &str, usage: &str) -> Result<Value, Error> {
    let mut internal = private(db, ctx, "pool", pool)?;
    if internal["signingKeys"].get(usage).is_none() {
        let key = rsa::RsaPrivateKey::new(&mut rand::thread_rng(), 2048)
            .map_err(|_| Error::internal("Cognito signing key generation failed"))?;
        let pkcs8 = key
            .to_pkcs8_der()
            .map_err(|_| Error::internal("Cognito key encoding failed"))?;
        internal["signingKeys"][usage] = json!({"private":STANDARD.encode(pkcs8.as_bytes()),"public":{"kty":"RSA","use":"sig","alg":"RS256","kid":uuid::Uuid::new_v4().to_string(),"n":URL_SAFE_NO_PAD.encode(key.n().to_bytes_be()),"e":URL_SAFE_NO_PAD.encode(key.e().to_bytes_be())}});
        save_private(db, ctx, "pool", pool, &internal)?;
    }
    let keys = internal["signingKeys"]
        .as_object()
        .expect("signing keys")
        .values()
        .map(|key| key["public"].clone())
        .collect::<Vec<_>>();
    db.execute("INSERT INTO cognito_issuers(issuer,pool_id,jwks) VALUES (?1,?2,?3) ON CONFLICT(issuer) DO UPDATE SET jwks=excluded.jwks",params![crate::cognito_catalog::issuer(&ctx.region,pool),pool,json!({"keys":keys}).to_string()])?;
    Ok(internal["signingKeys"][usage].clone())
}
pub(super) fn sign(key: &Value, claims: &Value) -> Result<String, Error> {
    let pkcs8 = STANDARD
        .decode(required(key, "private")?)
        .map_err(|_| Error::internal("Invalid saved Cognito signing key"))?;
    let pair = signature::RsaKeyPair::from_pkcs8(&pkcs8)
        .map_err(|_| Error::internal("Invalid saved Cognito signing key"))?;
    let header = json!({"alg":"RS256","kid":key["public"]["kid"],"typ":"JWT"});
    let message = format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(header.to_string()),
        URL_SAFE_NO_PAD.encode(claims.to_string())
    );
    let mut signature = vec![0; pair.public().modulus_len()];
    pair.sign(
        &signature::RSA_PKCS1_SHA256,
        &SystemRandom::new(),
        message.as_bytes(),
        &mut signature,
    )
    .map_err(|_| Error::internal("Cognito token signing failed"))?;
    Ok(format!("{message}.{}", URL_SAFE_NO_PAD.encode(signature)))
}
pub(super) fn decode(token: &str) -> Result<(Value, Value, String, Vec<u8>), Error> {
    if token.len() > 64 * 1024 {
        return Err(denied("Invalid access token"));
    }
    let parts = token.split('.').collect::<Vec<_>>();
    if parts.len() != 3 {
        return Err(denied("Invalid access token"));
    }
    let parse = |value: &str| -> Result<Value, Error> {
        let bytes = URL_SAFE_NO_PAD
            .decode(value)
            .map_err(|_| denied("Invalid access token"))?;
        serde_json::from_slice(&bytes).map_err(|_| denied("Invalid access token"))
    };
    let header = parse(parts[0])?;
    if header["alg"] != "RS256" || header.get("crit").is_some() {
        return Err(denied("Invalid token algorithm"));
    }
    let signature = URL_SAFE_NO_PAD
        .decode(parts[2])
        .map_err(|_| denied("Invalid token signature"))?;
    Ok((
        header,
        parse(parts[1])?,
        format!("{}.{}", parts[0], parts[1]),
        signature,
    ))
}
pub(super) fn verify(
    header: &Value,
    message: &str,
    signature: &[u8],
    key: &Value,
) -> Result<(), Error> {
    if header["kid"] != key["kid"] {
        return Err(denied("Unknown token signing key"));
    }
    let decode = |name| -> Result<Vec<u8>, Error> {
        URL_SAFE_NO_PAD
            .decode(required(key, name)?)
            .map_err(|_| Error::internal("Invalid saved public key"))
    };
    let n = decode("n")?;
    let e = decode("e")?;
    signature::RsaPublicKeyComponents { n: &n, e: &e }
        .verify(
            &signature::RSA_PKCS1_2048_8192_SHA256,
            message.as_bytes(),
            signature,
        )
        .map_err(|_| denied("Invalid token signature"))
}
