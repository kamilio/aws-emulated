use super::*;
use base64::{Engine, engine::general_purpose::STANDARD as BASE64};
use hmac::{Hmac, Mac};
use kafka_protocol::messages::{SaslAuthenticateRequest, SaslHandshakeRequest};
use sha2::{Digest, Sha512};
use tokio::net::TcpStream;

pub(super) fn validate(ctx: &Context, doc: &Value, brokers: &[Value]) -> Result<(), Error> {
    let access = match doc.get("SourceAccessConfigurations") {
        None => &[][..],
        Some(value) => value
            .as_array()
            .ok_or_else(|| invalid("SourceAccessConfigurations must be an array"))?
            .as_slice(),
    };
    if access.len() > 1 || access.iter().any(|v| v["Type"] != "SASL_SCRAM_512_AUTH") {
        return Err(Error::unsupported(
            "MSK source authentication other than one SASL_SCRAM_512_AUTH secret",
        ));
    }
    if let Some(access) = access.first() {
        if !cfg!(feature = "secretsmanager") {
            return Err(Error::unsupported(
                "MSK SCRAM source authentication requires Secrets Manager",
            ));
        }
        let secret = required(access, "URI")?;
        let prefix = format!(
            "arn:{}:secretsmanager:{}:{}:secret:",
            ctx.partition(),
            ctx.region,
            ctx.account
        );
        if secret.strip_prefix(&prefix).is_none_or(str::is_empty) {
            return Err(invalid(
                "SCRAM credentials must be a secret ARN in the function account and region",
            ));
        }
    }
    let fields: &[&str] = if access.is_empty() {
        &["backend", "backend_tls", "backend_iam"]
    } else {
        &["backend_scram"]
    };
    if brokers
        .iter()
        .any(|v| fields.iter().all(|k| v[*k].is_null()))
    {
        return Err(invalid(
            "MSK cluster has no listener for the mapping authentication",
        ));
    }
    Ok(())
}

pub(super) fn credentials(
    store: &Store,
    ctx: &Context,
    doc: &Value,
) -> Result<Option<(String, String)>, Error> {
    let Some(secret) = doc["SourceAccessConfigurations"][0]["URI"].as_str() else {
        return Ok(None);
    };
    #[cfg(feature = "secretsmanager")]
    {
        let value = crate::secretsmanager::handle(
            store,
            ctx,
            "GetSecretValue",
            &json!({"SecretId":secret}),
        )?;
        let invalid_secret =
            || invalid("SCRAM secret must contain nonempty username and password fields");
        let data: Value =
            serde_json::from_str(value["SecretString"].as_str().ok_or_else(invalid_secret)?)
                .map_err(|_| invalid_secret())?;
        let username = match &data["username"] {
            Value::String(v) => v.clone(),
            Value::Number(v) => v.to_string(),
            _ => return Err(invalid_secret()),
        };
        let password = match &data["password"] {
            Value::String(v) => v.clone(),
            Value::Bool(v) => v.to_string(),
            _ => return Err(invalid_secret()),
        };
        if username.trim().is_empty()
            || password.trim().is_empty()
            || username.chars().any(char::is_control)
        {
            return Err(invalid_secret());
        }
        Ok(Some((username, password)))
    }
    #[cfg(not(feature = "secretsmanager"))]
    {
        let _ = (store, ctx, secret);
        Err(Error::unsupported(
            "MSK SCRAM source authentication requires Secrets Manager",
        ))
    }
}

fn failure() -> Error {
    Error::new(
        "KafkaAuthenticationFailed",
        "MSK SCRAM authentication failed",
    )
}
fn mac(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = Hmac::<Sha512>::new_from_slice(key).expect("HMAC key");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}
async fn exchange(socket: &mut TcpStream, message: String) -> Result<String, Error> {
    let response = wire::exchange(
        socket,
        "aws-emulated-lambda",
        1,
        SaslAuthenticateRequest::default().with_auth_bytes(message.into_bytes().into()),
    )
    .await?;
    if response.error_code != 0 {
        return Err(Error::new(
            "KafkaAuthenticationFailed",
            format!(
                "MSK SCRAM authentication failed: broker code {}",
                response.error_code
            ),
        ));
    }
    String::from_utf8(response.auth_bytes.to_vec()).map_err(|_| failure())
}
// RFC 5802 with SHA-512: the broker proves it knows the same salted password.
// Credentials remain in memory and are never copied into mapping state or logs.
pub(super) async fn authenticate(
    socket: &mut TcpStream,
    username: &str,
    password: &str,
) -> Result<(), Error> {
    let response = wire::exchange(
        socket,
        "aws-emulated-lambda",
        1,
        SaslHandshakeRequest::default().with_mechanism("SCRAM-SHA-512".into()),
    )
    .await?;
    if response.error_code != 0
        || !response
            .mechanisms
            .iter()
            .any(|v| v.as_str() == "SCRAM-SHA-512")
    {
        return Err(failure());
    }
    let nonce = uuid::Uuid::new_v4().simple().to_string();
    let username = username.replace('=', "=3D").replace(',', "=2C");
    let first = format!("n={username},r={nonce}");
    let server = exchange(socket, format!("n,,{first}"))
        .await
        .map_err(|error| {
            Error::new(
                "KafkaAuthenticationFailed",
                format!("{} (challenge)", error.message),
            )
        })?;
    let mut fields = std::collections::BTreeMap::new();
    for field in server.split(',') {
        let (name, value) = field.split_once('=').ok_or_else(failure)?;
        if fields.insert(name, value).is_some() {
            return Err(failure());
        }
    }
    if fields.contains_key("m") {
        return Err(failure());
    }
    let server_nonce = fields.get("r").ok_or_else(failure)?;
    if !server_nonce.starts_with(&nonce) || server_nonce.len() <= nonce.len() {
        return Err(failure());
    }
    let salt = BASE64
        .decode(fields.get("s").ok_or_else(failure)?)
        .map_err(|_| failure())?;
    let iterations: u32 = fields
        .get("i")
        .ok_or_else(failure)?
        .parse()
        .map_err(|_| failure())?;
    if !(4096..=1_000_000).contains(&iterations) {
        return Err(failure());
    }
    let mut salted = [0_u8; 64];
    ring::pbkdf2::derive(
        ring::pbkdf2::PBKDF2_HMAC_SHA512,
        std::num::NonZeroU32::new(iterations).expect("iterations"),
        &salt,
        password.as_bytes(),
        &mut salted,
    );
    let key = mac(&salted, b"Client Key");
    let final_message = format!("c=biws,r={server_nonce}");
    let auth = format!("{first},{server},{final_message}");
    let signature = mac(&Sha512::digest(&key), auth.as_bytes());
    let proof: Vec<u8> = key.iter().zip(signature).map(|(a, b)| a ^ b).collect();
    let response = exchange(
        socket,
        format!("{final_message},p={}", BASE64.encode(proof)),
    )
    .await
    .map_err(|error| {
        Error::new(
            "KafkaAuthenticationFailed",
            format!("{} (proof)", error.message),
        )
    })?;
    let verifier = response.strip_prefix("v=").ok_or_else(failure)?;
    let verifier = BASE64.decode(verifier).map_err(|_| failure())?;
    let mut expected =
        Hmac::<Sha512>::new_from_slice(&mac(&salted, b"Server Key")).expect("HMAC key");
    expected.update(auth.as_bytes());
    expected.verify_slice(&verifier).map_err(|_| failure())
}
