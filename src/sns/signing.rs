use super::*;
use chrono::Datelike;
use rsa::{
    RsaPrivateKey,
    pkcs8::{DecodePrivateKey, EncodePrivateKey},
};

pub const CERTIFICATE_PREFIX: &str = "/_aws/sns/SimpleNotificationService-";

fn crypto(error: impl std::fmt::Display) -> Error {
    Error::internal(format!("SNS signing failed: {error}"))
}

pub fn initialize(store: &Store) -> Result<(), Error> {
    {
        let db = store.lock()?;
        let ready: bool =
            db.query_row("SELECT EXISTS(SELECT 1 FROM sns_signing_key)", [], |row| {
                row.get(0)
            })?;
        if ready {
            return Ok(());
        }
    }
    // Key generation must not hold the state mutex or block the async executor.
    let private = RsaPrivateKey::new(&mut rand::rngs::OsRng, 2048).map_err(crypto)?;
    let der = private.to_pkcs8_der().map_err(crypto)?;
    let key = rcgen::KeyPair::from_pkcs8_der_and_sign_algo(
        &der.as_bytes().into(),
        &rcgen::PKCS_RSA_SHA256,
    )
    .map_err(crypto)?;
    let mut params = rcgen::CertificateParams::default();
    params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "aws-emulated SNS signing");
    let year = chrono::Utc::now().year();
    params.not_before = rcgen::date_time_ymd(year, 1, 1);
    params.not_after = rcgen::date_time_ymd(year + 10, 1, 1);
    params.key_usages = vec![rcgen::KeyUsagePurpose::DigitalSignature];
    let certificate = params.self_signed(&key).map_err(crypto)?;
    let fingerprint = format!("{:x}", Sha256::digest(certificate.der()));
    let db = store.lock()?;
    db.execute(
        "INSERT OR IGNORE INTO sns_signing_key(id,private_key,certificate,fingerprint) VALUES(1,?1,?2,?3)",
        params![der.as_bytes(), certificate.pem(), fingerprint],
    )?;
    Ok(())
}

pub(super) fn sign(
    db: &Connection,
    endpoint: &str,
    version: &str,
    protocol: &str,
    envelope: &mut Value,
) -> Result<(), Error> {
    let fields: &[&str] = match envelope["Type"].as_str() {
        Some("Notification") => &[
            "Message",
            "MessageId",
            "Subject",
            "Timestamp",
            "TopicArn",
            "Type",
        ],
        Some("SubscriptionConfirmation" | "UnsubscribeConfirmation") => &[
            "Message",
            "MessageId",
            "SubscribeURL",
            "Timestamp",
            "Token",
            "TopicArn",
            "Type",
        ],
        _ => return Err(invalid("Unknown SNS message type")),
    };
    let mut canonical = String::new();
    for field in fields {
        if *field == "Subject" && envelope.get(*field).is_none_or(Value::is_null) {
            continue;
        }
        canonical.push_str(field);
        canonical.push('\n');
        canonical.push_str(
            envelope[*field]
                .as_str()
                .ok_or_else(|| invalid(format!("Missing SNS signing field {field}")))?,
        );
        canonical.push('\n');
    }
    let (key, fingerprint): (Vec<u8>, String) = db.query_row(
        "SELECT private_key,fingerprint FROM sns_signing_key WHERE id=1",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    let key = RsaPrivateKey::from_pkcs8_der(&key).map_err(crypto)?;
    let signature = match version {
        "1" => key.sign(
            rsa::Pkcs1v15Sign::new::<sha1::Sha1>(),
            &sha1::Sha1::digest(canonical.as_bytes()),
        ),
        "2" => key.sign(
            rsa::Pkcs1v15Sign::new::<Sha256>(),
            &Sha256::digest(canonical.as_bytes()),
        ),
        _ => return Err(invalid("SignatureVersion must be 1 or 2")),
    }
    .map_err(crypto)?;
    envelope["SignatureVersion"] = json!(version);
    envelope["Signature"] = json!(STANDARD.encode(signature));
    envelope[if protocol == "lambda" {
        "SigningCertUrl"
    } else {
        "SigningCertURL"
    }] = json!(format!(
        "{}{CERTIFICATE_PREFIX}{fingerprint}.pem",
        endpoint.trim_end_matches('/')
    ));
    Ok(())
}

/// Return the public signing certificate addressed by its SHA-256 fingerprint.
pub fn certificate(store: &Store, path: &str) -> Result<String, Error> {
    let fingerprint = path
        .strip_prefix(CERTIFICATE_PREFIX)
        .and_then(|v| v.strip_suffix(".pem"))
        .ok_or_else(not_found)?;
    let db = store.lock()?;
    db.query_row(
        "SELECT certificate FROM sns_signing_key WHERE fingerprint=?1",
        [fingerprint],
        |row| row.get(0),
    )
    .optional()?
    .ok_or_else(not_found)
}
