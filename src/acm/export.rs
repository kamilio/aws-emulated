use tokio_rustls::rustls::pki_types::{PrivateKeyDer, pem::PemObject};
use super::*;
use rand::RngCore;

pub(super) fn certificate(store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let arn = required(input, "CertificateArn")?;
    let passphrase = STANDARD
        .decode(required(input, "Passphrase")?)
        .map_err(|_| invalid("Invalid Passphrase encoding"))?;
    if !(4..=128).contains(&passphrase.len())
        || passphrase
            .iter()
            .any(|byte| !byte.is_ascii() || b"#$%".contains(byte))
    {
        return Err(invalid(
            "Passphrase must contain 4 to 128 ASCII bytes excluding #, $, and %",
        ));
    }
    // Take a copy of the immutable issued key before doing expensive key derivation.
    let mut material = {
        let db = store.lock()?;
        let (doc, material, _) = load(&db, ctx, arn)?;
        let doc = describe(&db, ctx, doc)?;
        if doc["Type"] != "AMAZON_ISSUED" || doc["Options"]["Export"] != "ENABLED" {
            return Err(invalid("Certificate was not created with export enabled"));
        }
        if doc["Status"] != "ISSUED" {
            return Err(Error::new(
                "ResourceNotFoundException",
                "An issued certificate was not found",
            ));
        }
        material
    };
    let der = PrivateKeyDer::from_pem_slice(required(&material, "PrivateKey")?.as_bytes())
        .map_err(|_| Error::internal("Invalid stored private key"))?;
    let private = pkcs8::PrivateKeyInfo::try_from(der.secret_der())
        .map_err(|_| Error::internal("Invalid stored PKCS8 private key"))?;
    let mut salt = [0u8; 16];
    let mut iv = [0u8; 16];
    rand::rngs::OsRng
        .try_fill_bytes(&mut salt)
        .and_then(|()| rand::rngs::OsRng.try_fill_bytes(&mut iv))
        .map_err(|_| Error::internal("Private key encryption randomness failed"))?;
    let parameters = pkcs8::pkcs5::pbes2::Parameters::pbkdf2_sha256_aes256cbc(100_000, &salt, &iv)
        .map_err(|_| Error::internal("Private key encryption parameters failed"))?;
    let encrypted = private
        .encrypt_with_params(parameters, &passphrase)
        .map_err(|_| Error::internal("Private key encryption failed"))?;
    let pem = encrypted
        .to_pem("ENCRYPTED PRIVATE KEY", pkcs8::LineEnding::LF)
        .map_err(|_| Error::internal("Private key PEM encoding failed"))?;
    material["PrivateKey"] = json!(pem.as_str());
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    // Preserve concurrent option/tag updates, and do not return a deleted certificate.
    let (mut doc, _, _) = load(&tx, ctx, arn)?;
    doc["Exported"] = json!(true);
    tx.execute(
        "UPDATE acm_certificates SET document=?1 WHERE account=?2 AND region=?3 AND arn=?4",
        params![doc.to_string(), ctx.account, ctx.region, arn],
    )?;
    tx.commit()?;
    Ok(material)
}
