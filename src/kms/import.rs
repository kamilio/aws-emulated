use super::{
    Context, Error, Key, STANDARD, Store, Value, decode, json, load, mutable, now, params, random,
    remove_expired, required, validation,
};
use base64::Engine;
use rand::rngs::OsRng;
use rsa::{
    Oaep, RsaPrivateKey,
    pkcs8::{DecodePrivateKey, EncodePublicKey},
    traits::{PrivateKeyParts, PublicKeyParts},
};
use rusqlite::{Connection, OptionalExtension};
use sha1::Sha1;
use sha2::{Digest, Sha256};

pub(super) fn supported(spec: &str) -> Result<(), Error> {
    if spec == "SYMMETRIC_DEFAULT"
        || super::mac::algorithm(spec).is_some()
        || super::encryption::supports(spec)
        || matches!(
            spec,
            "ECC_NIST_P256" | "ECC_NIST_P384" | "ECC_NIST_P521" | "ECC_SECG_P256K1"
        )
    {
        Ok(())
    } else {
        Err(Error::new(
            "UnsupportedOperationException",
            "Importing this KMS key spec",
        ))
    }
}

fn external(key: &Key) -> Result<(), Error> {
    if key.metadata["Origin"] != "EXTERNAL" {
        return Err(Error::new(
            "UnsupportedOperationException",
            "Import operations require EXTERNAL origin",
        ));
    }
    Ok(())
}

fn key_id(input: &Value) -> Result<&str, Error> {
    let id = required(input, "KeyId")?;
    if id.is_empty() || id.len() > 2048 {
        return Err(validation("KeyId must contain 1 to 2048 characters"));
    }
    if id.starts_with("alias/") || id.contains(":alias/") {
        return Err(Error::new(
            "InvalidArnException",
            "Import operations require a key ID or key ARN",
        ));
    }
    Ok(id)
}

fn clear(db: &Connection, key: &mut Key) -> Result<(), Error> {
    key.material.clear();
    let metadata = key.metadata.as_object_mut().expect("key metadata");
    metadata.remove("ExpirationModel");
    metadata.remove("ValidTo");
    metadata.remove("CurrentKeyMaterialId");
    if metadata["KeyState"] != "PendingDeletion" {
        metadata.insert("KeyState".into(), json!("PendingImport"));
        metadata.insert("Enabled".into(), json!(false));
    }
    db.execute(
        "UPDATE kms_keys SET metadata=?2, material=X'' WHERE id=?1",
        params![key.id, key.metadata.to_string()],
    )?;
    Ok(())
}

// All consumers load through this path, including S3 and other embedded services.
pub(super) fn expire(db: &Connection, key: &mut Key) -> Result<(), Error> {
    if key.metadata["Origin"] == "EXTERNAL"
        && key.metadata["ValidTo"]
            .as_f64()
            .is_some_and(|date| date <= now())
    {
        clear(db, key)?;
    }
    Ok(())
}

fn parameters_allowed(key: &Key, algorithm: &str, spec: &str) -> Result<(), Error> {
    external(key)?;
    mutable(key)?;
    match spec {
        "RSA_2048" | "RSA_3072" | "RSA_4096" => {}
        "SM2" => {
            return Err(Error::new(
                "UnsupportedOperationException",
                "SM2 wrapping keys",
            ));
        }
        _ => return Err(validation("Invalid WrappingKeySpec")),
    }
    match algorithm {
        "RSAES_OAEP_SHA_1"
        | "RSAES_OAEP_SHA_256"
        | "RSA_AES_KEY_WRAP_SHA_1"
        | "RSA_AES_KEY_WRAP_SHA_256" => {}
        "RSAES_PKCS1_V1_5" | "SM2PKE" => {
            return Err(Error::new(
                "UnsupportedOperationException",
                "This wrapping algorithm",
            ));
        }
        _ => return Err(validation("Invalid WrappingAlgorithm")),
    }
    let target = key.metadata["KeySpec"].as_str().expect("key spec");
    let hybrid = algorithm.starts_with("RSA_AES_");
    if (super::encryption::supports(target) && !hybrid)
        || ((target == "SYMMETRIC_DEFAULT" || super::mac::algorithm(target).is_some()) && hybrid)
        || (target == "ECC_NIST_P521" && spec == "RSA_2048" && !hybrid)
    {
        return Err(Error::new(
            "UnsupportedOperationException",
            "The wrapping algorithm and key spec cannot wrap this material",
        ));
    }
    Ok(())
}

fn get_parameters(store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let id = key_id(input)?;
    let algorithm = required(input, "WrappingAlgorithm")?;
    let spec = required(input, "WrappingKeySpec")?;
    {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        super::authorization::check(&tx, ctx, "GetParametersForImport", input)?;
        remove_expired(&tx)?;
        parameters_allowed(&load(&tx, ctx, id)?, algorithm, spec)?;
        tx.commit()?;
    }
    // Generate outside both the database mutex and the async executor.
    let private = super::signing::generate(spec)?;
    let public = RsaPrivateKey::from_pkcs8_der(&private)
        .map_err(|_| Error::internal("Invalid generated import key"))?
        .to_public_key()
        .to_public_key_der()
        .map_err(|_| Error::internal("Cannot encode import key"))?;
    let token = random(32)?;
    let expires = now() + 86400.;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    super::authorization::check(&tx, ctx, "GetParametersForImport", input)?;
    remove_expired(&tx)?;
    let key = load(&tx, ctx, id)?;
    parameters_allowed(&key, algorithm, spec)?;
    tx.execute(
        "DELETE FROM kms_import_tokens WHERE key_id=?1 AND expires<=?2",
        params![key.id, now()],
    )?;
    tx.execute("INSERT INTO kms_import_tokens(token,key_id,private_key,algorithm,expires) VALUES(?1,?2,?3,?4,?5)", params![token,key.id,private,algorithm,expires])?;
    tx.commit()?;
    Ok(
        json!({"KeyId":key.metadata["Arn"],"PublicKey":STANDARD.encode(public.as_bytes()),"ImportToken":STANDARD.encode(token),"ParametersValidTo":expires}),
    )
}

fn token_parameters(db: &Connection, key: &Key, token: &[u8]) -> Result<(Vec<u8>, String), Error> {
    let row = db.query_row("SELECT private_key,algorithm,expires FROM kms_import_tokens WHERE key_id=?1 AND token=?2", params![key.id,token], |r| Ok((r.get::<_,Vec<u8>>(0)?,r.get::<_,String>(1)?,r.get::<_,f64>(2)?)))
        .optional()?.ok_or_else(|| Error::new("InvalidImportTokenException", "The import token does not belong to this key"))?;
    if row.2 <= now() {
        return Err(Error::new(
            "ExpiredImportTokenException",
            "The import parameters have expired",
        ));
    }
    Ok((row.0, row.1))
}

fn unwrap(private: &[u8], algorithm: &str, encrypted: &[u8]) -> Result<Vec<u8>, Error> {
    let invalid = || {
        Error::new(
            "InvalidCiphertextException",
            "Cannot unwrap imported key material",
        )
    };
    let key = RsaPrivateKey::from_pkcs8_der(private).map_err(|_| invalid())?;
    let hybrid = algorithm.starts_with("RSA_AES_");
    let rsa_bytes = if hybrid {
        encrypted.get(..key.size()).ok_or_else(invalid)?
    } else {
        encrypted
    };
    let padding = if algorithm.ends_with("SHA_256") {
        Oaep::new::<Sha256>()
    } else {
        Oaep::new::<Sha1>()
    };
    let material = key
        .decrypt_blinded(&mut OsRng, padding, rsa_bytes)
        .map_err(|_| invalid())?;
    if !hybrid {
        return Ok(material);
    }
    let aes: [u8; 32] = material.try_into().map_err(|_| invalid())?;
    let wrapped = &encrypted[key.size()..];
    if wrapped.len() < 16 || wrapped.len() % 8 != 0 {
        return Err(invalid());
    }
    aes_kw::KekAes256::from(aes)
        .unwrap_with_padding_vec(wrapped)
        .map_err(|_| invalid())
}

fn validate_material(spec: &str, material: &[u8]) -> Result<(), Error> {
    let invalid = || {
        Error::new(
            "IncorrectKeyMaterialException",
            "The imported material does not match the key spec",
        )
    };
    if spec == "SYMMETRIC_DEFAULT" {
        return if material.len() == 32 {
            Ok(())
        } else {
            Err(invalid())
        };
    }
    if let Some((_, size)) = super::mac::algorithm(spec) {
        return if material.len() == size {
            Ok(())
        } else {
            Err(invalid())
        };
    }
    if super::encryption::supports(spec) {
        let key = RsaPrivateKey::from_pkcs8_der(material).map_err(|_| invalid())?;
        key.validate().map_err(|_| invalid())?;
        if key.n().bits() != spec[4..].parse::<usize>().expect("RSA size")
            || key.primes().len() != 2
        {
            return Err(invalid());
        }
        return Ok(());
    }
    let valid = match spec {
        "ECC_NIST_P256" => p256::SecretKey::from_pkcs8_der(material).is_ok(),
        "ECC_NIST_P384" => p384::SecretKey::from_pkcs8_der(material).is_ok(),
        "ECC_NIST_P521" => p521::SecretKey::from_pkcs8_der(material).is_ok(),
        "ECC_SECG_P256K1" => k256::SecretKey::from_pkcs8_der(material).is_ok(),
        _ => false,
    };
    if valid { Ok(()) } else { Err(invalid()) }
}

fn expiration(input: &Value) -> Result<(&str, Option<f64>), Error> {
    let model = input["ExpirationModel"]
        .as_str()
        .unwrap_or("KEY_MATERIAL_EXPIRES");
    match model {
        "KEY_MATERIAL_EXPIRES" => {
            let date = input["ValidTo"]
                .as_f64()
                .ok_or_else(|| validation("ValidTo is required for expiring material"))?;
            if date <= now() || date > now() + 365. * 86400. {
                return Err(validation(
                    "ValidTo must be in the future and no more than 365 days away",
                ));
            }
            Ok((model, Some(date)))
        }
        "KEY_MATERIAL_DOES_NOT_EXPIRE" if input.get("ValidTo").is_none() => Ok((model, None)),
        "KEY_MATERIAL_DOES_NOT_EXPIRE" => Err(validation(
            "ValidTo must be omitted for nonexpiring material",
        )),
        _ => Err(validation("Invalid ExpirationModel")),
    }
}

fn material_id(db: &Connection, key: &Key) -> Result<Option<String>, Error> {
    Ok(db
        .query_row(
            "SELECT material_id FROM kms_imported_material WHERE key_id=?1",
            [&key.id],
            |r| r.get(0),
        )
        .optional()?)
}

pub(super) fn handle(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "GetParametersForImport" {
        return get_parameters(store, ctx, input);
    }
    let id = key_id(input)?;
    if action == "DeleteImportedKeyMaterial" {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        super::authorization::check(&tx, ctx, action, input)?;
        remove_expired(&tx)?;
        let mut key = load(&tx, ctx, id)?;
        external(&key)?;
        let fingerprint = material_id(&tx, &key)?;
        if let Some(requested) = input.get("KeyMaterialId") {
            if key.metadata["KeySpec"] != "SYMMETRIC_DEFAULT" {
                return Err(validation("KeyMaterialId requires a symmetric key"));
            }
            if requested.as_str() != fingerprint.as_deref() || fingerprint.is_none() {
                return Err(Error::new(
                    "NotFoundException",
                    "The key material was not found",
                ));
            }
        }
        clear(&tx, &mut key)?;
        tx.commit()?;
        let mut result = json!({"KeyId":key.metadata["Arn"]});
        if key.metadata["KeySpec"] == "SYMMETRIC_DEFAULT"
            && let Some(fingerprint) = fingerprint
        {
            result["KeyMaterialId"] = json!(fingerprint);
        }
        return Ok(result);
    }
    let token = decode(input, "ImportToken")?;
    let encrypted = decode(input, "EncryptedKeyMaterial")?;
    if token.is_empty() || token.len() > 6144 || encrypted.is_empty() || encrypted.len() > 6144 {
        return Err(validation(
            "ImportToken and EncryptedKeyMaterial must contain 1 to 6144 bytes",
        ));
    }
    expiration(input)?;
    if input.get("KeyMaterialDescription").is_some() {
        return Err(Error::new(
            "UnsupportedOperationException",
            "Imported material descriptions",
        ));
    }
    let (key, (private, algorithm)) = {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        super::authorization::check(&tx, ctx, action, input)?;
        remove_expired(&tx)?;
        let key = load(&tx, ctx, id)?;
        external(&key)?;
        mutable(&key)?;
        let parameters = token_parameters(&tx, &key, &token)?;
        tx.commit()?;
        (key, parameters)
    };
    let material = unwrap(&private, &algorithm, &encrypted)?;
    validate_material(
        key.metadata["KeySpec"].as_str().expect("key spec"),
        &material,
    )?;
    let mut hash = Sha256::new();
    hash.update(key.metadata["KeyId"].as_str().expect("key ID").as_bytes());
    hash.update(&material);
    let fingerprint = format!("{:x}", hash.finalize());
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    super::authorization::check(&tx, ctx, action, input)?;
    remove_expired(&tx)?;
    let mut key = load(&tx, ctx, id)?;
    external(&key)?;
    mutable(&key)?;
    token_parameters(&tx, &key, &token)?;
    let previous = material_id(&tx, &key)?;
    let symmetric = key.metadata["KeySpec"] == "SYMMETRIC_DEFAULT";
    if !symmetric && (input.get("ImportType").is_some() || input.get("KeyMaterialId").is_some()) {
        return Err(validation(
            "ImportType and KeyMaterialId require a symmetric key",
        ));
    }
    let kind = input["ImportType"]
        .as_str()
        .unwrap_or(if previous.is_some() {
            "EXISTING_KEY_MATERIAL"
        } else {
            "NEW_KEY_MATERIAL"
        });
    match kind {
        "NEW_KEY_MATERIAL" if input.get("KeyMaterialId").is_some() => {
            return Err(validation("New material cannot specify KeyMaterialId"));
        }
        "NEW_KEY_MATERIAL" if previous.is_some() => {
            return Err(Error::new(
                "UnsupportedOperationException",
                "Multiple imported materials and on-demand rotation",
            ));
        }
        "EXISTING_KEY_MATERIAL" if previous.is_none() => {
            return Err(Error::new(
                "IncorrectKeyMaterialException",
                "No material has been imported into this key",
            ));
        }
        "NEW_KEY_MATERIAL" | "EXISTING_KEY_MATERIAL" => {}
        _ => return Err(validation("Invalid ImportType")),
    }
    if previous.as_ref().is_some_and(|old| old != &fingerprint)
        || input
            .get("KeyMaterialId")
            .is_some_and(|id| id.as_str() != Some(&fingerprint))
    {
        return Err(Error::new(
            "IncorrectKeyMaterialException",
            "Reimport must use the original key material",
        ));
    }
    let (model, date) = expiration(input)?;
    key.metadata["ExpirationModel"] = json!(model);
    if let Some(date) = date {
        key.metadata["ValidTo"] = json!(date);
    } else {
        key.metadata
            .as_object_mut()
            .expect("metadata")
            .remove("ValidTo");
    }
    if key.metadata["KeyState"] == "PendingImport" {
        key.metadata["KeyState"] = json!("Enabled");
        key.metadata["Enabled"] = json!(true);
    }
    if symmetric {
        key.metadata["CurrentKeyMaterialId"] = json!(fingerprint);
    }
    tx.execute("INSERT INTO kms_imported_material(key_id,material_id) VALUES(?1,?2) ON CONFLICT(key_id) DO UPDATE SET material_id=excluded.material_id", params![key.id,fingerprint])?;
    tx.execute(
        "UPDATE kms_keys SET metadata=?2,material=?3 WHERE id=?1",
        params![key.id, key.metadata.to_string(), material],
    )?;
    tx.commit()?;
    let mut result = json!({"KeyId":key.metadata["Arn"]});
    if symmetric {
        result["KeyMaterialId"] = json!(fingerprint);
    }
    Ok(result)
}
