//! Envelope payloads keep data keys wrapped by their owning KMS service.
use super::*;
use aes_gcm::{
    Aes256Gcm, KeyInit,
    aead::{Aead, AeadCore, OsRng, Payload, rand_core::RngCore},
};
use zeroize::Zeroizing;

pub(super) const FIELDS: [&str; 6] = [
    "SecretString",
    "SecretBinary",
    "KmsKeyId",
    "KmsCiphertext",
    "KmsDataKey",
    "KmsPreviousKeys",
];

pub(super) fn context(arn: &str, id: &str) -> Value {
    json!({"SecretARN":arn,"SecretVersionId":id})
}

pub(super) fn set_key(secret: &mut Value, metadata: &Value) {
    secret["KmsKeyId"] = metadata["Arn"].clone();
    secret["KmsKeyManager"] = metadata["KeyManager"].clone();
}

pub(super) fn error(error: Error, encrypt: bool) -> Error {
    if error.code == "AccessDeniedException" {
        return error;
    }
    Error::new(
        if encrypt {
            "EncryptionFailure"
        } else {
            "DecryptionFailure"
        },
        error.message,
    )
}

fn plaintext(result: &Value) -> Result<Zeroizing<Vec<u8>>, Error> {
    Ok(Zeroizing::new(
        STANDARD
            .decode(required(result, "Plaintext")?)
            .map_err(|_| Error::internal("Invalid KMS plaintext encoding"))?,
    ))
}

pub(super) fn seal(arn: &str, id: &str, value: &Value, key: &Value) -> Result<Value, Error> {
    let plaintext = plaintext(key)?;
    let cipher = Aes256Gcm::new_from_slice(&plaintext)
        .map_err(|_| Error::internal("Invalid KMS data key length"))?;
    let nonce = Aes256Gcm::generate_nonce(&mut OsRng);
    let mut ciphertext = nonce.to_vec();
    ciphertext.extend(
        cipher
            .encrypt(
                &nonce,
                Payload {
                    msg: &serde_json::to_vec(value)?,
                    aad: &serde_json::to_vec(&context(arn, id))?,
                },
            )
            .map_err(|_| Error::new("EncryptionFailure", "Secret encryption failed"))?,
    );
    Ok(
        json!({"KmsKeyId":required(key,"KeyId")?,"KmsDataKey":required(key,"CiphertextBlob")?,"KmsCiphertext":STANDARD.encode(ciphertext)}),
    )
}

pub(super) fn candidates(version: &Value) -> impl Iterator<Item = &Value> {
    std::iter::once(version).chain(version["KmsPreviousKeys"].as_array().into_iter().flatten())
}

pub(super) fn decrypt_input(candidate: &Value, arn: &str, id: &str) -> Result<Value, Error> {
    Ok(json!({"KeyId":required(candidate,"KmsKeyId")?,
        "CiphertextBlob":candidate.get("KmsDataKey").unwrap_or(&candidate["KmsCiphertext"]),
        "EncryptionContext":context(arn,id)}))
}

pub(super) fn open(
    version: &Value,
    candidate: &Value,
    result: &Value,
    arn: &str,
    id: &str,
) -> Result<Value, Error> {
    let key = plaintext(result)?;
    if candidate.get("KmsDataKey").is_none() {
        return serde_json::from_slice(&key).map_err(Into::into);
    }
    let ciphertext = STANDARD
        .decode(
            candidate
                .get("KmsCiphertext")
                .unwrap_or(&version["KmsCiphertext"])
                .as_str()
                .ok_or_else(|| Error::internal("Missing secret ciphertext"))?,
        )
        .map_err(|_| Error::internal("Invalid stored secret ciphertext"))?;
    let cipher = Aes256Gcm::new_from_slice(&key)
        .map_err(|_| Error::internal("Invalid KMS data key length"))?;
    if ciphertext.len() < 28 {
        return Err(Error::new("DecryptionFailure", "Invalid secret envelope"));
    }
    let plaintext = Zeroizing::new(
        cipher
            .decrypt(
                ciphertext[..12].into(),
                Payload {
                    msg: &ciphertext[12..],
                    aad: &serde_json::to_vec(&context(arn, id))?,
                },
            )
            .map_err(|_| {
                Error::new("DecryptionFailure", "Secret envelope authentication failed")
            })?,
    );
    serde_json::from_slice(&plaintext).map_err(Into::into)
}

pub(super) fn replace(version: &mut Value, payload: &Value) {
    for field in FIELDS {
        version.as_object_mut().expect("version").remove(field);
        if let Some(value) = payload.get(field) {
            version[field] = value.clone();
        }
    }
}

#[cfg(feature = "kms")]
pub(super) fn validate(db: &Connection, ctx: &Context, secret: &Value) -> Result<(), Error> {
    let Some(key) = secret["KmsKeyId"].as_str() else {
        return Ok(());
    };
    let context = context(required(secret, "ARN")?, "RequestToValidateKeyAccess");
    let generated = crate::kms::secret_key_operation(
        db,
        ctx,
        "GenerateDataKey",
        &json!({"KeyId":key,"EncryptionContext":context}),
    )
    .map_err(|e| error(e, true))?;
    crate::kms::secret_key_operation(db,ctx,"Decrypt",&json!({"KeyId":generated["KeyId"],"CiphertextBlob":generated["CiphertextBlob"],"EncryptionContext":context}))
        .map_err(|e|error(e,true))?;
    Ok(())
}

// Keep earlier wrapping keys usable; only legacy direct ciphertext needs its own payload.
pub(super) fn retain_previous(version: &Value, payload: &mut Value) {
    if version.get("KmsCiphertext").is_none() {
        return;
    }
    let mut previous = Vec::new();
    for candidate in candidates(version) {
        if candidate["KmsKeyId"] == payload["KmsKeyId"] {
            continue;
        }
        let mut key = json!({"KmsKeyId":candidate["KmsKeyId"]});
        if let Some(wrapped) = candidate.get("KmsDataKey") {
            key["KmsDataKey"] = wrapped.clone();
        }
        let ciphertext = candidate
            .get("KmsCiphertext")
            .unwrap_or(&version["KmsCiphertext"]);
        if key.get("KmsDataKey").is_none() || ciphertext != &payload["KmsCiphertext"] {
            key["KmsCiphertext"] = ciphertext.clone();
        }
        if !previous
            .iter()
            .any(|old: &Value| old["KmsKeyId"] == key["KmsKeyId"])
        {
            previous.push(key);
        }
    }
    if !previous.is_empty() {
        payload["KmsPreviousKeys"] = json!(previous);
    }
}

pub(super) fn rewrapped(version: &Value, candidate: &Value, wrapped: &Value) -> Value {
    json!({"KmsKeyId":wrapped["KeyId"],"KmsDataKey":wrapped["CiphertextBlob"],
        "KmsCiphertext":candidate.get("KmsCiphertext").unwrap_or(&version["KmsCiphertext"])})
}

// Older state encrypted whole secret payloads, so upgrading it needs a fresh data key.
pub(super) fn new_data_key() -> String {
    let mut key = Zeroizing::new([0u8; 32]);
    OsRng.fill_bytes(&mut *key);
    STANDARD.encode(&*key)
}

#[cfg(feature = "kms")]
pub(super) fn rekey(
    db: &Connection,
    ctx: &Context,
    secret: &Value,
    id: &str,
    version: &Value,
) -> Result<Option<Value>, Error> {
    let arn = required(secret, "ARN")?;
    let key = required(secret, "KmsKeyId")?;
    let mut decrypted = None;
    if version.get("KmsCiphertext").is_some() {
        let mut first_error = None;
        for candidate in candidates(version) {
            match crate::kms::secret_key_operation(
                db,
                ctx,
                "Decrypt",
                &decrypt_input(candidate, arn, id)?,
            ) {
                Ok(result) => {
                    decrypted = Some((candidate, result));
                    break;
                }
                Err(error) => {
                    first_error.get_or_insert(error);
                }
            }
        }
        if decrypted.is_none() {
            let failure = first_error.expect("ciphertext candidate");
            return if failure.code == "AccessDeniedException" {
                Ok(None)
            } else {
                Err(error(failure, false))
            };
        }
    }
    let value = match &decrypted {
        Some((candidate, result)) if candidate.get("KmsDataKey").is_none() => {
            Some(open(version, candidate, result, arn, id)?)
        }
        Some(_) => None,
        None => Some(read_value(db, ctx, arn, id, version)?),
    };
    let plaintext = if value.is_some() {
        new_data_key()
    } else {
        required(&decrypted.as_ref().expect("data key").1, "Plaintext")?.to_owned()
    };
    let mut wrapped = match crate::kms::secret_key_operation(
        db,
        ctx,
        "Encrypt",
        &json!({"KeyId":key,"Plaintext":plaintext,"EncryptionContext":context(arn,id)}),
    ) {
        Ok(wrapped) => wrapped,
        Err(failure) if failure.code == "AccessDeniedException" => return Ok(None),
        Err(failure) => return Err(error(failure, true)),
    };
    let mut payload = if let Some(value) = value {
        wrapped["Plaintext"] = json!(plaintext);
        seal(arn, id, &value, &wrapped)?
    } else {
        rewrapped(version, decrypted.as_ref().expect("data key").0, &wrapped)
    };
    retain_previous(version, &mut payload);
    Ok(Some(payload))
}
