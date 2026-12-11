use super::{
    Context, Error, Key, STANDARD, Store, Value, algorithm, decode, json, load_public, remove_expired,
    required, usable, validation,
};
use base64::Engine;
use rand::rngs::OsRng;
use rsa::{Oaep, RsaPrivateKey, pkcs8::DecodePrivateKey, traits::PublicKeyParts};
use sha1::Sha1;
use sha2::Sha256;

/// Public requests snapshot their selected keys before doing cryptographic work.
pub(super) fn handle(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "Encrypt" {
        let algorithm = algorithm(input, "EncryptionAlgorithm")?;
        let plaintext = decode(input, "Plaintext")?;
        if plaintext.is_empty() || plaintext.len() > 4096 {
            return Err(validation("Plaintext must contain 1 to 4096 bytes"));
        }
        let key = {
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            remove_expired(&tx)?;
            let key = load_public(&tx, ctx, required(input, "KeyId")?)?;
            super::authorization::check_key(&tx, ctx, action, input, &key)?;
            tx.commit()?;
            key
        };
        let blob = super::encrypt(&key, &plaintext, input.get("EncryptionContext"), algorithm)?;
        return Ok(
            json!({"CiphertextBlob":STANDARD.encode(blob),"KeyId":key.metadata["Arn"],"EncryptionAlgorithm":algorithm}),
        );
    }
    if input.get("Recipient").is_some() {
        return Err(Error::unsupported("KMS enclave recipients"));
    }
    let source_algorithm = algorithm(
        input,
        if action == "Decrypt" {
            "EncryptionAlgorithm"
        } else {
            "SourceEncryptionAlgorithm"
        },
    )?;
    let blob = decode(input, "CiphertextBlob")?;
    if blob.is_empty() || blob.len() > 6144 {
        return Err(validation("CiphertextBlob must contain 1 to 6144 bytes"));
    }
    let (source, target) = {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        remove_expired(&tx)?;
        let key = super::public_decryption_key(
            &tx,
            ctx,
            &blob,
            input[if action == "Decrypt" {
                "KeyId"
            } else {
                "SourceKeyId"
            }]
            .as_str(),
            source_algorithm,
        )?;
        let target = if action == "ReEncrypt" {
            Some(load_public(&tx, ctx, required(input, "DestinationKeyId")?)?)
        } else {
            None
        };
        if let Some(target) = &target {
            let mut request = input.clone();
            request["EncryptionContext"] = input["SourceEncryptionContext"].clone();
            request["KeyId"] = input["SourceKeyId"].clone();
            request["EncryptionAlgorithm"] = input["SourceEncryptionAlgorithm"].clone();
            request["ReEncryptOnSameKey"] = json!(key.id == target.id);
            super::authorization::check_key(&tx, ctx, "ReEncryptFrom", &request, &key)?;
            request["EncryptionContext"] = input["DestinationEncryptionContext"].clone();
            request["KeyId"] = input["DestinationKeyId"].clone();
            request["EncryptionAlgorithm"] = input["DestinationEncryptionAlgorithm"].clone();
            super::authorization::check_key(&tx, ctx, "ReEncryptTo", &request, target)?;
        } else {
            super::authorization::check_key(&tx, ctx, action, input, &key)?;
        }
        tx.commit()?;
        (key, target)
    };
    let plaintext = super::decrypt_payload(
        &source,
        &blob,
        input.get(if action == "Decrypt" {
            "EncryptionContext"
        } else {
            "SourceEncryptionContext"
        }),
        source_algorithm,
    )?;
    if action == "Decrypt" {
        return Ok(
            json!({"KeyId":source.metadata["Arn"],"Plaintext":STANDARD.encode(plaintext),"EncryptionAlgorithm":source_algorithm}),
        );
    }
    let destination_algorithm = algorithm(input, "DestinationEncryptionAlgorithm")?;
    let target = target.expect("re-encryption target");
    let ciphertext = super::encrypt(
        &target,
        &plaintext,
        input.get("DestinationEncryptionContext"),
        destination_algorithm,
    )?;
    Ok(
        json!({"CiphertextBlob":STANDARD.encode(ciphertext),"SourceKeyId":source.metadata["Arn"],"KeyId":target.metadata["Arn"],"SourceEncryptionAlgorithm":source_algorithm,"DestinationEncryptionAlgorithm":destination_algorithm}),
    )
}

pub(super) const ALGORITHMS: [&str; 2] = ["RSAES_OAEP_SHA_1", "RSAES_OAEP_SHA_256"];

pub(super) fn supports(spec: &str) -> bool {
    matches!(spec, "RSA_2048" | "RSA_3072" | "RSA_4096")
}

fn private_key(
    key: &Key,
    context: Option<&Value>,
    algorithm: &str,
) -> Result<RsaPrivateKey, Error> {
    usable(key)?;
    if key.metadata["KeyUsage"] != "ENCRYPT_DECRYPT"
        || !key.metadata["KeySpec"].as_str().is_some_and(supports)
        || !ALGORITHMS.contains(&algorithm)
    {
        return Err(Error::new(
            "InvalidKeyUsageException",
            "The encryption algorithm is incompatible with the key",
        ));
    }
    if context.is_some_and(|value| !value.as_object().is_some_and(|map| map.is_empty())) {
        return Err(validation(
            "EncryptionContext is not supported with asymmetric keys",
        ));
    }
    RsaPrivateKey::from_pkcs8_der(&key.material)
        .map_err(|_| Error::internal("Invalid stored RSA key"))
}

pub(super) fn encrypt(
    key: &Key,
    plaintext: &[u8],
    context: Option<&Value>,
    algorithm: &str,
) -> Result<Vec<u8>, Error> {
    if key.metadata["KeySpec"] == "SM2" {
        return super::sm2::encrypt(key, plaintext, context, algorithm);
    }
    let public = private_key(key, context, algorithm)?.to_public_key();
    let digest_bytes = if algorithm == "RSAES_OAEP_SHA_1" {
        20
    } else {
        32
    };
    let max = public.size() - 2 * digest_bytes - 2;
    if plaintext.len() > max {
        return Err(validation(&format!(
            "The key and algorithm accept at most {max} plaintext bytes"
        )));
    }
    let ciphertext = if algorithm == "RSAES_OAEP_SHA_1" {
        public.encrypt(&mut OsRng, Oaep::new::<Sha1>(), plaintext)
    } else {
        public.encrypt(&mut OsRng, Oaep::new::<Sha256>(), plaintext)
    };
    ciphertext.map_err(|_| Error::internal("RSA encryption failed"))
}

pub(super) fn decrypt(
    key: &Key,
    ciphertext: &[u8],
    context: Option<&Value>,
    algorithm: &str,
) -> Result<Vec<u8>, Error> {
    if key.metadata["KeySpec"] == "SM2" {
        return super::sm2::decrypt(key, ciphertext, context, algorithm);
    }
    let private = private_key(key, context, algorithm)?;
    let plaintext = if algorithm == "RSAES_OAEP_SHA_1" {
        private.decrypt_blinded(&mut OsRng, Oaep::new::<Sha1>(), ciphertext)
    } else {
        private.decrypt_blinded(&mut OsRng, Oaep::new::<Sha256>(), ciphertext)
    };
    plaintext.map_err(|_| Error::new("InvalidCiphertextException", "RSA ciphertext is invalid"))
}
