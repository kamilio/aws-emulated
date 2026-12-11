use super::{Error, Key, STANDARD, Value, decode, json, mldsa, required, usable, validation};
use base64::Engine;
use p256::ecdsa::signature::{
    Signer,
    hazmat::{PrehashSigner, PrehashVerifier},
};
use rand::rngs::OsRng;
use rsa::pkcs8::{DecodePrivateKey, EncodePrivateKey, EncodePublicKey};
use sha2::{Digest, Sha256, Sha384, Sha512};

pub(super) fn handle(
    store: &super::Store,
    ctx: &super::Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    // Snapshot the selected key before CPU-intensive parsing, signing or verification.
    let key = {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        super::remove_expired(&tx)?;
        let key = super::load_public(&tx, ctx, required(input, "KeyId")?)?;
        super::authorization::check_key(&tx, ctx, action, input, &key)?;
        tx.commit()?;
        key
    };
    match action {
        "Sign" => sign(&key, input),
        "Verify" => verify(&key, input),
        "GetPublicKey" => public_key(&key),
        _ => Err(Error::unsupported(action)),
    }
}

pub(super) fn algorithms(spec: &str) -> Option<&'static [&'static str]> {
    Some(match spec {
        "RSA_2048" | "RSA_3072" | "RSA_4096" => &[
            "RSASSA_PSS_SHA_256",
            "RSASSA_PSS_SHA_384",
            "RSASSA_PSS_SHA_512",
            "RSASSA_PKCS1_V1_5_SHA_256",
            "RSASSA_PKCS1_V1_5_SHA_384",
            "RSASSA_PKCS1_V1_5_SHA_512",
        ],
        "ECC_NIST_P256" | "ECC_SECG_P256K1" => &["ECDSA_SHA_256"],
        "ECC_NIST_P384" => &["ECDSA_SHA_384"],
        "ECC_NIST_P521" => &["ECDSA_SHA_512"],
        "ECC_NIST_EDWARDS25519" => &["ED25519_SHA_512", "ED25519_PH_SHA_512"],
        "ML_DSA_44" | "ML_DSA_65" | "ML_DSA_87" => &["ML_DSA_SHAKE_256"],
        "SM2" => &["SM2DSA"],
        _ => return None,
    })
}

fn stored_key_error(_: impl std::fmt::Display) -> Error {
    Error::internal("Invalid stored signing key")
}

pub(super) fn generate(spec: &str) -> Result<Vec<u8>, Error> {
    if spec == "SM2" {
        return super::sm2::generate();
    }
    if mldsa::supports(spec) {
        return mldsa::generate(spec);
    }
    macro_rules! ec {
        ($curve:ident) => {
            $curve::SecretKey::random(&mut OsRng)
                .to_pkcs8_der()
                .map_err(stored_key_error)?
                .as_bytes()
                .to_vec()
        };
    }
    Ok(match spec {
        "RSA_2048" | "RSA_3072" | "RSA_4096" => {
            let bits = spec[4..].parse().expect("RSA size");
            rsa::RsaPrivateKey::new(&mut OsRng, bits)
                .map_err(|_| Error::internal("RSA key generation failed"))?
                .to_pkcs8_der()
                .map_err(stored_key_error)?
                .as_bytes()
                .to_vec()
        }
        "ECC_NIST_P256" => ec!(p256),
        "ECC_NIST_P384" => ec!(p384),
        "ECC_NIST_P521" => ec!(p521),
        "ECC_SECG_P256K1" => ec!(k256),
        "ECC_NIST_EDWARDS25519" => {
            let key = ed25519_dalek::SigningKey::generate(&mut OsRng);
            let mut encoded = ed25519_dalek::pkcs8::KeypairBytes::from(&key);
            // PKCS#8 v1 PrivateKeyInfo is accepted by OpenSSL and other AWS clients.
            // The optional public-key field would produce a v2 OneAsymmetricKey.
            encoded.public_key = None;
            encoded
                .to_pkcs8_der()
                .map_err(stored_key_error)?
                .as_bytes()
                .to_vec()
        }
        _ => return Err(Error::unsupported("KMS signing key spec")),
    })
}

pub(super) fn public_bytes(spec: &str, material: &[u8]) -> Result<Vec<u8>, Error> {
    if spec == "SM2" {
        return super::sm2::public(material);
    }
    if mldsa::supports(spec) {
        return mldsa::public(spec, material);
    }
    algorithms(spec)
        .ok_or_else(|| Error::new("InvalidKeyUsageException", "The key has no public key"))?;
    macro_rules! ec {
        ($curve:ident) => {
            $curve::SecretKey::from_pkcs8_der(material)
                .map_err(stored_key_error)?
                .public_key()
                .to_public_key_der()
                .map_err(stored_key_error)?
                .as_bytes()
                .to_vec()
        };
    }
    Ok(match spec {
        "RSA_2048" | "RSA_3072" | "RSA_4096" => rsa::RsaPrivateKey::from_pkcs8_der(material)
            .map_err(stored_key_error)?
            .to_public_key()
            .to_public_key_der()
            .map_err(stored_key_error)?
            .as_bytes()
            .to_vec(),
        "ECC_NIST_P256" => ec!(p256),
        "ECC_NIST_P384" => ec!(p384),
        "ECC_NIST_P521" => ec!(p521),
        "ECC_SECG_P256K1" => ec!(k256),
        "ECC_NIST_EDWARDS25519" => ed25519_dalek::SigningKey::from_pkcs8_der(material)
            .map_err(stored_key_error)?
            .verifying_key()
            .to_public_key_der()
            .map_err(stored_key_error)?
            .as_bytes()
            .to_vec(),
        _ => unreachable!("validated signing spec"),
    })
}

pub(super) fn public_key(key: &Key) -> Result<Value, Error> {
    usable(key)?;
    let spec = required(&key.metadata, "KeySpec")?;
    let public = public_bytes(spec, &key.material)?;
    let mut result = json!({"KeyId":key.metadata["Arn"], "PublicKey":STANDARD.encode(public),
        "KeySpec":spec,"CustomerMasterKeySpec":spec,"KeyUsage":key.metadata["KeyUsage"]});
    let field = match key.metadata["KeyUsage"].as_str() {
        Some("SIGN_VERIFY") => "SigningAlgorithms",
        Some("KEY_AGREEMENT") => "KeyAgreementAlgorithms",
        _ => "EncryptionAlgorithms",
    };
    result[field] = key.metadata[field].clone();
    Ok(result)
}

fn message<'a>(key: &Key, input: &'a Value) -> Result<(&'a str, Vec<u8>), Error> {
    usable(key)?;
    if key.metadata["KeyUsage"] != "SIGN_VERIFY" {
        return Err(Error::new(
            "InvalidKeyUsageException",
            "The key is not a signing key",
        ));
    }
    let algorithm = required(input, "SigningAlgorithm")?;
    if !key.metadata["SigningAlgorithms"]
        .as_array()
        .is_some_and(|values| values.iter().any(|value| value == algorithm))
    {
        return Err(Error::new(
            "InvalidKeyUsageException",
            "The signing algorithm is incompatible with the key",
        ));
    }
    let message = decode(input, "Message")?;
    if message.is_empty() || message.len() > 4096 {
        return Err(validation("Message must contain 1 to 4096 bytes"));
    }
    let kind = input["MessageType"].as_str().unwrap_or("RAW");
    if !matches!(kind, "RAW" | "DIGEST") {
        return Err(validation(
            "This signing algorithm requires MessageType RAW or DIGEST",
        ));
    }
    if algorithm == "ED25519_SHA_512" {
        if kind != "RAW" {
            return Err(validation("ED25519_SHA_512 requires MessageType RAW"));
        }
        return Ok((algorithm, message));
    }
    if algorithm == "ED25519_PH_SHA_512" && kind != "DIGEST" {
        return Err(validation("ED25519_PH_SHA_512 requires MessageType DIGEST"));
    }
    let size = if algorithm.ends_with("256") {
        32
    } else if algorithm.ends_with("384") {
        48
    } else {
        64
    };
    if kind == "DIGEST" {
        if message.len() != size {
            return Err(validation(
                "Digest is invalid length for the signing algorithm",
            ));
        }
        return Ok((algorithm, message));
    }
    let digest = match size {
        32 => Sha256::digest(message).to_vec(),
        48 => Sha384::digest(message).to_vec(),
        _ => Sha512::digest(message).to_vec(),
    };
    Ok((algorithm, digest))
}

pub(super) fn sign(key: &Key, input: &Value) -> Result<Value, Error> {
    if key.metadata["KeySpec"] == "SM2" {
        return super::sm2::signature(key, "Sign", input);
    }
    if mldsa::supports(required(&key.metadata, "KeySpec")?) {
        return mldsa::handle(key, "Sign", input);
    }
    let (algorithm, message) = message(key, input)?;
    macro_rules! ec {
        ($curve:ident) => {{
            let secret =
                $curve::SecretKey::from_pkcs8_der(&key.material).map_err(stored_key_error)?;
            let signing = $curve::ecdsa::SigningKey::from_slice(&secret.to_bytes())
                .map_err(stored_key_error)?;
            let signature: $curve::ecdsa::Signature = signing
                .sign_prehash(&message)
                .map_err(|_| Error::internal("Signing failed"))?;
            signature.to_der().as_bytes().to_vec()
        }};
    }
    let signature = match required(&key.metadata, "KeySpec")? {
        "RSA_2048" | "RSA_3072" | "RSA_4096" => {
            let secret =
                rsa::RsaPrivateKey::from_pkcs8_der(&key.material).map_err(stored_key_error)?;
            macro_rules! rsa_sign {
                ($digest:ty) => {
                    if algorithm.starts_with("RSASSA_PSS") {
                        secret.sign_with_rng(
                            &mut OsRng,
                            rsa::Pss::new_with_salt::<$digest>(message.len()),
                            &message,
                        )
                    } else {
                        secret.sign_with_rng(
                            &mut OsRng,
                            rsa::Pkcs1v15Sign::new::<$digest>(),
                            &message,
                        )
                    }
                };
            }
            match message.len() {
                32 => rsa_sign!(Sha256),
                48 => rsa_sign!(Sha384),
                _ => rsa_sign!(Sha512),
            }
            .map_err(|_| Error::internal("Signing failed"))?
        }
        "ECC_NIST_P256" => ec!(p256),
        "ECC_NIST_P384" => ec!(p384),
        "ECC_NIST_P521" => ec!(p521),
        "ECC_SECG_P256K1" => ec!(k256),
        "ECC_NIST_EDWARDS25519" => {
            let secret = ed25519_dalek::SigningKey::from_pkcs8_der(&key.material)
                .map_err(stored_key_error)?;
            if algorithm == "ED25519_SHA_512" {
                secret.sign(&message).to_bytes().to_vec()
            } else {
                // AWS deliberately prehashes the caller's digest again for Ed25519ph.
                secret
                    .sign_prehashed(Sha512::new_with_prefix(message), None)
                    .map_err(|_| Error::internal("Signing failed"))?
                    .to_bytes()
                    .to_vec()
            }
        }
        _ => unreachable!("validated signing spec"),
    };
    Ok(
        json!({"KeyId":key.metadata["Arn"],"SigningAlgorithm":algorithm,"Signature":STANDARD.encode(signature)}),
    )
}

pub(super) fn verify(key: &Key, input: &Value) -> Result<Value, Error> {
    if key.metadata["KeySpec"] == "SM2" {
        return super::sm2::signature(key, "Verify", input);
    }
    if mldsa::supports(required(&key.metadata, "KeySpec")?) {
        return mldsa::handle(key, "Verify", input);
    }
    let (algorithm, message) = message(key, input)?;
    let signature = decode(input, "Signature")?;
    if signature.is_empty() || signature.len() > 6144 {
        return Err(validation("Signature must contain 1 to 6144 bytes"));
    }
    let invalid_signature =
        || Error::new("KMSInvalidSignatureException", "The signature is not valid");
    macro_rules! ec {
        ($curve:ident) => {{
            let secret =
                $curve::SecretKey::from_pkcs8_der(&key.material).map_err(stored_key_error)?;
            let public = $curve::ecdsa::VerifyingKey::from_sec1_bytes(
                secret.public_key().to_sec1_bytes().as_ref(),
            )
            .map_err(stored_key_error)?;
            let signature =
                $curve::ecdsa::Signature::from_der(&signature).map_err(|_| invalid_signature())?;
            // ECDSA permits both s and n-s; k256's verifier requires the low form.
            let signature = signature.normalize_s().unwrap_or(signature);
            public
                .verify_prehash(&message, &signature)
                .map_err(|_| invalid_signature())?;
        }};
    }
    match required(&key.metadata, "KeySpec")? {
        "RSA_2048" | "RSA_3072" | "RSA_4096" => {
            let public = rsa::RsaPrivateKey::from_pkcs8_der(&key.material)
                .map_err(stored_key_error)?
                .to_public_key();
            macro_rules! rsa_verify {
                ($digest:ty) => {
                    if algorithm.starts_with("RSASSA_PSS") {
                        public.verify(
                            rsa::Pss::new_with_salt::<$digest>(message.len()),
                            &message,
                            &signature,
                        )
                    } else {
                        public.verify(rsa::Pkcs1v15Sign::new::<$digest>(), &message, &signature)
                    }
                };
            }
            match message.len() {
                32 => rsa_verify!(Sha256),
                48 => rsa_verify!(Sha384),
                _ => rsa_verify!(Sha512),
            }
            .map_err(|_| invalid_signature())?;
        }
        "ECC_NIST_P256" => ec!(p256),
        "ECC_NIST_P384" => ec!(p384),
        "ECC_NIST_P521" => ec!(p521),
        "ECC_SECG_P256K1" => ec!(k256),
        "ECC_NIST_EDWARDS25519" => {
            let public = ed25519_dalek::SigningKey::from_pkcs8_der(&key.material)
                .map_err(stored_key_error)?
                .verifying_key();
            let signature = ed25519_dalek::Signature::from_slice(&signature)
                .map_err(|_| invalid_signature())?;
            if algorithm == "ED25519_SHA_512" {
                public
                    .verify_strict(&message, &signature)
                    .map_err(|_| invalid_signature())?;
            } else {
                public
                    .verify_prehashed_strict(Sha512::new_with_prefix(message), None, &signature)
                    .map_err(|_| invalid_signature())?;
            }
        }
        _ => unreachable!("validated signing spec"),
    }
    Ok(json!({"KeyId":key.metadata["Arn"],"SigningAlgorithm":algorithm,"SignatureValid":true}))
}
