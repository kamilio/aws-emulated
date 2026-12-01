//! ML-DSA signatures with standard PKCS#8/SPKI key encodings.
use super::{Error, Key, STANDARD, Value, decode, json, required, usable, validation};
use base64::Engine;
use ml_dsa::pkcs8::{DecodePrivateKey, EncodePrivateKey, EncodePublicKey};
use ml_dsa::{Generate, Keypair, MlDsa44, MlDsa65, MlDsa87, Signature, SigningKey};

pub(super) fn supports(spec: &str) -> bool {
    matches!(spec, "ML_DSA_44" | "ML_DSA_65" | "ML_DSA_87")
}

pub(super) fn generate(spec: &str) -> Result<Vec<u8>, Error> {
    macro_rules! generate {
        ($params:ty) => {
            SigningKey::<$params>::generate()
                .to_pkcs8_der()
                .map_err(|_| Error::internal("ML-DSA key serialization failed"))?
                .as_bytes()
                .to_vec()
        };
    }
    Ok(match spec {
        "ML_DSA_44" => generate!(MlDsa44),
        "ML_DSA_65" => generate!(MlDsa65),
        "ML_DSA_87" => generate!(MlDsa87),
        _ => return Err(validation("Invalid ML-DSA key spec")),
    })
}

pub(super) fn public(spec: &str, material: &[u8]) -> Result<Vec<u8>, Error> {
    macro_rules! public {
        ($params:ty) => {
            SigningKey::<$params>::from_pkcs8_der(material)
                .map_err(|_| Error::internal("Invalid stored ML-DSA key"))?
                .verifying_key()
                .to_public_key_der()
                .map_err(|_| Error::internal("ML-DSA public key serialization failed"))?
                .as_bytes()
                .to_vec()
        };
    }
    Ok(match spec {
        "ML_DSA_44" => public!(MlDsa44),
        "ML_DSA_65" => public!(MlDsa65),
        "ML_DSA_87" => public!(MlDsa87),
        _ => return Err(validation("Invalid ML-DSA key spec")),
    })
}

pub(super) fn handle(key: &Key, action: &str, input: &Value) -> Result<Value, Error> {
    usable(key)?;
    if key.metadata["KeyUsage"] != "SIGN_VERIFY"
        || required(input, "SigningAlgorithm")? != "ML_DSA_SHAKE_256"
    {
        return Err(Error::new(
            "InvalidKeyUsageException",
            "The key requires ML_DSA_SHAKE_256 signing",
        ));
    }
    let message = decode(input, "Message")?;
    if message.is_empty() || message.len() > 4096 {
        return Err(validation("Message must contain 1 to 4096 bytes"));
    }
    let kind = input
        .get("MessageType")
        .map(|_| required(input, "MessageType"))
        .transpose()?
        .unwrap_or("RAW");
    if !matches!(kind, "RAW" | "EXTERNAL_MU") || kind == "EXTERNAL_MU" && message.len() != 64 {
        return Err(validation(
            "ML-DSA requires RAW or a 64-byte EXTERNAL_MU message",
        ));
    }
    let signature = if action == "Verify" {
        Some(decode(input, "Signature")?)
    } else {
        None
    };
    if signature
        .as_ref()
        .is_some_and(|s| s.is_empty() || s.len() > 6144)
    {
        return Err(validation("Signature must contain 1 to 6144 bytes"));
    }
    let mut result = json!({"KeyId":key.metadata["Arn"],"SigningAlgorithm":"ML_DSA_SHAKE_256"});
    macro_rules! operate {
        ($params:ty) => {{
            let signing = SigningKey::<$params>::from_pkcs8_der(&key.material)
                .map_err(|_| Error::internal("Invalid stored ML-DSA key"))?;
            if let Some(signature) = &signature {
                let invalid =
                    || Error::new("KMSInvalidSignatureException", "The signature is not valid");
                let signature =
                    Signature::<$params>::try_from(signature.as_slice()).map_err(|_| invalid())?;
                let verifying = signing.verifying_key();
                let valid = if kind == "EXTERNAL_MU" {
                    let mu = <[u8; 64]>::try_from(message.as_slice())
                        .expect("validated mu length")
                        .into();
                    verifying.verify_mu(&mu, &signature)
                } else {
                    verifying.verify_with_context(&message, &[], &signature)
                };
                if !valid {
                    return Err(invalid());
                }
                result["SignatureValid"] = json!(true);
            } else {
                let mut rng = ml_dsa::common::getrandom::SysRng;
                let signature = if kind == "EXTERNAL_MU" {
                    let mu = <[u8; 64]>::try_from(message.as_slice())
                        .expect("validated mu length")
                        .into();
                    signing.expanded_key().sign_mu_randomized(&mu, &mut rng)
                } else {
                    signing
                        .expanded_key()
                        .sign_randomized(&message, &[], &mut rng)
                }
                .map_err(|_| Error::internal("ML-DSA signing failed"))?;
                result["Signature"] = json!(STANDARD.encode(signature.encode()));
            }
        }};
    }
    match required(&key.metadata, "KeySpec")? {
        "ML_DSA_44" => operate!(MlDsa44),
        "ML_DSA_65" => operate!(MlDsa65),
        "ML_DSA_87" => operate!(MlDsa87),
        _ => return Err(validation("Invalid ML-DSA key spec")),
    }
    Ok(result)
}
