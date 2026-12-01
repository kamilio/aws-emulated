//! China-region SM2 signatures, encryption and key agreement.
use super::{Context, Error, Key, STANDARD, Value, decode, json, required, usable, validation};
use ::sm2::{
    ProjectivePoint, PublicKey, SecretKey,
    dsa::{
        Signature, SigningKey,
        signature::{
            RandomizedSigner, Verifier,
            hazmat::{PrehashVerifier, RandomizedPrehashSigner},
        },
    },
    elliptic_curve::{Generate, common::getrandom::SysRng, sec1::ToSec1Point},
    pkcs8::{DecodePrivateKey, DecodePublicKey, EncodePrivateKey, EncodePublicKey},
    pke::{DecryptingKey, EncryptingKey},
};
use base64::Engine;

pub(super) fn require_region(ctx: &Context) -> Result<(), Error> {
    if !matches!(ctx.region.as_str(), "cn-north-1" | "cn-northwest-1") {
        return Err(Error::new(
            "UnsupportedOperationException",
            "SM2 keys are supported only in China regions",
        ));
    }
    Ok(())
}

pub(super) fn generate() -> Result<Vec<u8>, Error> {
    SecretKey::generate()
        .to_pkcs8_der()
        .map(|key| key.as_bytes().to_vec())
        .map_err(|_| Error::internal("SM2 key serialization failed"))
}

fn private(material: &[u8]) -> Result<SecretKey, Error> {
    SecretKey::from_pkcs8_der(material).map_err(|_| Error::internal("Invalid stored SM2 key"))
}

pub(super) fn public(material: &[u8]) -> Result<Vec<u8>, Error> {
    private(material)?
        .public_key()
        .to_public_key_der()
        .map(|key| key.as_bytes().to_vec())
        .map_err(|_| Error::internal("SM2 public key serialization failed"))
}

pub(super) fn signature(key: &Key, action: &str, input: &Value) -> Result<Value, Error> {
    usable(key)?;
    if key.metadata["KeyUsage"] != "SIGN_VERIFY" || required(input, "SigningAlgorithm")? != "SM2DSA"
    {
        return Err(Error::new(
            "InvalidKeyUsageException",
            "The key requires SM2DSA signing",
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
    if !matches!(kind, "RAW" | "DIGEST") || kind == "DIGEST" && message.len() != 32 {
        return Err(validation(
            "SM2DSA requires RAW or a 32-byte DIGEST including the distinguishing identifier",
        ));
    }
    let secret = private(&key.material)?;
    // AWS uses the standard SM2 default distinguishing identifier.
    let signing = SigningKey::new("1234567812345678", &secret)
        .map_err(|_| Error::internal("Invalid SM2 signing key"))?;
    let mut result = json!({"KeyId":key.metadata["Arn"],"SigningAlgorithm":"SM2DSA"});
    if action == "Verify" {
        let bytes = decode(input, "Signature")?;
        if bytes.is_empty() || bytes.len() > 6144 {
            return Err(validation("Signature must contain 1 to 6144 bytes"));
        }
        let invalid = || Error::new("KMSInvalidSignatureException", "The signature is not valid");
        let signature = Signature::from_der(&bytes).map_err(|_| invalid())?;
        let verified = if kind == "DIGEST" {
            signing.verifying_key().verify_prehash(&message, &signature)
        } else {
            signing.verifying_key().verify(&message, &signature)
        };
        verified.map_err(|_| invalid())?;
        result["SignatureValid"] = json!(true);
    } else {
        let signature: Signature = if kind == "DIGEST" {
            signing.sign_prehash_with_rng(&mut SysRng, &message)
        } else {
            signing.try_sign_with_rng(&mut SysRng, &message)
        }
        .map_err(|_| Error::internal("SM2 signing failed"))?;
        result["Signature"] = json!(STANDARD.encode(signature.to_der().as_bytes()));
    }
    Ok(result)
}

fn encryption_key(key: &Key, context: Option<&Value>, algorithm: &str) -> Result<SecretKey, Error> {
    usable(key)?;
    if key.metadata["KeyUsage"] != "ENCRYPT_DECRYPT" || algorithm != "SM2PKE" {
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
    private(&key.material)
}

pub(super) fn encrypt(
    key: &Key,
    plaintext: &[u8],
    context: Option<&Value>,
    algorithm: &str,
) -> Result<Vec<u8>, Error> {
    let secret = encryption_key(key, context, algorithm)?;
    if plaintext.len() > 1024 {
        return Err(validation("SM2PKE accepts at most 1024 plaintext bytes"));
    }
    EncryptingKey::new(secret.public_key())
        .encrypt_der(&mut SysRng, plaintext)
        .map_err(|_| Error::internal("SM2 encryption failed"))
}

pub(super) fn decrypt(
    key: &Key,
    ciphertext: &[u8],
    context: Option<&Value>,
    algorithm: &str,
) -> Result<Vec<u8>, Error> {
    let secret = encryption_key(key, context, algorithm)?;
    DecryptingKey::new(secret)
        .decrypt_der(ciphertext)
        .map_err(|_| Error::new("InvalidCiphertextException", "SM2 ciphertext is invalid"))
}

pub(super) fn derive(material: &[u8], peer: &[u8]) -> Result<Vec<u8>, Error> {
    let secret = private(material)?;
    let peer = PublicKey::from_public_key_der(peer)
        .map_err(|_| validation("PublicKey must be DER SubjectPublicKeyInfo on the SM2 curve"))?;
    // SM2 has cofactor one. ECDH returns the padded x coordinate of d * Q.
    let shared = (ProjectivePoint::from(*peer.as_affine()) * secret.to_nonzero_scalar().as_ref())
        .to_affine();
    let point = shared.to_sec1_point(false);
    point
        .x()
        .map(|x| x.to_vec())
        .ok_or_else(|| validation("Invalid ECDH public key"))
}
