//! Elliptic-curve Diffie-Hellman with standard SPKI peer public keys.
use super::{
    Context, Error, STANDARD, Store, Value, decode, json, load_public, remove_expired, required, usable,
    validation,
};
use base64::Engine;
use rsa::pkcs8::{DecodePrivateKey, DecodePublicKey};

pub(super) fn supports(spec: &str) -> bool {
    matches!(
        spec,
        "ECC_NIST_P256" | "ECC_NIST_P384" | "ECC_NIST_P521" | "SM2"
    )
}

pub(super) fn derive(store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
    // Pin the selected key at request start and release the database before EC arithmetic.
    let key = {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        remove_expired(&tx)?;
        let key = load_public(&tx, ctx, required(input, "KeyId")?)?;
        super::authorization::check_key(&tx, ctx, "DeriveSharedSecret", input, &key)?;
        usable(&key)?;
        tx.commit()?;
        key
    };
    if key.metadata["KeyUsage"] != "KEY_AGREEMENT" {
        return Err(Error::new(
            "InvalidKeyUsageException",
            "The key is not a key-agreement key",
        ));
    }
    if required(input, "KeyAgreementAlgorithm")? != "ECDH" {
        return Err(Error::new(
            "InvalidKeyUsageException",
            "The key requires ECDH",
        ));
    }
    if input.get("Recipient").is_some() {
        return Err(Error::unsupported("KMS enclave recipients"));
    }
    let public = decode(input, "PublicKey")?;
    if public.is_empty() || public.len() > 8192 {
        return Err(validation("PublicKey must contain 1 to 8192 bytes"));
    }
    macro_rules! agree {
        ($curve:ident) => {{
            let private = $curve::SecretKey::from_pkcs8_der(&key.material)
                .map_err(|_| Error::internal("Invalid stored key-agreement key"))?;
            let peer = $curve::PublicKey::from_public_key_der(&public).map_err(|_| {
                validation("PublicKey must be DER SubjectPublicKeyInfo on the same curve")
            })?;
            $curve::ecdh::diffie_hellman(private.to_nonzero_scalar(), peer.as_affine())
                .raw_secret_bytes()
                .to_vec()
        }};
    }
    let secret = match required(&key.metadata, "KeySpec")? {
        "ECC_NIST_P256" => agree!(p256),
        "ECC_NIST_P384" => agree!(p384),
        "ECC_NIST_P521" => agree!(p521),
        "SM2" => super::sm2::derive(&key.material, &public)?,
        _ => {
            return Err(Error::new(
                "InvalidKeyUsageException",
                "The key does not support ECDH",
            ));
        }
    };
    Ok(
        json!({"KeyId":key.metadata["Arn"],"KeyOrigin":key.metadata["Origin"],
        "KeyAgreementAlgorithm":"ECDH","SharedSecret":STANDARD.encode(secret)}),
    )
}
