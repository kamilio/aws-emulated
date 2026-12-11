use super::{
    Context, Error, STANDARD, Store, Value, encrypt, encryption_context, json, load_public,
    remove_expired, required, signing, symmetric, usable, validation,
};
use base64::Engine;

pub(super) fn generate(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let spec = required(input, "KeyPairSpec")?;
    if spec == "SM2" {
        super::sm2::require_region(ctx)?;
    }
    if signing::algorithms(spec).is_none() || super::mldsa::supports(spec) {
        return Err(match spec {
            "ML_KEM_512" | "ML_KEM_768" | "ML_KEM_1024" => {
                Error::unsupported("KMS data key pair spec")
            }
            _ => validation("Invalid KeyPairSpec"),
        });
    }
    if input.get("Recipient").is_some() {
        return Err(Error::unsupported("KMS enclave recipients"));
    }
    let context = input.get("EncryptionContext");
    encryption_context(context)?;
    let key_id = {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        remove_expired(&tx)?;
        let key = load_public(&tx, ctx, required(input, "KeyId")?)?;
        super::authorization::check_key(&tx, ctx, action, input, &key)?;
        usable(&key)?;
        symmetric(&key)?;
        tx.commit()?;
        required(&key.metadata,"Arn")?.to_owned()
    };
    // Generate outside the database lock. Pin an alias to the key resolved at
    // request start, then recheck that key's state before wrapping the material.
    let private = signing::generate(spec)?;
    let public = signing::public_bytes(spec, &private)?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let key = load_public(&tx, ctx, &key_id)?;
    super::authorization::check_key(&tx, ctx, action, input, &key)?;
    let wrapped = encrypt(&key, &private, context, "SYMMETRIC_DEFAULT")?;
    tx.commit()?;
    let mut result = json!({"KeyId":key.metadata["Arn"],"KeyPairSpec":spec,
        "PrivateKeyCiphertextBlob":STANDARD.encode(wrapped),"PublicKey":STANDARD.encode(public)});
    if action == "GenerateDataKeyPair" {
        result["PrivateKeyPlaintext"] = json!(STANDARD.encode(private));
    }
    Ok(result)
}
