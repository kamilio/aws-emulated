//! Secrets Manager's scoped, caller-authorized KMS operations.
use super::*;

pub fn handle(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let arn = required(&input["EncryptionContext"], "SecretARN")?;
    let parts = arn.splitn(6, ':').collect::<Vec<_>>();
    let mut caller = ctx.clone();
    if parts.len() != 6
        || parts[0] != "arn"
        || parts[1] != ctx.partition()
        || parts[2] != "secretsmanager"
        || parts[4] != ctx.account
    {
        return Err(validation(
            "Secret encryption context must match the caller account and partition",
        ));
    }
    caller.region = parts[3].to_owned();
    if caller.partition() != ctx.partition() {
        return Err(validation("Secret region must match the caller partition"));
    }
    let context = secret_context(&caller, input)?;
    if let Some(identity) = caller.identity.as_mut() {
        if !identity["_KmsRequestContext"].is_object() {
            identity["_KmsRequestContext"] = json!({});
        }
        identity["_KmsRequestContext"]["kms:viaservice"] = json!(format!(
            "secretsmanager.{}.{}",
            caller.region,
            if ctx.partition() == "aws-cn" {
                "amazonaws.com.cn"
            } else {
                "amazonaws.com"
            }
        ));
    }
    let key = load(db, &caller, required(input, "KeyId")?)?;
    symmetric(&key)?;
    authorization::check_key(db, &caller, action, input, &key)?;
    match action {
        "GenerateDataKey" => {
            let plaintext = random(32)?;
            let ciphertext = encrypt(&key, &plaintext, Some(context), "SYMMETRIC_DEFAULT")?;
            Ok(
                json!({"KeyId":key.metadata["Arn"],"Plaintext":STANDARD.encode(plaintext),"CiphertextBlob":STANDARD.encode(ciphertext)}),
            )
        }
        "Encrypt" => {
            let plaintext = decode(input, "Plaintext")?;
            if plaintext.len() != 32 {
                return Err(validation("Secret data keys must contain 32 bytes"));
            }
            let ciphertext = encrypt(&key, &plaintext, Some(context), "SYMMETRIC_DEFAULT")?;
            Ok(json!({"KeyId":key.metadata["Arn"],"CiphertextBlob":STANDARD.encode(ciphertext)}))
        }
        "Decrypt" => {
            let ciphertext = decode(input, "CiphertextBlob")?;
            if ciphertext.is_empty() || ciphertext.len() > 400 * 1024 {
                return Err(validation("Invalid secret ciphertext size"));
            }
            let key = decryption_key(
                db,
                &caller,
                &ciphertext,
                Some(required(input, "KeyId")?),
                "SYMMETRIC_DEFAULT",
            )?;
            let plaintext = decrypt_payload(&key, &ciphertext, Some(context), "SYMMETRIC_DEFAULT")?;
            Ok(json!({"KeyId":key.metadata["Arn"],"Plaintext":STANDARD.encode(plaintext)}))
        }
        _ => Err(Error::unsupported(action)),
    }
}
