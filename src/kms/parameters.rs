//! Standard SecureString encryption uses the caller's key permissions and context.
use super::*;

pub fn handle(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let context = &input["EncryptionContext"];
    let prefix = format!(
        "arn:{}:ssm:{}:{}:parameter/",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    if required(context, "PARAMETER_ARN")?
        .strip_prefix(&prefix)
        .is_none_or(str::is_empty)
        || context.as_object().is_none_or(|fields| fields.len() != 1)
    {
        return Err(validation(
            "Parameter encryption context must match the caller account, region and partition",
        ));
    }
    let mut caller = ctx.clone();
    authorization::request_context(&mut caller);
    if let Some(identity) = caller.identity.as_mut() {
        identity["_KmsRequestContext"]["kms:viaservice"] = json!(format!(
            "ssm.{}.{}",
            ctx.region,
            if ctx.partition() == "aws-cn" {
                "amazonaws.com.cn"
            } else {
                "amazonaws.com"
            }
        ));
    }
    remove_expired(db)?;
    match action {
        "Encrypt" => {
            let plaintext = decode(input, "Plaintext")?;
            if plaintext.is_empty() || plaintext.len() > 4096 {
                return Err(validation("Plaintext must contain 1 to 4096 bytes"));
            }
            let key = load(db, &caller, required(input, "KeyId")?)?;
            symmetric(&key)?;
            authorization::check_key(db, &caller, action, input, &key)?;
            let ciphertext = encrypt(&key, &plaintext, Some(context), "SYMMETRIC_DEFAULT")?;
            Ok(json!({"KeyId":key.metadata["Arn"],"CiphertextBlob":STANDARD.encode(ciphertext)}))
        }
        "Decrypt" => {
            let ciphertext = decode(input, "CiphertextBlob")?;
            if ciphertext.is_empty() || ciphertext.len() > 6144 {
                return Err(validation("CiphertextBlob must contain 1 to 6144 bytes"));
            }
            let key = decryption_key(
                db,
                &caller,
                &ciphertext,
                input["KeyId"].as_str(),
                "SYMMETRIC_DEFAULT",
            )?;
            symmetric(&key)?;
            authorization::check_key(db, &caller, action, input, &key)?;
            let plaintext = decrypt_payload(&key, &ciphertext, Some(context), "SYMMETRIC_DEFAULT")?;
            Ok(json!({"KeyId":key.metadata["Arn"],"Plaintext":STANDARD.encode(plaintext)}))
        }
        _ => Err(Error::unsupported(action)),
    }
}
