use super::*;
use crate::discovery::Discovery;

/// Use discovered KMS for encrypted value reads when KMS is not compiled locally.
/// Explicitly selected local KMS remains authoritative for combined deployments.
pub async fn handle(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    services: Option<&Discovery>,
) -> Result<Value, Error> {
    if cfg!(feature = "kms") || services.is_none() {
        return super::handle(store, ctx, action, input);
    }
    let services = services.expect("discovery checked");
    match action {
        "GetSecretValue" => get(store, ctx, input, services).await,
        "BatchGetSecretValue" => {
            let (ids, next) = {
                let db = store.lock()?;
                batch::select(&db, ctx, input)?
            };
            let mut values = Vec::new();
            let mut errors = Vec::new();
            for id in ids {
                match get(store, ctx, &json!({"SecretId":id}), services).await {
                    Ok(value) => values.push(value),
                    Err(error) => {
                        let code = if error.code == "InternalError" {
                            "InternalServiceError"
                        } else {
                            &error.code
                        };
                        errors
                            .push(json!({"SecretId":id,"ErrorCode":code,"Message":error.message}));
                    }
                }
            }
            let mut result = json!({"SecretValues":values,"Errors":errors});
            if let Some(next) = next {
                result["NextToken"] = json!(next);
            }
            Ok(result)
        }
        _ => super::handle(store, ctx, action, input),
    }
}

async fn get(
    store: &Store,
    ctx: &Context,
    input: &Value,
    services: &Discovery,
) -> Result<Value, Error> {
    for _ in 0..3 {
        let (secret, id, version) = {
            let db = store.lock()?;
            select_value(&db, ctx, input)?
        };
        let value = if let Some(ciphertext) = version["KmsCiphertext"].as_str() {
            let bytes = STANDARD
                .decode(ciphertext)
                .map_err(|_| Error::internal("Invalid stored secret ciphertext"))?;
            let context = json!({"SecretARN":secret["ARN"],"SecretVersionId":id});
            // Historical service ciphertext can exceed the public KMS API's 6 KiB
            // limit. The scoped internal operation preserves those existing values.
            let target = if bytes.len() > 6144 {
                "AwsEmulatedKms.DecryptSecretValue"
            } else {
                "TrentService.Decrypt"
            };
            let result = services
                .json(
                    ctx,
                    "kms",
                    target,
                    &json!({
                        "KeyId":required(&version,"KmsKeyId")?,
                        "CiphertextBlob":ciphertext,
                        "EncryptionContext":context,
                    }),
                )
                .await
                .map_err(|error| Error::new("DecryptionFailure", error.message))?;
            let plaintext = STANDARD
                .decode(required(&result, "Plaintext")?)
                .map_err(|_| Error::internal("Invalid KMS plaintext encoding"))?;
            serde_json::from_slice(&plaintext)?
        } else {
            let mut value = json!({});
            for field in ["SecretString", "SecretBinary"] {
                if let Some(data) = version.get(field) {
                    value[field] = data.clone();
                }
            }
            value
        };
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let (mut current, selected_id, selected) = select_value(&tx, ctx, input)?;
        // A delayed decryption must not return a deleted secret, an old AWSCURRENT
        // version or bytes replaced by a concurrent key change. Metadata-only
        // updates and concurrent reads are preserved without repeating KMS work.
        if current["ARN"] != secret["ARN"]
            || selected_id != id
            || ["KmsKeyId", "KmsCiphertext", "SecretString", "SecretBinary"]
                .iter()
                .any(|field| selected[field] != version[field])
        {
            continue;
        }
        let result = finish_read(&tx, &mut current, &id, &selected, &value)?;
        tx.commit()?;
        return Ok(result);
    }
    Err(Error::new(
        "InvalidRequestException",
        "The secret changed repeatedly during decryption; retry the read",
    ))
}
