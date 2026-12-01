//! Persistent KMS keys and local AWS-compatible cryptographic operations.
mod agreement;
mod data_key_pair;
mod encryption;
mod grants;
mod import;
mod mac;
mod mldsa;
mod rotation;
mod signing;
mod sm2;
use crate::{Context, Error, Store};
use aes_gcm::{
    Aes256Gcm, KeyInit,
    aead::{Aead, AeadCore, OsRng, Payload, rand_core::RngCore},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::collections::BTreeMap;

/// Open a persistent KMS service as an Axum router without other AWS services.
pub fn router(
    data: impl AsRef<std::path::Path>,
) -> Result<axum::Router, Box<dyn std::error::Error>> {
    use axum::{
        body::Bytes,
        extract::State,
        http::{HeaderMap, Method, Uri},
        response::IntoResponse,
    };
    let store = std::sync::Arc::new(Store::open(data.as_ref())?);
    Ok(axum::Router::new()
        .fallback(
            |State(store): State<std::sync::Arc<Store>>,
             method: Method,
             uri: Uri,
             headers: HeaderMap,
             body: Bytes| async move {
                let result = (|| {
                    if method != Method::POST {
                        return Err(Error::unsupported("KMS HTTP method"));
                    }
                    let action = headers
                        .get("x-amz-target")
                        .and_then(|h| h.to_str().ok())
                        .and_then(|target| target.strip_prefix("TrentService."))
                        .ok_or_else(|| Error::new("InvalidAction", "Missing KMS action"))?;
                    let input: Value = serde_json::from_slice(&body)?;
                    let mut context = Context::from_request(&headers, &uri, "");
                    context.resolve_credentials(&store, &headers, &uri)?;
                    Ok((context, action.to_owned(), input))
                })();
                let result = match result {
                    Ok((context, action, input)) => dispatch(store, context, action, input).await,
                    Err(error) => Err(error),
                };
                let mut response = match result {
                    Ok(value) => axum::Json(value).into_response(),
                    Err(error) => error.json_response(),
                };
                response.headers_mut().insert(
                    "content-type",
                    "application/x-amz-json-1.1".parse().expect("content type"),
                );
                response
            },
        )
        .with_state(store))
}

/// Keep asymmetric cryptography off async workers, including single-thread embeddings.
pub async fn dispatch(
    store: std::sync::Arc<Store>,
    ctx: Context,
    action: String,
    input: Value,
) -> Result<Value, Error> {
    if matches!(
        action.as_str(),
        "CreateKey"
            | "GenerateDataKeyPair"
            | "GenerateDataKeyPairWithoutPlaintext"
            | "DeriveSharedSecret"
            | "Sign"
            | "Verify"
            | "GetPublicKey"
            | "Encrypt"
            | "Decrypt"
            | "ReEncrypt"
            | "GetParametersForImport"
            | "ImportKeyMaterial"
    ) {
        tokio::task::spawn_blocking(move || handle(&store, &ctx, &action, &input))
            .await
            .map_err(|_| Error::internal("KMS request worker failed"))?
    } else {
        handle(&store, &ctx, &action, &input)
    }
}

struct Key {
    id: String,
    metadata: Value,
    material: Vec<u8>,
    policy: String,
    tags: BTreeMap<String, String>,
    rotation: Value,
}

/// Handle a KMS JSON action using the selected local account and region.
pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    if input["DryRun"] == true {
        return Err(Error::unsupported("KMS DryRun"));
    }
    if matches!(
        action,
        "GetParametersForImport" | "ImportKeyMaterial" | "DeleteImportedKeyMaterial"
    ) {
        return import::handle(store, ctx, action, input);
    }
    if action == "CreateKey" {
        return create_key(store, ctx, input);
    }
    if matches!(action, "Encrypt" | "Decrypt" | "ReEncrypt") {
        return encryption::handle(store, ctx, action, input);
    }
    if matches!(action, "Sign" | "Verify" | "GetPublicKey") {
        return signing::handle(store, ctx, action, input);
    }
    if action == "DeriveSharedSecret" {
        return agreement::derive(store, ctx, input);
    }
    if matches!(
        action,
        "GenerateDataKeyPair" | "GenerateDataKeyPairWithoutPlaintext"
    ) {
        return data_key_pair::generate(store, ctx, action, input);
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    remove_expired(&tx)?;
    let result = match action {
        "RotateKeyOnDemand" | "ListKeyRotations" => rotation::handle(&tx, ctx, action, input)?,
        "CreateGrant" | "ListGrants" | "ListRetirableGrants" | "RevokeGrant" | "RetireGrant" => {
            grants::handle(&tx, ctx, action, input)?
        }
        "GenerateRandom" => {
            if input.get("CustomKeyStoreId").is_some() {
                return Err(Error::unsupported("KMS custom key stores"));
            }
            let size = number(input, "NumberOfBytes", 32, 1, 1024)?;
            json!({"Plaintext":STANDARD.encode(random(size as usize)?)})
        }
        "ListKeys" => {
            let mut statement = tx.prepare(
                "SELECT id,metadata FROM kms_keys WHERE account=?1 AND region=?2 ORDER BY id",
            )?;
            let rows = statement
                .query_map(params![ctx.account, ctx.region], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            let mut keys = Vec::new();
            for (id, metadata) in rows {
                let metadata: Value = serde_json::from_str(&metadata)?;
                keys.push(json!({"KeyId":id,"KeyArn":metadata["Arn"]}));
            }
            page("Keys", keys, input, 1000)?
        }
        "CreateAlias" | "UpdateAlias" | "DeleteAlias" => {
            let name = required(input, "AliasName")?;
            if !name.starts_with("alias/")
                || name.len() <= 6
                || name.len() > 256
                || !name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"/_-".contains(&b))
            {
                return Err(validation("Invalid alias name"));
            }
            if name.starts_with("alias/aws/") {
                return Err(validation("Aliases under alias/aws/ are reserved"));
            }
            let exists:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM kms_aliases WHERE account=?1 AND region=?2 AND name=?3)",params![ctx.account,ctx.region,name],|r|r.get(0))?;
            if action == "CreateAlias" && exists {
                return Err(Error::new(
                    "AlreadyExistsException",
                    "The alias already exists",
                ));
            }
            if action != "CreateAlias" && !exists {
                return Err(not_found(name));
            }
            if action == "DeleteAlias" {
                tx.execute(
                    "DELETE FROM kms_aliases WHERE account=?1 AND region=?2 AND name=?3",
                    params![ctx.account, ctx.region, name],
                )?;
            } else {
                let key = load(&tx, ctx, required(input, "TargetKeyId")?)?;
                customer_key(&key)?;
                mutable(&key)?;
                if action == "UpdateAlias" {
                    let current = load(&tx, ctx, name)?;
                    if current.metadata["KeyUsage"] != key.metadata["KeyUsage"]
                        || (current.metadata["KeySpec"] == "SYMMETRIC_DEFAULT")
                            != (key.metadata["KeySpec"] == "SYMMETRIC_DEFAULT")
                    {
                        return Err(validation(
                            "The replacement key must have the same key usage and key type",
                        ));
                    }
                }
                tx.execute("INSERT INTO kms_aliases(account,region,name,key_id,created,modified) VALUES(?1,?2,?3,?4,?5,?5) ON CONFLICT(account,region,name) DO UPDATE SET key_id=excluded.key_id,modified=excluded.modified",params![ctx.account,ctx.region,name,key.id,now()])?;
            }
            json!({})
        }
        "ListAliases" => {
            let key = input["KeyId"]
                .as_str()
                .map(|id| load(&tx, ctx, id))
                .transpose()?;
            let key = key.as_ref().map(|key| key.id.as_str());
            let mut statement=tx.prepare("SELECT name,key_id,created,modified FROM kms_aliases WHERE account=?1 AND region=?2 AND (?3 IS NULL OR key_id=?3) ORDER BY name")?;
            let aliases=statement.query_map(params![ctx.account,ctx.region,key],|r|Ok(json!({"AliasName":r.get::<_,String>(0)?,"TargetKeyId":r.get::<_,String>(1)?,"CreationDate":r.get::<_,f64>(2)?,"LastUpdatedDate":r.get::<_,f64>(3)?})))?.collect::<Result<Vec<_>,_>>()?;
            let aliases = aliases
                .into_iter()
                .map(|mut alias| {
                    alias["AliasArn"] = json!(arn(
                        ctx,
                        "alias",
                        alias["AliasName"]
                            .as_str()
                            .expect("alias name")
                            .trim_start_matches("alias/")
                    ));
                    alias
                })
                .collect();
            page("Aliases", aliases, input, 100)?
        }
        _ => {
            let mut key = load(&tx, ctx, required(input, "KeyId")?)?;
            if matches!(
                action,
                "PutKeyPolicy"
                    | "UpdateKeyDescription"
                    | "EnableKey"
                    | "DisableKey"
                    | "EnableKeyRotation"
                    | "DisableKeyRotation"
                    | "ScheduleKeyDeletion"
                    | "CancelKeyDeletion"
                    | "TagResource"
                    | "UntagResource"
            ) {
                customer_key(&key)?;
            }
            match action {
                "DescribeKey" => json!({"KeyMetadata":key.metadata}),
                "GenerateMac" | "VerifyMac" => mac::handle(&key, action, input)?,
                "GenerateDataKey" | "GenerateDataKeyWithoutPlaintext" => {
                    if input.get("Recipient").is_some() {
                        return Err(Error::unsupported("KMS enclave recipients"));
                    }
                    let size = match (input["KeySpec"].as_str(), input.get("NumberOfBytes")) {
                        (Some("AES_128"), None) => 16,
                        (Some("AES_256"), None) => 32,
                        (None, Some(_)) => number(input, "NumberOfBytes", 32, 1, 1024)?,
                        _ => {
                            return Err(validation(
                                "Specify either KeySpec AES_128/AES_256 or NumberOfBytes",
                            ));
                        }
                    };
                    let plaintext = random(size as usize)?;
                    let mut result = json!({"KeyId":key.metadata["Arn"],"CiphertextBlob":STANDARD.encode(encrypt(&key,&plaintext,input.get("EncryptionContext"),"SYMMETRIC_DEFAULT")?)});
                    if action == "GenerateDataKey" {
                        result["Plaintext"] = json!(STANDARD.encode(plaintext));
                    }
                    result
                }
                "GetKeyPolicy" => {
                    policy_name(input)?;
                    json!({"Policy":key.policy,"PolicyName":"default"})
                }
                "ListKeyPolicies" => json!({"PolicyNames":["default"],"Truncated":false}),
                "PutKeyPolicy" => {
                    mutable(&key)?;
                    policy_name(input)?;
                    let policy = required(input, "Policy")?;
                    validate_policy(policy)?;
                    key.policy = policy.into();
                    save(&tx, &key)?;
                    json!({})
                }
                "UpdateKeyDescription" => {
                    mutable(&key)?;
                    let description = required(input, "Description")?;
                    if description.len() > 8192 {
                        return Err(validation("Description is too long"));
                    }
                    key.metadata["Description"] = json!(description);
                    save(&tx, &key)?;
                    json!({})
                }
                "EnableKey" | "DisableKey" => {
                    mutable(&key)?;
                    if key.metadata["KeyState"] == "PendingImport" {
                        return Err(Error::new(
                            "KMSInvalidStateException",
                            "The key is pending import",
                        ));
                    }
                    let enabled = action == "EnableKey";
                    key.metadata["Enabled"] = json!(enabled);
                    key.metadata["KeyState"] = json!(if enabled { "Enabled" } else { "Disabled" });
                    save(&tx, &key)?;
                    json!({})
                }
                "GetKeyRotationStatus" => {
                    let mut rotation = key.rotation.clone();
                    if key.metadata["KeyState"] == "PendingDeletion" {
                        rotation["KeyRotationEnabled"] = json!(false);
                        rotation
                            .as_object_mut()
                            .expect("rotation")
                            .remove("NextRotationDate");
                    }
                    if key.metadata["KeySpec"] != "SYMMETRIC_DEFAULT"
                        || key.metadata["Origin"] == "EXTERNAL"
                    {
                        rotation
                            .as_object_mut()
                            .expect("rotation")
                            .remove("RotationPeriodInDays");
                    }
                    rotation["KeyId"] = key.metadata["Arn"].clone();
                    json!(rotation)
                }
                "EnableKeyRotation" | "DisableKeyRotation" => {
                    rotation_supported(&key)?;
                    usable(&key)?;
                    key.rotation["KeyRotationEnabled"] = json!(action == "EnableKeyRotation");
                    if action == "EnableKeyRotation" {
                        let period = number(input, "RotationPeriodInDays", 365, 90, 2560)?;
                        key.rotation["RotationPeriodInDays"] = json!(period);
                        key.rotation["NextRotationDate"] = json!(now() + period as f64 * 86400.);
                    } else {
                        key.rotation
                            .as_object_mut()
                            .expect("rotation")
                            .remove("NextRotationDate");
                    }
                    save(&tx, &key)?;
                    json!({})
                }
                "ScheduleKeyDeletion" => {
                    mutable(&key)?;
                    let days = number(input, "PendingWindowInDays", 30, 7, 30)?;
                    let date = now() + days as f64 * 86400.;
                    key.metadata["KeyState"] = json!("PendingDeletion");
                    key.metadata["Enabled"] = json!(false);
                    key.metadata["DeletionDate"] = json!(date);
                    save(&tx, &key)?;
                    json!({"KeyId":key.metadata["Arn"],"KeyState":"PendingDeletion","DeletionDate":date,"PendingWindowInDays":days})
                }
                "CancelKeyDeletion" => {
                    if key.metadata["KeyState"] != "PendingDeletion" {
                        return Err(Error::new(
                            "KMSInvalidStateException",
                            "The key is not pending deletion",
                        ));
                    }
                    key.metadata["KeyState"] = json!(if key.metadata["Origin"] == "EXTERNAL"
                        && key.material.is_empty()
                    {
                        "PendingImport"
                    } else {
                        "Disabled"
                    });
                    key.metadata["Enabled"] = json!(false);
                    key.metadata
                        .as_object_mut()
                        .expect("key metadata")
                        .remove("DeletionDate");
                    save(&tx, &key)?;
                    json!({"KeyId":key.metadata["Arn"]})
                }
                "TagResource" => {
                    mutable(&key)?;
                    add_tags(&mut key.tags, input.get("Tags"))?;
                    save(&tx, &key)?;
                    json!({})
                }
                "UntagResource" => {
                    mutable(&key)?;
                    for tag in input["TagKeys"]
                        .as_array()
                        .ok_or_else(|| validation("TagKeys is required"))?
                    {
                        key.tags
                            .remove(tag.as_str().ok_or_else(|| validation("Invalid tag key"))?);
                    }
                    save(&tx, &key)?;
                    json!({})
                }
                "ListResourceTags" => page(
                    "Tags",
                    key.tags
                        .iter()
                        .map(|(k, v)| json!({"TagKey":k,"TagValue":v}))
                        .collect(),
                    input,
                    50,
                )?,
                _ => return Err(Error::unsupported(action)),
            }
        }
    };
    tx.commit()?;
    Ok(result)
}

fn remove_expired(db: &Connection) -> Result<(), Error> {
    db.execute("DELETE FROM kms_keys WHERE json_extract(metadata,'$.KeyState')='PendingDeletion' AND json_extract(metadata,'$.DeletionDate')<=?1",[now()])?;
    Ok(())
}

fn load(db: &Connection, ctx: &Context, id: &str) -> Result<Key, Error> {
    let id = if id.starts_with("arn:") {
        let prefix = format!(
            "arn:{}:kms:{}:{}:",
            ctx.partition(),
            ctx.region,
            ctx.account
        );
        id.strip_prefix(&prefix).ok_or_else(|| not_found(id))?
    } else {
        id
    };
    let resolved = if id.starts_with("alias/") {
        db.query_row(
            "SELECT key_id FROM kms_aliases WHERE account=?1 AND region=?2 AND name=?3",
            params![ctx.account, ctx.region, id],
            |r| r.get::<_, String>(0),
        )
        .optional()?
        .ok_or_else(|| not_found(id))?
    } else {
        id.strip_prefix("key/").unwrap_or(id).to_owned()
    };
    let row=db.query_row("SELECT metadata,material,policy,tags,rotation FROM kms_keys WHERE account=?1 AND region=?2 AND id=?3",params![ctx.account,ctx.region,resolved],|r|Ok((r.get::<_,String>(0)?,r.get::<_,Vec<u8>>(1)?,r.get::<_,String>(2)?,r.get::<_,String>(3)?,r.get::<_,String>(4)?))).optional()?.ok_or_else(||not_found(id))?;
    let mut key = Key {
        id: resolved,
        metadata: serde_json::from_str(&row.0)?,
        material: row.1,
        policy: row.2,
        tags: serde_json::from_str(&row.3)?,
        rotation: serde_json::from_str(&row.4)?,
    };
    import::expire(db, &mut key)?;
    rotation::automatic(db, &mut key)?;
    Ok(key)
}

fn save(db: &Connection, key: &Key) -> Result<(), Error> {
    db.execute(
        "UPDATE kms_keys SET metadata=?2,policy=?3,tags=?4,rotation=?5 WHERE id=?1",
        params![
            key.id,
            key.metadata.to_string(),
            key.policy,
            serde_json::to_string(&key.tags)?,
            key.rotation.to_string()
        ],
    )?;
    Ok(())
}
fn usable(key: &Key) -> Result<(), Error> {
    mutable(key)?;
    if key.metadata["KeyState"] == "PendingImport" {
        return Err(Error::new(
            "KMSInvalidStateException",
            "The key is pending import",
        ));
    }
    if key.metadata["KeyState"] == "Disabled" {
        return Err(Error::new("DisabledException", "The key is disabled"));
    }
    Ok(())
}
fn customer_key(key: &Key) -> Result<(), Error> {
    if key.metadata["KeyManager"] == "AWS" {
        return Err(Error {
            code: "AccessDeniedException".into(),
            message: "AWS-managed keys cannot be modified by callers".into(),
            status: axum::http::StatusCode::FORBIDDEN,
            details: serde_json::Map::new(),
        });
    }
    Ok(())
}

fn mutable(key: &Key) -> Result<(), Error> {
    if key.metadata["KeyState"] == "PendingDeletion" {
        return Err(Error::new(
            "KMSInvalidStateException",
            "The key is pending deletion",
        ));
    }
    Ok(())
}

fn symmetric(key: &Key) -> Result<(), Error> {
    if key.metadata["KeySpec"] != "SYMMETRIC_DEFAULT" {
        return Err(Error::new(
            "InvalidKeyUsageException",
            "This operation requires a symmetric encryption key",
        ));
    }
    Ok(())
}
fn rotation_supported(key: &Key) -> Result<(), Error> {
    if key.metadata["KeySpec"] != "SYMMETRIC_DEFAULT" || key.metadata["Origin"] == "EXTERNAL" {
        return Err(Error::new(
            "UnsupportedOperationException",
            "Automatic rotation requires a symmetric encryption key with AWS_KMS origin",
        ));
    }
    Ok(())
}
fn encrypt(
    key: &Key,
    plaintext: &[u8],
    context: Option<&Value>,
    algorithm: &str,
) -> Result<Vec<u8>, Error> {
    if algorithm != "SYMMETRIC_DEFAULT" {
        return encryption::encrypt(key, plaintext, context, algorithm);
    }
    usable(key)?;
    symmetric(key)?;
    // Authenticate the key and backing-material identities as well as caller context.
    let mut result = b"AMK2".to_vec();
    result.extend_from_slice(
        uuid::Uuid::parse_str(&key.id)
            .map_err(|_| Error::internal("Invalid stored key ID"))?
            .as_bytes(),
    );
    result.extend_from_slice(&rotation::fingerprint(&key.id, &key.material));
    let mut aad = result.clone();
    aad.extend(encryption_context(context)?);
    let cipher = Aes256Gcm::new_from_slice(&key.material)
        .map_err(|_| Error::internal("Invalid stored key material"))?;
    let nonce = Aes256Gcm::generate_nonce(&mut OsRng);
    let ciphertext = cipher
        .encrypt(
            &nonce,
            Payload {
                msg: plaintext,
                aad: &aad,
            },
        )
        .map_err(|_| Error::internal("Encryption failed"))?;
    result.extend_from_slice(&nonce);
    result.extend(ciphertext);
    Ok(result)
}

fn decryption_key(
    db: &Connection,
    ctx: &Context,
    blob: &[u8],
    hint: Option<&str>,
    algorithm: &str,
) -> Result<Key, Error> {
    if algorithm != "SYMMETRIC_DEFAULT" {
        return load(
            db,
            ctx,
            hint.filter(|id| !id.is_empty())
                .ok_or_else(|| validation("KeyId is required for asymmetric decryption"))?,
        );
    }
    let invalid = || {
        Error::new(
            "InvalidCiphertextException",
            "Ciphertext or encryption context is invalid",
        )
    };
    if !((blob.starts_with(b"AMK1") && blob.len() >= 48)
        || (blob.starts_with(b"AMK2") && blob.len() >= 80))
    {
        return Err(invalid());
    }
    let id = uuid::Uuid::from_slice(&blob[4..20])
        .map_err(|_| invalid())?
        .to_string();
    let mut key = load(db, ctx, &id)?;
    if let Some(hint) = hint
        && load(db, ctx, hint)?.id != id
    {
        return Err(Error::new(
            "IncorrectKeyException",
            "The ciphertext was encrypted with another key",
        ));
    }
    usable(&key)?;
    rotation::select_material(db, &mut key, blob)?;
    Ok(key)
}

fn decrypt_payload(
    key: &Key,
    blob: &[u8],
    context: Option<&Value>,
    algorithm: &str,
) -> Result<Vec<u8>, Error> {
    if algorithm != "SYMMETRIC_DEFAULT" {
        return encryption::decrypt(key, blob, context, algorithm);
    }
    usable(key)?;
    symmetric(key)?;
    let invalid = || {
        Error::new(
            "InvalidCiphertextException",
            "Ciphertext or encryption context is invalid",
        )
    };
    let mut aad = if blob.starts_with(b"AMK2") {
        blob[..52].to_vec()
    } else {
        Vec::new()
    };
    aad.extend(encryption_context(context)?);
    let cipher = Aes256Gcm::new_from_slice(&key.material)
        .map_err(|_| Error::internal("Invalid stored key material"))?;
    // decryption_key has already checked the envelope's header and minimum length.
    let offset = if blob.starts_with(b"AMK2") { 52 } else { 20 };
    let nonce: [u8; 12] = blob[offset..offset + 12]
        .try_into()
        .map_err(|_| invalid())?;
    cipher
        .decrypt(
            &nonce.into(),
            Payload {
                msg: &blob[offset + 12..],
                aad: &aad,
            },
        )
        .map_err(|_| invalid())
}

fn encryption_context(context: Option<&Value>) -> Result<Vec<u8>, Error> {
    let mut values = BTreeMap::new();
    if let Some(context) = context {
        for (key, value) in context
            .as_object()
            .ok_or_else(|| validation("EncryptionContext must be a string map"))?
        {
            values.insert(
                key,
                value
                    .as_str()
                    .ok_or_else(|| validation("EncryptionContext values must be strings"))?,
            );
        }
    }
    Ok(serde_json::to_vec(&values)?)
}
fn random(size: usize) -> Result<Vec<u8>, Error> {
    let mut value = vec![0; size];
    OsRng
        .try_fill_bytes(&mut value)
        .map_err(|_| Error::internal("Operating-system random generation failed"))?;
    Ok(value)
}
fn algorithm<'a>(input: &'a Value, name: &str) -> Result<&'a str, Error> {
    let algorithm = match input.get(name) {
        None => "SYMMETRIC_DEFAULT",
        Some(value) => value
            .as_str()
            .ok_or_else(|| validation("Expected an encryption algorithm"))?,
    };
    match algorithm {
        "SYMMETRIC_DEFAULT" | "RSAES_OAEP_SHA_1" | "RSAES_OAEP_SHA_256" | "SM2PKE" => Ok(algorithm),
        _ => Err(validation("Invalid encryption algorithm")),
    }
}
fn decode(input: &Value, name: &str) -> Result<Vec<u8>, Error> {
    STANDARD
        .decode(required(input, name)?)
        .map_err(|_| validation("Invalid base64 blob"))
}
fn number(input: &Value, name: &str, default: i64, min: i64, max: i64) -> Result<i64, Error> {
    let number = match input.get(name) {
        None => default,
        Some(value) => value
            .as_i64()
            .ok_or_else(|| validation("Expected an integer"))?,
    };
    if !(min..=max).contains(&number) {
        return Err(validation(&format!(
            "{name} must be between {min} and {max}"
        )));
    }
    Ok(number)
}
fn required<'a>(input: &'a Value, name: &str) -> Result<&'a str, Error> {
    input[name]
        .as_str()
        .ok_or_else(|| validation(&format!("{name} is required")))
}
fn now() -> f64 {
    chrono::Utc::now().timestamp_millis() as f64 / 1000.
}
fn create_key(store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let spec = input["KeySpec"]
        .as_str()
        .or(input["CustomerMasterKeySpec"].as_str())
        .unwrap_or("SYMMETRIC_DEFAULT");
    let usage = input["KeyUsage"].as_str().unwrap_or("ENCRYPT_DECRYPT");
    if spec == "SM2" {
        sm2::require_region(ctx)?;
    }
    let compatible_usage = match spec {
        "SM2" => matches!(usage, "ENCRYPT_DECRYPT" | "SIGN_VERIFY" | "KEY_AGREEMENT"),
        "SYMMETRIC_DEFAULT" => usage == "ENCRYPT_DECRYPT",
        spec if mac::algorithm(spec).is_some() => usage == "GENERATE_VERIFY_MAC",
        spec if encryption::supports(spec) => matches!(usage, "ENCRYPT_DECRYPT" | "SIGN_VERIFY"),
        spec if agreement::supports(spec) => matches!(usage, "KEY_AGREEMENT" | "SIGN_VERIFY"),
        spec if signing::algorithms(spec).is_some() => usage == "SIGN_VERIFY",
        _ => true,
    };
    if !compatible_usage {
        return Err(validation(
            "The key usage is incompatible with the key spec",
        ));
    }
    let signing = usage == "SIGN_VERIFY" && signing::algorithms(spec).is_some();
    let agreement = usage == "KEY_AGREEMENT" && agreement::supports(spec);
    let mac = mac::algorithm(spec);
    let asymmetric_encryption =
        usage == "ENCRYPT_DECRYPT" && (encryption::supports(spec) || spec == "SM2");
    if !(spec == "SYMMETRIC_DEFAULT" && usage == "ENCRYPT_DECRYPT")
        && !signing
        && mac.is_none()
        && !asymmetric_encryption
        && !agreement
    {
        return Err(Error::unsupported("KMS key spec or usage"));
    }
    if input["MultiRegion"] == true || input.get("CustomKeyStoreId").is_some() {
        return Err(Error::unsupported(
            "KMS multi-region or custom key-store keys",
        ));
    }
    let external = match input["Origin"].as_str().unwrap_or("AWS_KMS") {
        "AWS_KMS" => false,
        "EXTERNAL" => {
            import::supported(spec)?;
            true
        }
        "AWS_CLOUDHSM" | "EXTERNAL_KEY_STORE" => {
            return Err(Error::unsupported("KMS custom key stores"));
        }
        _ => return Err(validation("Invalid key origin")),
    };
    let description = input["Description"].as_str().unwrap_or_default();
    if description.len() > 8192 {
        return Err(validation("Description is too long"));
    }
    let id = uuid::Uuid::new_v4().to_string();
    let mut metadata = json!({"AWSAccountId":ctx.account,"KeyId":id,"Arn":arn(ctx,"key",&id),"CreationDate":now(),"Enabled":true,"Description":description,"KeyUsage":"ENCRYPT_DECRYPT","KeyState":"Enabled","Origin":"AWS_KMS","KeyManager":"CUSTOMER","CustomerMasterKeySpec":"SYMMETRIC_DEFAULT","KeySpec":"SYMMETRIC_DEFAULT","EncryptionAlgorithms":["SYMMETRIC_DEFAULT"],"MultiRegion":false});
    let policy=input["Policy"].as_str().map(str::to_owned).unwrap_or_else(||json!({"Version":"2012-10-17","Id":"key-default-1","Statement":[{"Sid":"Enable IAM User Permissions","Effect":"Allow","Principal":{"AWS":format!("arn:{}:iam::{}:root",ctx.partition(),ctx.account)},"Action":"kms:*","Resource":"*"}]}).to_string());
    validate_policy(&policy)?;
    let mut tags = BTreeMap::new();
    add_tags(&mut tags, input.get("Tags"))?;
    if signing || mac.is_some() || asymmetric_encryption || agreement {
        metadata["KeyUsage"] = json!(usage);
        metadata["KeySpec"] = json!(spec);
        metadata["CustomerMasterKeySpec"] = json!(spec);
        metadata
            .as_object_mut()
            .expect("metadata")
            .remove("EncryptionAlgorithms");
    }
    let material = if let Some((algorithm, size)) = mac {
        metadata["MacAlgorithms"] = json!([algorithm]);
        if external { Vec::new() } else { random(size)? }
    } else if signing || asymmetric_encryption || agreement {
        if signing {
            metadata["SigningAlgorithms"] = json!(signing::algorithms(spec).expect("signing spec"));
        } else if agreement {
            metadata["KeyAgreementAlgorithms"] = json!(["ECDH"]);
        } else if spec == "SM2" {
            metadata["EncryptionAlgorithms"] = json!(["SM2PKE"]);
        } else {
            metadata["EncryptionAlgorithms"] = json!(encryption::ALGORITHMS);
        }
        if external {
            Vec::new()
        } else {
            signing::generate(spec)?
        }
    } else {
        if external { Vec::new() } else { random(32)? }
    };
    if external {
        metadata["Origin"] = json!("EXTERNAL");
        metadata["Enabled"] = json!(false);
        metadata["KeyState"] = json!("PendingImport");
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    remove_expired(&tx)?;
    tx.execute("INSERT INTO kms_keys(id,account,region,metadata,material,policy,tags,rotation) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",params![id,ctx.account,ctx.region,metadata.to_string(),material,policy,serde_json::to_string(&tags)?,json!({"KeyRotationEnabled":false,"RotationPeriodInDays":365}).to_string()])?;
    tx.commit()?;
    Ok(json!({"KeyMetadata":metadata}))
}

fn arn(ctx: &Context, kind: &str, id: &str) -> String {
    format!(
        "arn:{}:kms:{}:{}:{kind}/{id}",
        ctx.partition(),
        ctx.region,
        ctx.account
    )
}
fn validation(message: &str) -> Error {
    Error::new("ValidationException", message)
}
fn not_found(id: &str) -> Error {
    Error::new(
        "NotFoundException",
        format!("Key or alias {id} was not found"),
    )
}
fn policy_name(input: &Value) -> Result<(), Error> {
    if input["PolicyName"]
        .as_str()
        .is_some_and(|name| name != "default")
    {
        return Err(not_found("policy"));
    }
    Ok(())
}
fn validate_policy(policy: &str) -> Result<(), Error> {
    let value: Value = serde_json::from_str(policy).map_err(|_| {
        Error::new(
            "MalformedPolicyDocumentException",
            "The policy is not valid JSON",
        )
    })?;
    if !value.is_object() || value.get("Statement").is_none() {
        return Err(Error::new(
            "MalformedPolicyDocumentException",
            "The policy needs a Statement",
        ));
    }
    Ok(())
}
fn add_tags(tags: &mut BTreeMap<String, String>, input: Option<&Value>) -> Result<(), Error> {
    if let Some(input) = input {
        for tag in input
            .as_array()
            .ok_or_else(|| validation("Tags must be a list"))?
        {
            let key = required(tag, "TagKey")?;
            let value = required(tag, "TagValue")?;
            if key.is_empty()
                || key.chars().count() > 128
                || value.chars().count() > 256
                || key.starts_with("aws:")
            {
                return Err(Error::new("TagException", "Invalid tag"));
            }
            tags.insert(key.into(), value.into());
        }
    }
    if tags.len() > 50 {
        return Err(Error::new("TagException", "At most 50 tags are supported"));
    }
    Ok(())
}
fn page(field: &str, values: Vec<Value>, input: &Value, max: i64) -> Result<Value, Error> {
    let limit = number(input, "Limit", max.min(100), 1, max)? as usize;
    let offset = match input["Marker"].as_str() {
        None => 0,
        Some(marker) => String::from_utf8(
            STANDARD
                .decode(marker)
                .map_err(|_| Error::new("InvalidMarkerException", "Invalid marker"))?,
        )
        .ok()
        .and_then(|s| s.parse::<usize>().ok())
        .filter(|offset| *offset < values.len())
        .ok_or_else(|| Error::new("InvalidMarkerException", "Invalid marker"))?,
    };
    let truncated = offset + limit < values.len();
    let mut result = json!({field:values.into_iter().skip(offset).take(limit).collect::<Vec<_>>(),"Truncated":truncated});
    if truncated {
        result["NextMarker"] = json!(STANDARD.encode((offset + limit).to_string()));
    }
    Ok(result)
}

#[cfg(any(
    feature = "s3",
    feature = "secretsmanager",
    feature = "ssm",
    feature = "sqs",
    feature = "kinesis"
))]
pub(crate) fn key_arn(db: &Connection, ctx: &Context, id: &str) -> Result<String, Error> {
    let key = load(db, ctx, id)?;
    usable(&key)?;
    symmetric(&key)?;
    Ok(key.metadata["Arn"].as_str().expect("key ARN").to_owned())
}

#[cfg(any(
    feature = "s3",
    feature = "secretsmanager",
    feature = "ssm",
    feature = "sqs",
    feature = "kinesis"
))]
pub(crate) fn encrypt_data(
    db: &Connection,
    ctx: &Context,
    id: &str,
    body: &[u8],
    context: &Value,
) -> Result<Vec<u8>, Error> {
    encrypt(
        &load(db, ctx, id)?,
        body,
        Some(context),
        "SYMMETRIC_DEFAULT",
    )
}

#[cfg(any(
    feature = "s3",
    feature = "secretsmanager",
    feature = "ssm",
    feature = "sqs",
    feature = "kinesis"
))]
pub(crate) fn decrypt_data(
    db: &Connection,
    ctx: &Context,
    id: &str,
    body: &[u8],
    context: &Value,
) -> Result<Vec<u8>, Error> {
    let key = decryption_key(db, ctx, body, Some(id), "SYMMETRIC_DEFAULT")?;
    decrypt_payload(&key, body, Some(context), "SYMMETRIC_DEFAULT")
}

#[cfg(feature = "kinesis")]
pub(crate) fn existing_key_arn(db: &Connection, ctx: &Context, id: &str) -> Result<String, Error> {
    Ok(load(db, ctx, id)?.metadata["Arn"]
        .as_str()
        .expect("key ARN")
        .to_owned())
}

/// Resolve or create a persistent AWS-managed local service key.
#[cfg(any(
    feature = "ssm",
    feature = "sqs",
    feature = "s3",
    feature = "kinesis",
    all(feature = "rds", feature = "secretsmanager")
))]
pub(crate) fn default_service_key(
    db: &Connection,
    ctx: &Context,
    service: &str,
) -> Result<String, Error> {
    let description = match service {
        "ssm" => "SSM parameters",
        "kinesis" => "Kinesis records",
        "sqs" => "SQS messages",
        "s3" => "S3 objects",
        "secretsmanager" => "Secrets Manager secrets",
        _ => return Err(Error::internal("Unknown managed key service")),
    };
    let alias = format!("alias/aws/{service}");
    match load(db, ctx, &alias) {
        Ok(key) => {
            usable(&key)?;
            return Ok(key.metadata["Arn"].as_str().expect("key ARN").into());
        }
        Err(error) if error.code == "NotFoundException" => {}
        Err(error) => return Err(error),
    }
    let id = uuid::Uuid::new_v4().to_string();
    let key_arn = arn(ctx, "key", &id);
    let metadata = json!({"AWSAccountId":ctx.account,"KeyId":id,"Arn":key_arn,"CreationDate":now(),"Enabled":true,"Description":format!("Default key that protects my {description} when no other key is defined"),"KeyUsage":"ENCRYPT_DECRYPT","KeyState":"Enabled","Origin":"AWS_KMS","KeyManager":"AWS","CustomerMasterKeySpec":"SYMMETRIC_DEFAULT","KeySpec":"SYMMETRIC_DEFAULT","EncryptionAlgorithms":["SYMMETRIC_DEFAULT"],"MultiRegion":false});
    let suffix = if ctx.partition() == "aws-cn" {
        "amazonaws.com.cn"
    } else {
        "amazonaws.com"
    };
    let policy = json!({"Version":"2012-10-17","Id":format!("auto-{service}-1"),"Statement":[{"Sid":format!("Allow access through {}", service.to_uppercase()),"Effect":"Allow","Principal":{"AWS":"*"},"Action":["kms:Encrypt","kms:Decrypt","kms:ReEncrypt*","kms:GenerateDataKey*","kms:DescribeKey"],"Resource":"*","Condition":{"StringEquals":{"kms:CallerAccount":ctx.account,"kms:ViaService":format!("{service}.{}.{suffix}",ctx.region)}}},{"Sid":"Allow account metadata access","Effect":"Allow","Principal":{"AWS":format!("arn:{}:iam::{}:root",ctx.partition(),ctx.account)},"Action":["kms:Describe*","kms:Get*","kms:List*"],"Resource":"*"}]}).to_string();
    db.execute("INSERT INTO kms_keys(id,account,region,metadata,material,policy,tags,rotation) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)", params![id,ctx.account,ctx.region,metadata.to_string(),random(32)?,policy,"{}",json!({"KeyRotationEnabled":true,"RotationPeriodInDays":365}).to_string()])?;
    db.execute("INSERT INTO kms_aliases(account,region,name,key_id,created,modified) VALUES(?1,?2,?3,?4,?5,?5)",params![ctx.account,ctx.region,alias,id,now()])?;
    Ok(key_arn)
}
