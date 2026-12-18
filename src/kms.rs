//! Persistent KMS keys and local AWS-compatible cryptographic operations.
mod agreement;
#[cfg(feature = "discovery")]
mod audit;
mod authorization;
mod data_key_pair;
mod encryption;
mod secrets;
mod parameters;
pub use parameters::handle as parameter_key_operation;
pub use secrets::handle as secret_key_operation;
#[cfg(all(feature = "discovery", any(feature = "secretsmanager", feature = "ssm")))]
pub(crate) use authorization::resolve as resolve_service_caller;
mod grants;
mod import;
mod listing;
mod sqs;
#[cfg(feature = "sqs")]
pub(crate) use sqs::{encrypt_message as encrypt_queue_message, decrypt_message as decrypt_queue_message};
mod kinesis;
pub use kinesis::records as stream_records;
#[cfg(feature = "discovery")]
pub use kinesis::records_discovered as stream_records_discovered;
mod mac;
mod managed;
mod mldsa;
mod multiregion;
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

/// Decrypt full-sized Secrets Manager values exceeding the public KMS blob limit.
/// This local service operation retains the original key and encryption context.
pub fn decrypt_secret_value(store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let context = secret_context(ctx, input)?;
    let blob = decode(input, "CiphertextBlob")?;
    // A 64 KiB JSON string can expand sixfold through control-character escaping.
    if blob.is_empty() || blob.len() > 400 * 1024 {
        return Err(validation("Invalid secret ciphertext size"));
    }
    let key = {
        let db = store.lock()?;
        decryption_key(
            &db,
            ctx,
            &blob,
            Some(required(input, "KeyId")?),
            "SYMMETRIC_DEFAULT",
        )?
    };
    let plaintext = decrypt_payload(&key, &blob, Some(context), "SYMMETRIC_DEFAULT")?;
    Ok(json!({"KeyId":key.metadata["Arn"],"Plaintext":STANDARD.encode(plaintext)}))
}

fn secret_context<'a>(ctx: &Context, input: &'a Value) -> Result<&'a Value, Error> {
    let context = &input["EncryptionContext"];
    let arn = required(context, "SecretARN")?;
    let prefix = format!(
        "arn:{}:secretsmanager:{}:{}:secret:",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    if arn
        .strip_prefix(&prefix)
        .is_none_or(|suffix| suffix.is_empty())
        || context.as_object().is_none_or(|fields| fields.len() != 2)
        || (!(32..=64).contains(&required(context, "SecretVersionId")?.len())
            && context["SecretVersionId"] != "RequestToValidateKeyAccess")
    {
        return Err(validation(
            "Secret encryption context must match the caller account, region and partition",
        ));
    }
    Ok(context)
}

/// Encrypt full-sized Secrets Manager values without changing the public KMS limit.
pub fn encrypt_secret_value(store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let context = secret_context(ctx, input)?;
    let plaintext = decode(input, "Plaintext")?;
    if plaintext.is_empty() || plaintext.len() > 400 * 1024 {
        return Err(validation("Invalid secret plaintext size"));
    }
    let key = {
        let db = store.lock()?;
        load(&db, ctx, required(input, "KeyId")?)?
    };
    let ciphertext = encrypt(&key, &plaintext, Some(context), "SYMMETRIC_DEFAULT")?;
    Ok(json!({"KeyId":key.metadata["Arn"],"CiphertextBlob":STANDARD.encode(ciphertext)}))
}

/// Open a persistent KMS service as an Axum router without other AWS services.
pub fn router(
    data: impl AsRef<std::path::Path>,
) -> Result<axum::Router, Box<dyn std::error::Error>> {
    router_inner(data, #[cfg(feature = "discovery")] None)
}

/// Embed KMS with independently owned IAM policies and credentials.
#[cfg(feature = "discovery")]
pub fn router_discovered(
    data: impl AsRef<std::path::Path>,
    services: crate::discovery::Discovery,
) -> Result<axum::Router, Box<dyn std::error::Error>> {
    router_inner(data, Some(services))
}

struct HttpState {
    store: std::sync::Arc<Store>,
    #[cfg(feature = "discovery")]
    services: Option<crate::discovery::Discovery>,
}

fn router_inner(
    data: impl AsRef<std::path::Path>,
    #[cfg(feature = "discovery")] services: Option<crate::discovery::Discovery>,
) -> Result<axum::Router, Box<dyn std::error::Error>> {
    use axum::{
        body::Bytes,
        extract::State,
        http::{HeaderMap, Method, Uri},
        response::IntoResponse,
    };
    let state = std::sync::Arc::new(HttpState {
        store: std::sync::Arc::new(Store::open(data.as_ref())?),
        #[cfg(feature = "discovery")]
        services,
    });
    Ok(axum::Router::new()
        .fallback(
            |State(state): State<std::sync::Arc<HttpState>>,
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
                        .and_then(|target| target.strip_prefix("TrentService.").or_else(|| {
                            matches!(target, "AwsEmulatedKms.ParameterStoreEncrypt" | "AwsEmulatedKms.ParameterStoreDecrypt" | "AwsEmulatedKms.SecretsManagerGenerateDataKey" | "AwsEmulatedKms.SecretsManagerDecrypt" | "AwsEmulatedKms.SecretsManagerEncrypt" | "AwsEmulatedKms.DecryptSecretValue" | "AwsEmulatedKms.EncryptSecretValue" | "AwsEmulatedKms.EncryptKinesisRecords" | "AwsEmulatedKms.DecryptKinesisRecords" | "AwsEmulatedKms.EncryptLogEvents" | "AwsEmulatedKms.DecryptLogEvents" | "AwsEmulatedKms.EncryptSqsMessages" | "AwsEmulatedKms.DecryptSqsMessages").then_some(target)
                        }))
                        .ok_or_else(|| Error::new("InvalidAction", "Missing KMS action"))?;
                    let input: Value = serde_json::from_slice(&body)?;
                    let context = Context::from_request(&headers, &uri, "");
                    Ok((context, action.to_owned(), input))
                })();
                let result = match result {
                    Ok((mut context, action, input)) => {
                        #[cfg(feature = "discovery")]
                        {
                            match context.resolve_credentials_discovered(&state.store, state.services.as_ref(), &headers, &uri).await {
                                Ok(()) => dispatch_discovered(state.store.clone(), context, action, input, state.services.as_ref()).await,
                                Err(error) => Err(error),
                            }
                        }
                        #[cfg(not(feature = "discovery"))]
                        {
                            match context.resolve_credentials(&state.store, &headers, &uri) {
                                Ok(()) => dispatch(state.store.clone(), context, action, input).await,
                                Err(error) => Err(error),
                            }
                        }
                    },
                    Err(error) => Err(error),
                };
                let mut response = match result {
                    Ok(value) => axum::Json(value).into_response(),
                    Err(error) => error.json_response(),
                };
                response.headers_mut().insert(
                    "x-amzn-requestid",
                    crate::request_metadata::id().parse().expect("request ID"),
                );
                response.headers_mut().insert(
                    "content-type",
                    "application/x-amz-json-1.1".parse().expect("content type"),
                );
                response
            },
        )
        .layer(axum::middleware::from_fn(crate::request_metadata::capture))
        .layer(axum::extract::DefaultBodyLimit::max(48 * 1024 * 1024))
        .with_state(state))
}

/// Resolve current independent IAM policies before entering cryptographic workers.
#[cfg(feature = "discovery")]
pub async fn dispatch_discovered(
    store: std::sync::Arc<Store>,
    ctx: Context,
    action: String,
    input: Value,
    services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    if let Some(operation) = action.strip_prefix("AwsEmulatedKms.").filter(|v|matches!(*v,"EncryptSqsMessages"|"DecryptSqsMessages")) {
        return stream_records_discovered(&store,&ctx,operation,&input,services).await;
    }
    let ctx = match authorization::resolve(&store, &ctx, services).await {
        Ok(ctx) => ctx,
        Err(error) => {
            let result = Err(error);
            let event = audit::prepare(&store, &ctx, &action, &input);
            audit::record(&store, &ctx, &action, &input, event, &result);
            return result;
        }
    };
    dispatch(store, ctx, action, input).await
}

/// Keep asymmetric cryptography off async workers, including single-thread embeddings.
pub async fn dispatch(
    store: std::sync::Arc<Store>,
    mut ctx: Context,
    action: String,
    input: Value,
) -> Result<Value, Error> {
    if let Some(action)=action.strip_prefix("AwsEmulatedKms.").filter(|v|matches!(*v,"EncryptKinesisRecords"|"DecryptKinesisRecords"|"EncryptLogEvents"|"DecryptLogEvents"|"EncryptSqsMessages"|"DecryptSqsMessages")) {
        return stream_records(&store,&ctx,action,&input);
    }
    if let Some(action) = action.strip_prefix("AwsEmulatedKms.ParameterStore") {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let result = parameter_key_operation(&tx, &ctx, action, &input)?;
        tx.commit()?;
        return Ok(result);
    }
    if let Some(action) = action.strip_prefix("AwsEmulatedKms.SecretsManager") {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let result = secret_key_operation(&tx, &ctx, action, &input)?;
        tx.commit()?;
        return Ok(result);
    }
    if action == "AwsEmulatedKms.DecryptSecretValue" {
        return decrypt_secret_value(&store, &ctx, &input);
    }
    if action == "AwsEmulatedKms.EncryptSecretValue" {
        return encrypt_secret_value(&store, &ctx, &input);
    }
    authorization::request_context(&mut ctx);
    #[cfg(feature = "discovery")]
    let event = audit::prepare(&store, &ctx, &action, &input);
    let blocking = matches!(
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
    );
    // Keep capture with the operation if its HTTP request is cancelled while a worker runs.
    let run = move || {
        let result = handle_inner(&store, &ctx, &action, &input);
        #[cfg(feature = "discovery")]
        audit::record(&store, &ctx, &action, &input, event, &result);
        result
    };
    if blocking {
        tokio::task::spawn_blocking(run)
            .await
            .unwrap_or_else(|_| Err(Error::internal("KMS request worker failed")))
    } else {
        run()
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
    #[cfg(feature = "discovery")]
    let event = audit::prepare(store, ctx, action, input);
    let result = handle_inner(store, ctx, action, input);
    #[cfg(feature = "discovery")]
    audit::record(store, ctx, action, input, event, &result);
    result
}

fn handle_inner(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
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
    authorization::check(&tx, ctx, action, input)?;
    remove_expired(&tx)?;
    if action == "GetKeyRotationStatus" && input["KeyId"].as_str().is_some_and(|v|v.starts_with("alias/") || v.contains(":alias/")) {
        return Err(Error::new("InvalidArnException","Rotation status requires a key ID or key ARN"));
    }
    let result = match action {
        "ReplicateKey" => multiregion::replicate(&tx, ctx, input)?,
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
        "ListKeys" | "ListAliases" => listing::handle(&tx, ctx, action, input)?,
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
        _ => {
            let mut key = load_public(&tx, ctx, required(input, "KeyId")?)?;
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
                "DescribeKey" => {
                    multiregion::describe(&tx, &mut key)?;
                    json!({"KeyMetadata":key.metadata})
                }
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
                    authorization::policy_lockout(&tx, ctx, &key, input)?;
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
                    if matches!(
                        key.metadata["KeyState"].as_str(),
                        Some("PendingDeletion" | "PendingReplicaDeletion")
                    ) {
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
                    if key.metadata["MultiRegion"] == true {
                        multiregion::require_primary(&key)?;
                    }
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
                    multiregion::synchronize(&tx, &key)?;
                    json!({})
                }
                "ScheduleKeyDeletion" => {
                    mutable(&key)?;
                    let days = number(input, "PendingWindowInDays", 30, 7, 30)?;
                    let date = now() + days as f64 * 86400.;
                    key.metadata["Enabled"] = json!(false);
                    let mut result =
                        json!({"KeyId":key.metadata["Arn"],"PendingWindowInDays":days});
                    if multiregion::has_replicas(&tx, &key)? {
                        key.metadata["KeyState"] = json!("PendingReplicaDeletion");
                        key.metadata["PendingDeletionWindowInDays"] = json!(days);
                    } else {
                        key.metadata["KeyState"] = json!("PendingDeletion");
                        key.metadata["DeletionDate"] = json!(date);
                        result["DeletionDate"] = json!(date);
                    }
                    result["KeyState"] = key.metadata["KeyState"].clone();
                    save(&tx, &key)?;
                    result
                }
                "CancelKeyDeletion" => {
                    if !matches!(
                        key.metadata["KeyState"].as_str(),
                        Some("PendingDeletion" | "PendingReplicaDeletion")
                    ) {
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
                    key.metadata
                        .as_object_mut()
                        .expect("key metadata")
                        .remove("PendingDeletionWindowInDays");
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
                "ListResourceTags" => listing::tags(ctx, &key, input)?,
                _ => return Err(Error::unsupported(action)),
            }
        }
    };
    tx.commit()?;
    Ok(result)
}

fn remove_expired(db: &Connection) -> Result<(), Error> {
    db.execute("DELETE FROM kms_keys WHERE json_extract(metadata,'$.KeyState')='PendingDeletion' AND json_extract(metadata,'$.DeletionDate')<=?1",[now()])?;
    multiregion::start_deletion_waits(db)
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
        match db
            .query_row(
                "SELECT key_id FROM kms_aliases WHERE account=?1 AND region=?2 AND name=?3",
                params![ctx.account, ctx.region, id],
                |r| r.get::<_, String>(0),
            )
            .optional()?
        {
            Some(key) => key,
            None => managed::create(db, ctx, id)?.ok_or_else(|| not_found(id))?,
        }
    } else {
        multiregion::stored_id(ctx, id.strip_prefix("key/").unwrap_or(id))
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
    multiregion::refresh_replica(db, ctx, &mut key)?;
    rotation::automatic(db, &mut key)?;
    Ok(key)
}

// Public KMS accepts explicit foreign ARNs; internal service lookups remain scoped.
fn load_public(db: &Connection, ctx: &Context, id: &str) -> Result<Key, Error> {
    let Some(rest) = id.strip_prefix(&format!("arn:{}:kms:{}:",ctx.partition(),ctx.region)) else {
        return load(db,ctx,id);
    };
    let (account,resource) = rest.split_once(':').ok_or_else(||not_found(id))?;
    if account.len()!=12 || !account.bytes().all(|b|b.is_ascii_digit()) || !(resource.starts_with("key/") || resource.starts_with("alias/")) {
        return Err(not_found(id));
    }
    if account == ctx.account { return load(db,ctx,id); }
    // Looking up a foreign AWS-managed alias must never provision a key there.
    if resource.starts_with("alias/") && !db.query_row("SELECT EXISTS(SELECT 1 FROM kms_aliases WHERE account=?1 AND region=?2 AND name=?3)",params![account,ctx.region,resource],|r|r.get::<_,bool>(0))? {
        return Err(not_found(id));
    }
    load(db,&Context {account:account.into(),..ctx.clone()},id)
}

fn public_decryption_key(db: &Connection, ctx: &Context, blob: &[u8], hint: Option<&str>, algorithm: &str) -> Result<Key, Error> {
    let key = if let Some(hint) = hint { load_public(db,ctx,hint)? } else {
        if algorithm != "SYMMETRIC_DEFAULT" { return Err(validation("KeyId is required for asymmetric decryption")); }
        let id = ciphertext_key_id(blob)?;
        let arn: Option<String> = db.query_row("SELECT json_extract(metadata,'$.Arn') FROM kms_keys WHERE region=?1 AND json_extract(metadata,'$.KeyId')=?2",params![ctx.region,id],|r|r.get(0)).optional()?;
        load_public(db,ctx,&arn.ok_or_else(||not_found(&id))?)?
    };
    if algorithm == "SYMMETRIC_DEFAULT" && key.metadata["KeyId"] != ciphertext_key_id(blob)? {
        return Err(Error::new("IncorrectKeyException","The ciphertext was encrypted with another key"));
    }
    let owner = Context {account:required(&key.metadata,"AWSAccountId")?.into(),..ctx.clone()};
    decryption_key(db,&owner,blob,hint,algorithm)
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
#[cfg(feature = "s3")]
pub(crate) fn authorize_s3_key(
    db: &Connection,
    ctx: &Context,
    action: &str,
    arn: &str,
    encryption_context: &Value,
) -> Result<(), Error> {
    let key = load_public(db, ctx, arn)?;
    usable(&key)?;
    symmetric(&key)?;
    let mut caller = ctx.clone();
    if caller.identity.is_none() {
        caller.identity = Some(json!({"Arn":format!("arn:{}:iam::{}:root", ctx.partition(), ctx.account), "UserId":ctx.account}));
    }
    authorization::request_context(&mut caller);
    let suffix = if ctx.partition() == "aws-cn" { "amazonaws.com.cn" } else { "amazonaws.com" };
    if let Some(identity) = caller.identity.as_mut() {
        identity["_KmsRequestContext"]["kms:viaservice"] = json!(format!("s3.{}.{suffix}", ctx.region));
    }
    let request = json!({"KeyId":arn,"EncryptionContext":encryption_context});
    authorization::check_service_key(db, &caller, action, &request, &key)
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
    if matches!(
        key.metadata["KeyState"].as_str(),
        Some("PendingDeletion" | "PendingReplicaDeletion")
    ) {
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
    let public_id = key.metadata["KeyId"].as_str().expect("key ID");
    let mut result = if public_id.starts_with("mrk-") {
        b"AMK3"
    } else {
        b"AMK2"
    }
    .to_vec();
    result.extend_from_slice(
        uuid::Uuid::parse_str(public_id.strip_prefix("mrk-").unwrap_or(public_id))
            .map_err(|_| Error::internal("Invalid stored key ID"))?
            .as_bytes(),
    );
    result.extend_from_slice(&rotation::fingerprint(public_id, &key.material));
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
    let id = ciphertext_key_id(blob)?;
    let mut key = load(db, ctx, &id)?;
    if let Some(hint) = hint
        && load(db, ctx, hint)?.id != key.id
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

fn ciphertext_key_id(blob: &[u8]) -> Result<String, Error> {
    let invalid = || {
        Error::new(
            "InvalidCiphertextException",
            "Ciphertext or encryption context is invalid",
        )
    };
    if !((blob.starts_with(b"AMK1") && blob.len() >= 48)
        || ((blob.starts_with(b"AMK2") || blob.starts_with(b"AMK3")) && blob.len() >= 80))
    {
        return Err(invalid());
    }
    let uuid = uuid::Uuid::from_slice(&blob[4..20]).map_err(|_| invalid())?;
    Ok(if blob.starts_with(b"AMK3") {
        format!("mrk-{}", uuid.simple())
    } else {
        uuid.to_string()
    })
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
    let mut aad = if blob.starts_with(b"AMK2") || blob.starts_with(b"AMK3") {
        blob[..52].to_vec()
    } else {
        Vec::new()
    };
    aad.extend(encryption_context(context)?);
    let cipher = Aes256Gcm::new_from_slice(&key.material)
        .map_err(|_| Error::internal("Invalid stored key material"))?;
    // decryption_key has already checked the envelope's header and minimum length.
    let offset = if blob.starts_with(b"AMK2") || blob.starts_with(b"AMK3") {
        52
    } else {
        20
    };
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
    authorization::check(&*store.lock()?, ctx, "CreateKey", input)?;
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
    if input.get("CustomKeyStoreId").is_some() {
        return Err(Error::unsupported("KMS custom key-store keys"));
    }
    let multi_region = match input.get("MultiRegion") {
        None => false,
        Some(value) => value
            .as_bool()
            .ok_or_else(|| validation("MultiRegion must be a boolean"))?,
    };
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
    let id = if multi_region {
        format!("mrk-{}", uuid::Uuid::new_v4().simple())
    } else {
        uuid::Uuid::new_v4().to_string()
    };
    let mut metadata = json!({"AWSAccountId":ctx.account,"KeyId":id,"Arn":arn(ctx,"key",&id),"CreationDate":now(),"Enabled":true,"Description":description,"KeyUsage":"ENCRYPT_DECRYPT","KeyState":"Enabled","Origin":"AWS_KMS","KeyManager":"CUSTOMER","CustomerMasterKeySpec":"SYMMETRIC_DEFAULT","KeySpec":"SYMMETRIC_DEFAULT","EncryptionAlgorithms":["SYMMETRIC_DEFAULT"],"MultiRegion":false});
    if multi_region {
        metadata["MultiRegion"] = json!(true);
        metadata["MultiRegionConfiguration"] = json!({"MultiRegionKeyType":"PRIMARY","PrimaryKey":{"Arn":metadata["Arn"],"Region":ctx.region},"ReplicaKeys":[]});
    }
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
    authorization::check(&tx, ctx, "CreateKey", input)?;
    let created = Key {
        id: multiregion::stored_id(ctx, &id),
        metadata: metadata.clone(),
        material: Vec::new(),
        policy: policy.clone(),
        tags: tags.clone(),
        rotation: Value::Null,
    };
    authorization::policy_lockout(&tx, ctx, &created, input)?;
    tx.execute("INSERT INTO kms_keys(id,account,region,metadata,material,policy,tags,rotation) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",params![multiregion::stored_id(ctx,&id),ctx.account,ctx.region,metadata.to_string(),material,policy,serde_json::to_string(&tags)?,json!({"KeyRotationEnabled":false,"RotationPeriodInDays":365}).to_string()])?;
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
#[cfg(any(
    feature = "s3",
    feature = "secretsmanager",
    feature = "ssm",
    feature = "sqs",
    feature = "kinesis",
    feature = "logs"
))]
pub(crate) fn key_arn(db: &Connection, ctx: &Context, id: &str) -> Result<String, Error> {
    Ok(key_metadata(db, ctx, id)?["Arn"].as_str().expect("key ARN").to_owned())
}

#[cfg(any(feature = "secretsmanager", feature = "s3", feature = "ssm", feature = "sqs", feature = "kinesis", feature = "logs"))]
pub(crate) fn key_metadata(db: &Connection, ctx: &Context, id: &str) -> Result<Value, Error> {
    let key = load(db, ctx, id)?;
    usable(&key)?;
    symmetric(&key)?;
    Ok(key.metadata)
}

#[cfg(any(
    feature = "s3",
    feature = "ssm",
    feature = "sqs",
    feature = "kinesis",
    feature = "logs"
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
    feature = "ssm",
    feature = "sqs",
    feature = "kinesis",
    feature = "logs"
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
    feature = "secretsmanager"
))]
pub(crate) fn default_service_key(
    db: &Connection,
    ctx: &Context,
    service: &str,
) -> Result<String, Error> {
    let key = load(db, ctx, &format!("alias/aws/{service}"))?;
    usable(&key)?;
    Ok(key.metadata["Arn"].as_str().expect("key ARN").into())
}
