//! Envelope keys are cached separately for each queue, requester and direction.
//! Only wrapped keys go into durable message storage; the cache is memory-only.
use super::*;
use aes_gcm::{Aes256Gcm, KeyInit, aead::OsRng};
#[cfg(feature = "kms")]
use base64::{Engine, engine::general_purpose::STANDARD};

pub(crate) fn init(db: &Connection) -> Result<(), Error> {
    db.execute_batch("ATTACH DATABASE ':memory:' AS sqs_cache;
        CREATE TABLE sqs_cache.data_keys(scope TEXT NOT NULL,requester TEXT NOT NULL,slot TEXT NOT NULL,
            created INTEGER NOT NULL,material BLOB NOT NULL,metadata TEXT NOT NULL,
            PRIMARY KEY(scope,requester,slot));")?;
    Ok(())
}

fn requester(ctx: &Context) -> String {
    let identity = ctx.identity.as_ref().unwrap_or(&Value::Null);
    // Role sessions share a cache unless their security context differs. STS currently
    // rejects session policies; do not key the cache on RoleSessionName or access keys.
    let principal = identity["UserId"]
        .as_str()
        .map(|s| {
            if identity["SessionType"] == "Role" {
                s.split(':').next().unwrap_or(s)
            } else {
                s
            }
        })
        .unwrap_or(&ctx.account);
    json!([
        ctx.partition(),
        ctx.account,
        principal,
        identity["SessionTags"],
        identity["SourceIdentity"]
    ])
    .to_string()
}

pub(super) struct Cached {
    pub(super) material: Vec<u8>,
    pub(super) metadata: Value,
    created: i64,
}
impl Cached {
    pub(super) fn fresh(&self, period: i64) -> bool {
        self.created > now() - period * 1000
    }
}

pub(super) fn period(queue: &Queue) -> i64 {
    queue
        .attributes
        .get("KmsDataKeyReusePeriodSeconds")
        .and_then(|v| v.parse().ok())
        .unwrap_or(300)
}

pub(super) fn get(
    db: &Connection,
    ctx: &Context,
    scope: &str,
    slot: &str,
) -> Result<Option<Cached>, Error> {
    let row: Option<(Vec<u8>,String,i64)> = db.query_row(
        "SELECT material,metadata,created FROM sqs_cache.data_keys WHERE scope=?1 AND requester=?2 AND slot=?3",
        params![scope,requester(ctx),slot],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    row.map(|(material, metadata, created)| {
        Ok(Cached {
            material,
            metadata: serde_json::from_str(&metadata)?,
            created,
        })
    })
    .transpose()
}

pub(super) fn put(
    db: &Connection,
    ctx: &Context,
    scope: &str,
    slot: &str,
    material: &[u8],
    metadata: &Value,
) -> Result<(), Error> {
    if material.len() != 32 {
        return Err(Error::internal("Invalid SQS data key"));
    }
    if slot.starts_with("send:") {
        db.execute("DELETE FROM sqs_cache.data_keys WHERE scope=?1 AND requester=?2 AND slot LIKE 'send:%' AND slot<>?3",params![scope,requester(ctx),slot])?;
    } else {
        // Retain expired keys while messages still reference them: KMS outages may
        // need those keys. Reclaim obsolete reader entries when adding a new key.
        db.execute("DELETE FROM sqs_cache.data_keys AS c WHERE scope=?1 AND requester=?2 AND slot LIKE 'receive:%' AND NOT EXISTS(SELECT 1 FROM messages WHERE encryption IS NOT NULL AND json_extract(encryption,'$.DataKey.Id')=json_extract(c.metadata,'$.DataKey.Id'))",params![scope,requester(ctx)])?;
    }
    db.execute("INSERT OR REPLACE INTO sqs_cache.data_keys(scope,requester,slot,created,material,metadata) VALUES(?1,?2,?3,?4,?5,?6)",
        params![scope,requester(ctx),slot,now(),material,metadata.to_string()])?;
    Ok(())
}

#[cfg(feature = "discovery")]
pub(super) fn discard(
    db: &Connection,
    ctx: &Context,
    scope: &str,
    slot: &str,
) -> Result<(), Error> {
    db.execute(
        "DELETE FROM sqs_cache.data_keys WHERE scope=?1 AND requester=?2 AND slot=?3",
        params![scope, requester(ctx), slot],
    )?;
    Ok(())
}

pub(super) fn generate() -> (String, Vec<u8>) {
    (
        uuid::Uuid::new_v4().to_string(),
        Aes256Gcm::generate_key(&mut OsRng).to_vec(),
    )
}

pub(super) fn context(metadata: &Value) -> Value {
    json!({"aws:sqs:arn":metadata["QueueArn"],"MessageId":metadata["DataKey"]["Id"]})
}

pub(super) fn metadata(arn: &str, key: &str, id: &str, wrapped: &str, remote: bool) -> Value {
    let mut value =
        json!({"KmsKeyId":key,"QueueArn":arn,"DataKey":{"Id":id,"CiphertextBlob":wrapped}});
    if remote {
        value["Remote"] = json!(true);
    }
    value
}

pub(super) fn seal(
    material: &[u8],
    metadata: &Value,
    id: &str,
    body: &str,
) -> Result<String, Error> {
    // Authenticate the envelope as well as the message ID: changing either cannot
    // redirect a ciphertext to another queue/key, even while a cache is warm.
    encryption::seal(
        material,
        body.as_bytes(),
        &json!({"MessageId":id,"Encryption":metadata}),
    )
}
pub(super) fn open(
    material: &[u8],
    metadata: &Value,
    id: &str,
    ciphertext: &[u8],
) -> Result<Vec<u8>, Error> {
    encryption::open(
        material,
        ciphertext,
        &json!({"MessageId":id,"Encryption":metadata}),
    )
}

// Use the receiving queue's policy, including a DLQ with a different source key.
pub(super) fn consumer(db: &Connection, id: &str) -> Result<(String, i64), Error> {
    Ok(db.query_row("SELECT q.identity,CAST(COALESCE(json_extract(q.attributes,'$.KmsDataKeyReusePeriodSeconds'),300) AS INTEGER) FROM messages m JOIN queues q ON q.id=m.queue WHERE m.id=?1",[id],|r|Ok((r.get(0)?,r.get(1)?)))?)
}

pub(super) fn receive_slot(metadata: &Value) -> String {
    // Include the complete envelope, not a user-modifiable ID alone.
    use sha2::{Digest, Sha256};
    format!(
        "receive:{:x}",
        Sha256::digest(metadata.to_string().as_bytes())
    )
}

#[cfg(feature = "kms")]
pub(super) fn encrypt(
    db: &Connection,
    ctx: &Context,
    queue: &Queue,
    id: &str,
    body: &str,
    key: &str,
) -> Result<(String, Option<Value>), Error> {
    let slot = format!("send:{key}");
    let cached = get(db, ctx, &queue.identity, &slot)?;
    let (material, metadata) = match cached.filter(|c| c.fresh(period(queue))) {
        Some(c) => (c.material, c.metadata),
        None => {
            let (key_id, material) = generate();
            let arn = queue_arn(ctx, &queue.account, &queue.name);
            let context = json!({"aws:sqs:arn":arn,"MessageId":key_id});
            let (resolved, wrapped) =
                crate::kms::encrypt_queue_message(db, ctx, key, &material, &context)
                    .map_err(encryption::kms_error)?;
            let metadata = metadata(&arn, &resolved, &key_id, &STANDARD.encode(wrapped), false);
            put(db, ctx, &queue.identity, &slot, &material, &metadata)?;
            (material, metadata)
        }
    };
    Ok((seal(&material, &metadata, id, body)?, Some(metadata)))
}

#[cfg(feature = "kms")]
pub(super) fn decrypt(
    db: &Connection,
    ctx: &Context,
    id: &str,
    ciphertext: &[u8],
    metadata: &Value,
) -> Result<Vec<u8>, Error> {
    let (scope, period) = consumer(db, id)?;
    let slot = receive_slot(metadata);
    let cached = get(db, ctx, &scope, &slot)?;
    let material = match cached.filter(|c| c.fresh(period)) {
        Some(c) => c.material,
        None => {
            let wrapped = STANDARD
                .decode(required(&metadata["DataKey"], "CiphertextBlob")?)
                .map_err(|_| Error::new("KmsInvalidState", "Invalid SQS wrapped key"))?;
            let (_, material) = crate::kms::decrypt_queue_message(
                db,
                ctx,
                required(metadata, "KmsKeyId")?,
                &wrapped,
                &context(metadata),
            )
            .map_err(encryption::kms_error)?;
            put(db, ctx, &scope, &slot, &material, metadata)?;
            material
        }
    };
    open(&material, metadata, id, ciphertext)
}

#[cfg(feature = "discovery")]
pub(super) fn unavailable(error: &Error) -> bool {
    error.code == "ServiceDisabled" || error.status.is_server_error()
}
