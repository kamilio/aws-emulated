use super::{Attributes, Queue, queue_arn};
use crate::{Context, Error};
use aes_gcm::{
    Aes256Gcm, KeyInit,
    aead::{Aead, AeadCore, OsRng, Payload},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

pub(super) fn configure(attributes: &mut Attributes, changes: &Attributes) -> Result<(), Error> {
    let kms = changes
        .get("KmsMasterKeyId")
        .is_some_and(|value| !value.is_empty());
    if kms
        && changes
            .get("SqsManagedSseEnabled")
            .is_some_and(|value| value == "true")
    {
        return Err(Error::new(
            "InvalidAttributeValue",
            "Only one SQS encryption mode can be enabled",
        ));
    }
    if kms {
        attributes.insert("SqsManagedSseEnabled".into(), "false".into());
    }
    if changes
        .get("SqsManagedSseEnabled")
        .is_some_and(|value| value == "true")
    {
        attributes.remove("KmsMasterKeyId");
    }
    if attributes
        .get("KmsMasterKeyId")
        .is_some_and(|value| !value.is_empty())
    {
        attributes.insert("SqsManagedSseEnabled".into(), "false".into());
        attributes
            .entry("KmsDataKeyReusePeriodSeconds".into())
            .or_insert_with(|| "300".into());
    } else {
        attributes.remove("KmsMasterKeyId");
        attributes.remove("KmsDataKeyReusePeriodSeconds");
    }
    Ok(())
}

// An established key owner survives feature changes and disabling encryption.
pub(super) fn binding(db: &Connection, attributes: &Attributes) -> Result<Option<bool>, Error> {
    if attributes
        .get("KmsMasterKeyId")
        .is_none_or(String::is_empty)
    {
        return Ok(None);
    }
    let local: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='kms_keys')",
        [],
        |r| r.get(0),
    )?;
    Ok(Some(!local))
}

pub(super) fn encrypt(
    db: &Connection,
    ctx: &Context,
    queue: &Queue,
    id: &str,
    body: &str,
) -> Result<(String, Option<Value>), Error> {
    let owner = Context { account: queue.account.clone(), ..ctx.clone() };
    let ctx = &owner;
    let context = json!({"aws:sqs:arn":queue_arn(ctx,&queue.account,&queue.name),"MessageId":id});
    if let Some(key) = queue
        .attributes
        .get("KmsMasterKeyId")
        .filter(|value| !value.is_empty())
    {
        if queue.kms_remote == Some(true) {
            return Err(Error::new(
                "ServiceDisabled",
                "Independent SQS encryption requires prepared KMS delivery",
            ));
        }
        #[cfg(feature = "kms")]
        {
            let alias_arn = format!(
                "arn:{}:kms:{}:{}:alias/aws/sqs",
                ctx.partition(),
                ctx.region,
                ctx.account
            );
            let key = if key == "alias/aws/sqs" || key == &alias_arn {
                crate::kms::default_service_key(db, ctx, "sqs")
            } else {
                crate::kms::key_arn(db, ctx, key)
            }
            .map_err(kms_error)?;
            let ciphertext = crate::kms::encrypt_data(db, ctx, &key, body.as_bytes(), &context)
                .map_err(kms_error)?;
            return Ok((
                STANDARD.encode(ciphertext),
                Some(json!({"KmsKeyId":key,"QueueArn":context["aws:sqs:arn"]})),
            ));
        }
        #[cfg(not(feature = "kms"))]
        {
            let _ = key;
            return Err(Error::unsupported(
                "KMS-encrypted SQS messages require the kms feature",
            ));
        }
    }
    if queue
        .attributes
        .get("SqsManagedSseEnabled")
        .is_some_and(|value| value == "false")
    {
        return Ok((body.into(), None));
    }
    let existing = db
        .query_row(
            "SELECT id,material FROM sqs_keys WHERE queue=?1",
            [queue.id],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?)),
        )
        .optional()?;
    let (key, material) = if let Some(existing) = existing {
        existing
    } else {
        let key = uuid::Uuid::new_v4().to_string();
        let material = Aes256Gcm::generate_key(&mut OsRng).to_vec();
        db.execute(
            "INSERT INTO sqs_keys(id,queue,material) VALUES(?1,?2,?3)",
            params![key, queue.id, material],
        )?;
        (key, material)
    };
    let cipher = Aes256Gcm::new_from_slice(&material)
        .map_err(|_| Error::internal("Invalid SQS key material"))?;
    let nonce = Aes256Gcm::generate_nonce(&mut OsRng);
    let aad = serde_json::to_vec(&context)?;
    let ciphertext = cipher
        .encrypt(
            &nonce,
            Payload {
                msg: body.as_bytes(),
                aad: &aad,
            },
        )
        .map_err(|_| Error::internal("SQS encryption failed"))?;
    let mut stored = nonce.to_vec();
    stored.extend(ciphertext);
    Ok((
        STANDARD.encode(stored),
        Some(json!({"SqsKeyId":key,"QueueArn":context["aws:sqs:arn"]})),
    ))
}

#[cfg(feature = "discovery")]
pub(super) fn decrypt(
    db: &Connection,
    ctx: &Context,
    id: &str,
    body: &str,
    encryption: Option<&Value>,
) -> Result<String, Error> {
    decrypt_prepared(db, ctx, id, body, encryption, None)
}

pub(super) struct Decryption {
    pub(super) records: std::collections::BTreeMap<String, (String, Value, Result<String, Error>)>,
}

pub(super) fn decrypt_prepared(
    db: &Connection,
    ctx: &Context,
    id: &str,
    body: &str,
    encryption: Option<&Value>,
    prepared: Option<&Decryption>,
) -> Result<String, Error> {
    let Some(encryption) = encryption else {
        return Ok(body.into());
    };
    if encryption["Remote"] == true {
        if prepared.is_none() {
            return Err(Error::new(
                "ServiceDisabled",
                "Independent SQS messages require prepared KMS decryption",
            ));
        }
        let (_, _, result) = prepared
            .and_then(|p| p.records.get(id))
            .filter(|(saved, metadata, _)| saved == body && metadata == encryption)
            .ok_or_else(changed)?;
        return result.as_ref().cloned().map_err(|error| {
            let mut copy = Error::new(&error.code, &error.message);
            copy.status = error.status;
            copy
        });
    }
    let owner = Context { account: encryption["QueueArn"].as_str().and_then(|v| v.split(':').nth(4)).unwrap_or(&ctx.account).into(), ..ctx.clone() };
    let ctx = &owner;
    let context = json!({"aws:sqs:arn":encryption["QueueArn"],"MessageId":id});
    let ciphertext = STANDARD
        .decode(body)
        .map_err(|_| Error::internal("Invalid SQS ciphertext"))?;
    let plaintext = if let Some(key) = encryption["KmsKeyId"].as_str() {
        #[cfg(feature = "kms")]
        {
            crate::kms::decrypt_data(db, ctx, key, &ciphertext, &context).map_err(kms_error)?
        }
        #[cfg(not(feature = "kms"))]
        {
            let _ = (ctx, key);
            return Err(Error::unsupported(
                "Reading KMS-encrypted SQS messages requires the kms feature",
            ));
        }
    } else {
        let key = encryption["SqsKeyId"]
            .as_str()
            .ok_or_else(|| Error::internal("Missing SQS encryption key"))?;
        let material: Vec<u8> =
            db.query_row("SELECT material FROM sqs_keys WHERE id=?1", [key], |row| {
                row.get(0)
            })?;
        if ciphertext.len() < 28 {
            return Err(Error::internal("Invalid SQS ciphertext"));
        }
        let cipher = Aes256Gcm::new_from_slice(&material)
            .map_err(|_| Error::internal("Invalid SQS key material"))?;
        let aad = serde_json::to_vec(&context)?;
        cipher
            .decrypt(
                aes_gcm::Nonce::from_slice(&ciphertext[..12]),
                Payload {
                    msg: &ciphertext[12..],
                    aad: &aad,
                },
            )
            .map_err(|_| Error::internal("SQS ciphertext authentication failed"))?
    };
    String::from_utf8(plaintext).map_err(|_| Error::internal("Invalid SQS plaintext"))
}

pub(super) fn cleanup(db: &Connection) -> Result<(), Error> {
    db.execute("DELETE FROM sqs_keys WHERE queue IS NULL AND NOT EXISTS(SELECT 1 FROM messages WHERE json_extract(encryption,'$.SqsKeyId')=sqs_keys.id)",[])?;
    Ok(())
}
#[cfg(any(feature = "kms", feature = "discovery"))]
pub(super) fn kms_error(error: Error) -> Error {
    let code = match error.code.as_str() {
        "NotFoundException" => "KmsNotFound",
        "DisabledException" => "KmsDisabled",
        "KMSInvalidStateException" | "InvalidCiphertextException" => "KmsInvalidState",
        "InvalidKeyUsageException" => "KmsInvalidKeyUsage",
        "AccessDeniedException" => "KmsAccessDenied",
        _ => return error,
    };
    Error::new(code, error.message)
}

pub(super) fn changed() -> Error {
    Error::new(
        "RequestThrottled",
        "Queue or message changed during KMS processing; retry the request",
    )
}

pub(super) struct PreparedSend {
    pub(super) id: String,
    pub(super) ciphertext: String,
    pub(super) encryption: Value,
    pub(super) identity: String,
    pub(super) attributes: Attributes,
    pub(super) body: String,
}
impl PreparedSend {
    pub(super) fn validate(&self, queue: &Queue, body: &str) -> Result<(), Error> {
        if queue.identity != self.identity
            || queue.attributes != self.attributes
            || queue.kms_remote != Some(true)
            || body != self.body
        {
            return Err(changed());
        }
        Ok(())
    }
}
