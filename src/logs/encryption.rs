use super::*;

#[cfg(any(feature = "kms", feature = "discovery"))]
pub(super) fn kms_error(error: Error) -> Error {
    match error.code.as_str() {
        "NotFoundException"
        | "DisabledException"
        | "InvalidKeyUsageException"
        | "InvalidCiphertextException"
        | "IncorrectKeyException"
        | "KMSInvalidStateException"
        | "AccessDeniedException" => {
            invalid(format!("Unable to use Logs KMS key: {}", error.message))
        }
        _ => error,
    }
}

pub(super) struct ValidatedKey {
    pub arn: String,
    pub remote: bool,
}

pub(super) fn validate_key(ctx: &Context, key: &str) -> Result<(), Error> {
    let prefix = format!(
        "arn:{}:kms:{}:{}:key/",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    if key.len() > 256
        || !key
            .strip_prefix(&prefix)
            .is_some_and(|id| !id.is_empty() && !id.contains('/'))
    {
        return Err(invalid(
            "kmsKeyId must be a key ARN in this account and region",
        ));
    }
    Ok(())
}

pub(super) fn key(
    db: &Connection,
    ctx: &Context,
    key: &str,
    validated: Option<&ValidatedKey>,
) -> Result<String, Error> {
    validate_key(ctx, key)?;
    if let Some(validated) = validated {
        if validated.arn != key {
            return Err(changed());
        }
        return Ok(validated.arn.clone());
    }
    #[cfg(feature = "kms")]
    {
        crate::kms::key_arn(db, ctx, key).map_err(kms_error)
    }
    #[cfg(not(feature = "kms"))]
    {
        let _ = db;
        Err(Error::unsupported(
            "Logs encryption requires the kms feature",
        ))
    }
}

pub(super) fn selector(input: &Value) -> Result<&str, Error> {
    let name = match (
        input.get("logGroupName").filter(|v| !v.is_null()),
        input.get("resourceIdentifier").filter(|v| !v.is_null()),
    ) {
        (Some(_), None) => required(input, "logGroupName")?,
        (None, Some(_)) => {
            let resource = required(input, "resourceIdentifier")?;
            if resource.contains(":query-result:") {
                return Err(invalid("Logs query-result encryption is not supported"));
            }
            if !resource.starts_with("arn:") {
                return Err(invalid("resourceIdentifier must be a log group ARN"));
            }
            resource
        }
        _ => {
            return Err(invalid(
                "Specify exactly one logGroupName or resourceIdentifier",
            ));
        }
    };
    if name.trim().is_empty() {
        return Err(invalid("Log group selector must not be blank"));
    }
    Ok(name)
}

pub(super) fn associate(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    validated: Option<&ValidatedKey>,
) -> Result<Value, Error> {
    let name = selector(input)?;
    let (id, mut document) = group(db, ctx, name)?;
    if action == "AssociateKmsKey" {
        if binding(db, &id)?.0 && validated.is_none() {
            return Err(unavailable());
        }
        document["kmsKeyId"] = json!(key(db, ctx, required(input, "kmsKeyId")?, validated)?);
    } else {
        document.as_object_mut().expect("group").remove("kmsKeyId");
    }
    db.execute(
        "UPDATE logs_groups SET document=?2,kms_remote=COALESCE(?3,kms_remote),kms_revision=?4 WHERE id=?1",
        params![id, document.to_string(), validated.map(|v| v.remote), uuid::Uuid::new_v4().to_string()],
    )?;
    Ok(json!({}))
}

// Plain events from existing databases have no encryption columns populated.
#[derive(Clone, Default, PartialEq)]
pub(super) struct Stored {
    pub key: Option<String>,
    pub ciphertext: Option<Vec<u8>>,
    pub id: Option<String>,
    pub bytes: Option<u32>,
    pub remote: bool,
}
impl Stored {
    pub fn read(row: &rusqlite::Row<'_>, offset: usize) -> rusqlite::Result<Self> {
        Ok(Self {
            key: row.get(offset)?,
            ciphertext: row.get(offset + 1)?,
            id: row.get(offset + 2)?,
            bytes: row.get(offset + 3)?,
            remote: row.get(offset + 4)?,
        })
    }
    pub fn size(&self, message: &str) -> usize {
        self.bytes.map_or(message.len(), |bytes| bytes as usize)
    }
}

pub(super) fn context(group: &str, stream: &str, id: &str, timestamp: i64, ingested: i64) -> Value {
    json!({"aws:logs:arn":group,"StreamId":stream,"EventId":id,"Timestamp":timestamp.to_string(),"Ingested":ingested.to_string()})
}

pub(super) fn encrypt(
    db: &Connection,
    ctx: &Context,
    group: &Value,
    stream: &str,
    timestamp: i64,
    ingested: i64,
    message: &str,
) -> Result<Stored, Error> {
    let Some(key) = group["kmsKeyId"].as_str() else {
        return Ok(Stored::default());
    };
    #[cfg(feature = "kms")]
    {
        let id = uuid::Uuid::new_v4().to_string();
        let ciphertext = crate::kms::encrypt_data(
            db,
            ctx,
            key,
            message.as_bytes(),
            &context(
                required(group, "logGroupArn")?,
                stream,
                &id,
                timestamp,
                ingested,
            ),
        )
        .map_err(kms_error)?;
        Ok(Stored {
            key: Some(key.to_owned()),
            ciphertext: Some(ciphertext),
            id: Some(id),
            bytes: Some(message.len() as u32),
            remote: false,
        })
    }
    #[cfg(not(feature = "kms"))]
    {
        let _ = (db, ctx, stream, timestamp, ingested, message, key);
        Err(Error::unsupported(
            "Writing encrypted logs requires the kms feature",
        ))
    }
}

pub(super) fn decrypt(
    db: &Connection,
    ctx: &Context,
    group: &str,
    stream: &str,
    timestamp: i64,
    ingested: i64,
    message: String,
    stored: &Stored,
    prepared: Option<&Decryption>,
) -> Result<String, Error> {
    let Some(key) = &stored.key else {
        if stored.ciphertext.is_some()
            || stored.id.is_some()
            || stored.bytes.is_some()
            || stored.remote
        {
            return Err(invalid("Invalid encrypted log event"));
        }
        return Ok(message);
    };
    if !message.is_empty() {
        return Err(invalid("Invalid encrypted log event"));
    }
    if stored.remote {
        let id = stored
            .id
            .as_deref()
            .ok_or_else(|| invalid("Missing log encryption identity"))?;
        let context = context(group, stream, id, timestamp, ingested);
        let value = prepared
            .and_then(|p| p.records.get(id))
            .filter(|(saved, scope, _)| saved == stored && scope == &context)
            .ok_or_else(changed)?;
        return value.2.as_ref().cloned().map_err(copy_error);
    }
    #[cfg(feature = "kms")]
    {
        let ciphertext = stored
            .ciphertext
            .as_deref()
            .ok_or_else(|| invalid("Missing log ciphertext"))?;
        let id = stored
            .id
            .as_deref()
            .ok_or_else(|| invalid("Missing log encryption identity"))?;
        let data = crate::kms::decrypt_data(
            db,
            ctx,
            key,
            ciphertext,
            &context(group, stream, id, timestamp, ingested),
        )
        .map_err(kms_error)?;
        if stored.bytes.map(|bytes| bytes as usize) != Some(data.len()) {
            return Err(invalid("Invalid encrypted log size"));
        }
        String::from_utf8(data).map_err(|_| invalid("Invalid encrypted log message"))
    }
    #[cfg(not(feature = "kms"))]
    {
        let _ = (db, ctx, group, stream, timestamp, ingested, key);
        Err(Error::unsupported(
            "Reading encrypted logs requires the kms feature",
        ))
    }
}

pub(super) fn binding(db: &Connection, group: &str) -> Result<(bool, String), Error> {
    Ok(db.query_row(
        "SELECT kms_remote,kms_revision FROM logs_groups WHERE id=?1",
        [group],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?)
}

pub(super) fn unavailable() -> Error {
    Error::new(
        "ServiceDisabled",
        "Independent Logs encryption requires KMS discovery",
    )
}
pub(super) fn changed() -> Error {
    Error::new(
        "OperationAbortedException",
        "Logs changed during KMS processing; retry the request",
    )
}
pub(super) fn copy_error(error: &Error) -> Error {
    let mut copied = Error::new(&error.code, &error.message);
    copied.status = error.status;
    copied
}

#[derive(Default)]
pub(super) struct Decryption {
    pub records: std::collections::HashMap<String, (Stored, Value, Result<String, Error>)>,
}
