use super::*;

#[cfg(feature = "kms")]
fn kms_error(error: Error) -> Error {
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

pub(super) fn key(db: &Connection, ctx: &Context, key: &str) -> Result<String, Error> {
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

pub(super) fn associate(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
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
    let (id, mut document) = group(db, ctx, name)?;
    if action == "AssociateKmsKey" {
        document["kmsKeyId"] = json!(key(db, ctx, required(input, "kmsKeyId")?)?);
    } else {
        document.as_object_mut().expect("group").remove("kmsKeyId");
    }
    db.execute(
        "UPDATE logs_groups SET document=?2 WHERE id=?1",
        params![id, document.to_string()],
    )?;
    Ok(json!({}))
}

// Plain events from existing databases have no encryption columns populated.
#[derive(Default)]
pub(super) struct Stored {
    pub key: Option<String>,
    pub ciphertext: Option<Vec<u8>>,
    pub id: Option<String>,
    pub bytes: Option<u32>,
}
impl Stored {
    pub fn read(row: &rusqlite::Row<'_>, offset: usize) -> rusqlite::Result<Self> {
        Ok(Self {
            key: row.get(offset)?,
            ciphertext: row.get(offset + 1)?,
            id: row.get(offset + 2)?,
            bytes: row.get(offset + 3)?,
        })
    }
    pub fn size(&self, message: &str) -> usize {
        self.bytes.map_or(message.len(), |bytes| bytes as usize)
    }
}

#[cfg(feature = "kms")]
fn context(group: &str, stream: &str, id: &str, timestamp: i64, ingested: i64) -> Value {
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
) -> Result<String, Error> {
    let Some(key) = &stored.key else {
        if stored.ciphertext.is_some() || stored.id.is_some() || stored.bytes.is_some() {
            return Err(invalid("Invalid encrypted log event"));
        }
        return Ok(message);
    };
    if !message.is_empty() {
        return Err(invalid("Invalid encrypted log event"));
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
