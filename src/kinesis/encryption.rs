use super::*;

#[cfg(feature = "kms")]
fn kms_error(error: Error) -> Error {
    let code = match error.code.as_str() {
        "NotFoundException" => "KMSNotFoundException",
        "DisabledException" => "KMSDisabledException",
        "InvalidKeyUsageException"
        | "InvalidCiphertextException"
        | "IncorrectKeyException"
        | "KMSInvalidStateException" => "KMSInvalidStateException",
        "AccessDeniedException" => "KMSAccessDeniedException",
        _ => return error,
    };
    Error::new(code, error.message)
}

#[cfg(feature = "kms")]
fn resolve(db: &Connection, ctx: &Context, id: &str) -> Result<String, Error> {
    if id == "alias/aws/kinesis"
        || id
            == format!(
                "arn:{}:kms:{}:{}:alias/aws/kinesis",
                ctx.partition(),
                ctx.region,
                ctx.account
            )
    {
        crate::kms::default_service_key(db, ctx, "kinesis")
    } else {
        crate::kms::key_arn(db, ctx, id)
    }
    .map_err(kms_error)
}

pub(super) fn configure(
    db: &Connection,
    ctx: &Context,
    stream: &mut Stream,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if required(input, "EncryptionType")? != "KMS" {
        return Err(invalid("EncryptionType must be KMS"));
    }
    let id = required(input, "KeyId")?;
    if id.len() > 2048 {
        return Err(invalid("KeyId exceeds 2048 characters"));
    }
    #[cfg(feature = "kms")]
    {
        if action == "StartStreamEncryption" {
            resolve(db, ctx, id)?;
            stream.doc["EncryptionType"] = json!("KMS");
            stream.doc["KeyId"] = json!(id);
        } else {
            if stream.doc["EncryptionType"] != "KMS" {
                return Err(invalid("Stream encryption is not enabled"));
            }
            // Disabling encryption must work even when the old key is disabled.
            crate::kms::existing_key_arn(db, ctx, id).map_err(|e| invalid(e.message))?;
            stream.doc["EncryptionType"] = json!("NONE");
            stream.doc.as_object_mut().expect("stream").remove("KeyId");
        }
        save(db, stream)?;
        Ok(json!({}))
    }
    #[cfg(not(feature = "kms"))]
    {
        let _ = (db, ctx, stream, action);
        Err(Error::unsupported(
            "Kinesis encryption requires the kms feature",
        ))
    }
}

pub(super) fn key(
    db: &Connection,
    ctx: &Context,
    stream: &Stream,
) -> Result<Option<String>, Error> {
    if stream.doc["EncryptionType"] != "KMS" {
        return Ok(None);
    }
    #[cfg(feature = "kms")]
    {
        resolve(db, ctx, required(&stream.doc, "KeyId")?).map(Some)
    }
    #[cfg(not(feature = "kms"))]
    {
        let _ = (db, ctx);
        Err(Error::unsupported(
            "Writing encrypted Kinesis records requires the kms feature",
        ))
    }
}

#[cfg(feature = "kms")]
fn context(arn: &str, shard: &str, seq: i64, partition: &str) -> Value {
    json!({"aws:kinesis:arn":arn,"ShardId":shard,"SequenceNumber":records::sequence(seq),"PartitionKey":partition})
}

pub(super) fn encrypt(
    db: &Connection,
    ctx: &Context,
    arn: &str,
    shard: &str,
    seq: i64,
    partition: &str,
    data: &[u8],
    key: &str,
) -> Result<Vec<u8>, Error> {
    #[cfg(feature = "kms")]
    {
        crate::kms::encrypt_data(db, ctx, key, data, &context(arn, shard, seq, partition))
            .map_err(kms_error)
    }
    #[cfg(not(feature = "kms"))]
    {
        let _ = (db, ctx, arn, shard, seq, partition, data, key);
        Err(Error::unsupported(
            "Writing encrypted Kinesis records requires the kms feature",
        ))
    }
}

pub(crate) fn decrypt(
    db: &Connection,
    ctx: &Context,
    arn: &str,
    shard: &str,
    seq: i64,
    partition: &str,
    data: Vec<u8>,
    key: Option<&str>,
) -> Result<Vec<u8>, Error> {
    let Some(key) = key else {
        return Ok(data);
    };
    #[cfg(feature = "kms")]
    {
        crate::kms::decrypt_data(db, ctx, key, &data, &context(arn, shard, seq, partition))
            .map_err(kms_error)
    }
    #[cfg(not(feature = "kms"))]
    {
        let _ = (db, ctx, arn, shard, seq, partition, key);
        Err(Error::unsupported(
            "Reading encrypted Kinesis records requires the kms feature",
        ))
    }
}
