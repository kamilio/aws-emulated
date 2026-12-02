//! Scoped full-size stream cryptography for independently running Kinesis.
use super::*;

pub fn records(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let entries = input["Records"]
        .as_array()
        .filter(|v| !v.is_empty() && v.len() <= 10001)
        .ok_or_else(|| validation("Expected a bounded stream record batch"))?;
    let decrypt = action == "DecryptKinesisRecords";
    if !decrypt && action != "EncryptKinesisRecords" {
        return Err(Error::unsupported(action));
    }
    let mut total = 0;
    let mut results = Vec::with_capacity(entries.len());
    let db = store.lock()?;
    for entry in entries {
        let context = &entry["EncryptionContext"];
        let arn = required(context, "aws:kinesis:arn")?;
        let prefix = format!(
            "arn:{}:kinesis:{}:{}:stream/",
            ctx.partition(),
            ctx.region,
            ctx.account
        );
        if arn
            .strip_prefix(&prefix)
            .is_none_or(|name| name.is_empty() || name.contains('/'))
            || context.as_object().is_none_or(|v| v.len() != 4)
            || !required(context, "ShardId")?.starts_with("shardId-")
            || required(context, "SequenceNumber")?
                .parse::<i64>()
                .ok()
                .is_none_or(|n| n < 1)
            || required(context, "PartitionKey")?.chars().count() > 256
        {
            return Err(validation(
                "Stream encryption context must match the caller and record",
            ));
        }
        let bytes = decode(
            entry,
            if decrypt {
                "CiphertextBlob"
            } else {
                "Plaintext"
            },
        )?;
        total += bytes.len();
        if bytes.len() > 10 * 1024 * 1024 + 128 || total > 32 * 1024 * 1024 {
            return Err(validation(
                "Stream cryptography batch exceeds its byte limit",
            ));
        }
        let result = (|| {
            let key = if decrypt {
                decryption_key(
                    &db,
                    ctx,
                    &bytes,
                    Some(required(entry, "KeyId")?),
                    "SYMMETRIC_DEFAULT",
                )?
            } else {
                load(&db, ctx, required(entry, "KeyId")?)?
            };
            let data = if decrypt {
                decrypt_payload(&key, &bytes, Some(context), "SYMMETRIC_DEFAULT")?
            } else {
                encrypt(&key, &bytes, Some(context), "SYMMETRIC_DEFAULT")?
            };
            Ok::<_, Error>(if decrypt {
                json!({"KeyId":key.metadata["Arn"],"Plaintext":STANDARD.encode(data)})
            } else {
                json!({"KeyId":key.metadata["Arn"],"CiphertextBlob":STANDARD.encode(data)})
            })
        })();
        // Readers select a bounded superset before applying their exact byte limit.
        // A key failure must affect only records they actually consume.
        results.push(match result {
            Ok(value) => value,
            Err(error) if decrypt => json!({"KeyId":entry["KeyId"],"Error":{"Code":error.code,"Message":error.message,"Status":error.status.as_u16()}}),
            Err(error) => return Err(error),
        });
    }
    Ok(json!({"Records":results}))
}
