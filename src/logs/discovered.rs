use super::*;
use crate::discovery::Discovery;
use base64::engine::general_purpose::STANDARD;
use encryption::{Decryption, Stored, changed, copy_error, kms_error, unavailable};

pub(super) async fn handle(
    store: &Store,
    services: Option<&Discovery>,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if !input.is_object() {
        return Err(invalid("Input must be an object"));
    }
    match action {
        "CreateLogGroup" | "AssociateKmsKey" => {
            configure(store, services, ctx, action, input).await
        }
        "PutLogEvents" => put(store, services, ctx, input).await,
        "GetLogEvents" | "FilterLogEvents" | "GetLogRecord" => {
            for _ in 0..3 {
                let pending = {
                    let db = store.lock()?;
                    if action == "GetLogRecord" {
                        let (row, stored) = insights::select_record(&db, ctx, input)?;
                        if stored.remote {
                            let context = encryption::context(
                                &arn(ctx, &row.group),
                                &row.stream_id,
                                stored.id.as_deref().unwrap_or(""),
                                row.timestamp,
                                row.ingested,
                            );
                            vec![(stored, context)]
                        } else {
                            Vec::new()
                        }
                    } else {
                        events::prepare_read(&db, ctx, action, input)?.pending()
                    }
                };
                let prepared = decrypt(services, ctx, pending).await;
                let result = {
                    let mut db = store.lock()?;
                    let tx = db.transaction()?;
                    let result = dispatch_prepared(&tx, ctx, action, input, None, Some(&prepared));
                    if result.is_ok() {
                        tx.commit()?;
                    }
                    result
                };
                match result {
                    Err(error) if error.code == "OperationAbortedException" => continue,
                    result => return result,
                }
            }
            Err(changed())
        }
        _ => super::handle(store, ctx, action, input),
    }
}

async fn configure(
    store: &Store,
    services: Option<&Discovery>,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "CreateLogGroup" && input.get("kmsKeyId").is_none_or(|v| v.is_null()) {
        return super::handle(store, ctx, action, input);
    }
    let key = required(input, "kmsKeyId")?;
    encryption::validate_key(ctx, key)?;
    let before = {
        let db = store.lock()?;
        let before = if action == "AssociateKmsKey" {
            let (id, _) = group(&db, ctx, encryption::selector(input)?)?;
            let binding = encryption::binding(&db, &id)?;
            Some((id, binding))
        } else {
            valid_group(required(input, "logGroupName")?)?;
            None
        };
        let local: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='kms_keys')",
            [],
            |r| r.get(0),
        )?;
        if !before.as_ref().is_some_and(|(_, binding)| binding.0) && (local || services.is_none()) {
            drop(db);
            return super::handle(store, ctx, action, input);
        }
        before
    };
    let response = services
        .ok_or_else(unavailable)?
        .json(
            ctx,
            "kms",
            "TrentService.DescribeKey",
            &json!({"KeyId":key}),
        )
        .await
        .map_err(kms_error)?;
    let metadata = &response["KeyMetadata"];
    if metadata["Arn"] != key
        || metadata["KeyState"] != "Enabled"
        || metadata["KeySpec"] != "SYMMETRIC_DEFAULT"
        || metadata["KeyUsage"] != "ENCRYPT_DECRYPT"
    {
        return Err(invalid("Logs requires an enabled symmetric KMS key"));
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    if let Some((id, binding)) = before {
        let (current, _) = group(&tx, ctx, encryption::selector(input)?)?;
        if current != id || encryption::binding(&tx, &current)? != binding {
            return Err(changed());
        }
    }
    let validated = encryption::ValidatedKey {
        arn: key.to_owned(),
        remote: true,
    };
    let result = dispatch_prepared(&tx, ctx, action, input, Some(&validated), None)?;
    tx.commit()?;
    Ok(result)
}

async fn put(
    store: &Store,
    services: Option<&Discovery>,
    ctx: &Context,
    input: &Value,
) -> Result<Value, Error> {
    let mut original = None;
    for _ in 0..3 {
        let pending = {
            let db = store.lock()?;
            let pending = events::prepare_put(&db, ctx, input, false)?;
            let identity = (pending.group_id.clone(), pending.stream.clone());
            if original.as_ref().is_some_and(|saved| saved != &identity) {
                return Err(changed());
            }
            original = Some(identity);
            if !pending.binding.0 || !pending.group["kmsKeyId"].is_string() {
                drop(db);
                return super::handle(store, ctx, "PutLogEvents", input);
            }
            pending
        };
        let key = required(&pending.group, "kmsKeyId")?;
        let mut stored = Vec::with_capacity(pending.accepted.len());
        let mut records = Vec::with_capacity(pending.accepted.len());
        for (timestamp, message) in pending.records() {
            let id = uuid::Uuid::new_v4().to_string();
            records.push(json!({"KeyId":key,"Plaintext":STANDARD.encode(message.as_bytes()),"EncryptionContext":encryption::context(required(&pending.group,"logGroupArn")?, &pending.stream, &id, timestamp, pending.now)}));
            stored.push(Stored {
                key: Some(key.to_owned()),
                ciphertext: None,
                id: Some(id),
                bytes: Some(message.len() as u32),
                remote: true,
            });
        }
        let primary_count = stored.len();
        for ((timestamp,_),message) in pending.accepted.iter().zip(&pending.transformed) {
            if let Some(message)=message {
                let id=uuid::Uuid::new_v4().to_string();
                records.push(json!({"KeyId":key,"Plaintext":STANDARD.encode(message.as_bytes()),"EncryptionContext":encryption::context(required(&pending.group,"logGroupArn")?, &pending.stream, &id, *timestamp, pending.now)}));
                stored.push(Stored{key:Some(key.to_owned()),ciphertext:None,id:Some(id),bytes:Some(message.len() as u32),remote:true});
            }
        }
        let mut offset=0;
        while offset<records.len() {
            let mut end=offset;let mut bytes=0;
            while end<records.len() && end-offset<10000 {
                let size=records[end]["Plaintext"].as_str().expect("encoded message").len();
                if end>offset && bytes+size>4*1024*1024 {break;}
                bytes+=size;end+=1;
            }
            let records=&records[offset..end];let stored=&mut stored[offset..end];offset=end;
            let response = services
                .ok_or_else(unavailable)?
                .json(
                    ctx,
                    "kms",
                    "AwsEmulatedKms.EncryptLogEvents",
                    &json!({"Records":records}),
                )
                .await
                .map_err(kms_error)?;
            let values = response["Records"]
                .as_array()
                .filter(|v| v.len() == stored.len())
                .ok_or_else(|| Error::internal("Invalid KMS Logs ciphertext batch"))?;
            for (stored, value) in stored.iter_mut().zip(values) {
                if value["KeyId"] != key {
                    return Err(Error::internal("KMS returned a different Logs key"));
                }
                stored.ciphertext = Some(
                    STANDARD
                        .decode(required(value, "CiphertextBlob")?)
                        .map_err(|_| Error::internal("Invalid KMS Logs ciphertext"))?,
                );
            }
        }
        let mut extra=stored.split_off(primary_count).into_iter();
        let transformed_stored=pending.transformed.iter().map(|message|message.as_ref().map(|_|extra.next().expect("encrypted transformed record"))).collect();
        let result = {
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            authorization::check(&tx, ctx, "PutLogEvents", input)?;
            expire_events(&tx, ctx)?;
            let result = events::commit_put(&tx, ctx, input, pending, stored, transformed_stored);
            if result.is_ok() {
                tx.commit()?;
            }
            result
        };
        match result {
            Err(error) if error.code == "OperationAbortedException" => continue,
            result => return result,
        }
    }
    Err(changed())
}

/// Per-record failures are consumed only when a reader reaches that record.
/// The selected ciphertext and context are checked again before using plaintext.
pub(super) async fn decrypt(
    services: Option<&Discovery>,
    ctx: &Context,
    pending: Vec<(Stored, Value)>,
) -> Decryption {
    let mut prepared = Decryption::default();
    if pending.is_empty() {
        return prepared;
    }
    let records: Vec<_> = pending.iter().map(|(stored, context)| json!({"KeyId":stored.key,"CiphertextBlob":STANDARD.encode(stored.ciphertext.as_deref().unwrap_or_default()),"EncryptionContext":context})).collect();
    let response = match services {
        Some(services) => services
            .json(
                ctx,
                "kms",
                "AwsEmulatedKms.DecryptLogEvents",
                &json!({"Records":records}),
            )
            .await
            .map_err(kms_error),
        None => Err(unavailable()),
    };
    let response = response.and_then(|response| {
        response["Records"]
            .as_array()
            .filter(|v| v.len() == pending.len())
            .cloned()
            .ok_or_else(|| Error::internal("Invalid KMS Logs plaintext batch"))
    });
    for (index, (stored, context)) in pending.into_iter().enumerate() {
        let result = response.as_ref().map_err(copy_error).and_then(|values| {
            let value = &values[index];
            if value["KeyId"].as_str() != stored.key.as_deref() {
                return Err(Error::internal("KMS returned a different Logs key"));
            }
            if let Some(failure) = value.get("Error") {
                let mut error =
                    Error::new(required(failure, "Code")?, required(failure, "Message")?);
                error.status = failure["Status"]
                    .as_u64()
                    .and_then(|v| u16::try_from(v).ok())
                    .and_then(|v| axum::http::StatusCode::from_u16(v).ok())
                    .filter(|s| s.is_client_error() || s.is_server_error())
                    .ok_or_else(|| Error::internal("Invalid KMS error status"))?;
                return Err(kms_error(error));
            }
            let data = STANDARD
                .decode(required(value, "Plaintext")?)
                .map_err(|_| Error::internal("Invalid KMS Logs plaintext"))?;
            if stored.bytes.map(|v| v as usize) != Some(data.len()) {
                return Err(invalid("Invalid encrypted log size"));
            }
            String::from_utf8(data).map_err(|_| invalid("Invalid encrypted log message"))
        });
        prepared.records.insert(
            stored.id.clone().unwrap_or_default(),
            (stored, context, result),
        );
    }
    prepared
}
