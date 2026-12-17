use super::*;
use crate::discovery::Discovery;
use base64::{Engine, engine::general_purpose::STANDARD};

fn unavailable() -> Error {
    Error::new(
        "ServiceDisabled",
        "Independent stream encryption requires KMS discovery",
    )
}
fn changed() -> Error {
    Error::new(
        "ResourceInUseException",
        "The stream changed during KMS processing; retry the request",
    )
}

pub async fn handle(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    services: Option<&Discovery>,
) -> Result<Value, Error> {
    validate_request(input)?;
    match action {
        "ReceiveQueueRecords" | "ReceiveDeadLetterQueueRecords" => queues::receive(store,ctx,action,input).await,
        "StartStreamEncryption" | "StopStreamEncryption" => {
            configure(store, ctx, action, input, services).await
        }
        "PutRecord" | "PutRecords" => put(store, ctx, action, input, services).await,
        "GetRecords" => {
            for _ in 0..3 {
                let (stream, shard, after, limit) = {
                    let db = store.lock()?;
                    let saved = untoken(&db, ctx, "iterator", required(input, "ShardIterator")?)?;
                    let stream = load(&db, ctx, &saved)?;
                    if saved["id"] != stream.id {
                        return Err(invalid("Stream was replaced"));
                    }
                    (
                        stream,
                        required(&saved, "shard")?.to_owned(),
                        saved["after"]
                            .as_i64()
                            .ok_or_else(|| invalid("Invalid iterator"))?,
                        number(input, "Limit", 10000, 1, 10000)?,
                    )
                };
                let prepared = prepare_decryption(
                    store,
                    ctx,
                    stream.id,
                    Some(&shard),
                    after,
                    None,
                    after,
                    &[],
                    limit,
                    10 * 1024 * 1024,
                    services,
                )
                .await?;
                match handle_prepared(store, ctx, action, input, Some(&prepared)) {
                    Err(error) if error.code == "ResourceInUseException" => continue,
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
    ctx: &Context,
    action: &str,
    input: &Value,
    services: Option<&Discovery>,
) -> Result<Value, Error> {
    if required(input, "EncryptionType")? != "KMS" {
        return Err(invalid("EncryptionType must be KMS"));
    }
    let key = required(input, "KeyId")?;
    if key.len() > 2048 {
        return Err(invalid("KeyId exceeds 2048 characters"));
    }
    let before = {
        let db = store.lock()?;
        let stream = load(&db, ctx, input)?;
        let local: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='kms_keys')",
            [],
            |r| r.get(0),
        )?;
        if !stream.kms_remote && (local || services.is_none()) {
            drop(db);
            return super::handle(store, ctx, action, input);
        }
        stream
    };
    if action == "StopStreamEncryption" && before.doc["EncryptionType"] != "KMS" {
        return Err(invalid("Stream encryption is not enabled"));
    }
    let services = services.ok_or_else(unavailable)?;
    let result = services
        .json(
            ctx,
            "kms",
            "TrentService.DescribeKey",
            &json!({"KeyId":key}),
        )
        .await
        .map_err(encryption::kms_error)?;
    let metadata = &result["KeyMetadata"];
    if action == "StartStreamEncryption" {
        if metadata["KeyState"] == "Disabled" {
            return Err(Error::new("KMSDisabledException", "Key is disabled"));
        }
        if metadata["KeyState"] != "Enabled" {
            return Err(Error::new("KMSInvalidStateException", "Key is not enabled"));
        }
        if metadata["KeySpec"] != "SYMMETRIC_DEFAULT" || metadata["KeyUsage"] != "ENCRYPT_DECRYPT" {
            return Err(Error::new(
                "KMSInvalidStateException",
                "Kinesis requires a symmetric encryption key",
            ));
        }
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let mut current = load(&tx, ctx, input)?;
    if current.id != before.id
        || current.doc["EncryptionType"] != before.doc["EncryptionType"]
        || current.doc["KeyId"] != before.doc["KeyId"]
        || current.kms_remote != before.kms_remote
    {
        return Err(changed());
    }
    current.kms_remote = true;
    if action == "StartStreamEncryption" {
        current.doc["EncryptionType"] = json!("KMS");
        current.doc["KeyId"] = json!(key);
    } else {
        current.doc["EncryptionType"] = json!("NONE");
        current.doc.as_object_mut().expect("stream").remove("KeyId");
    }
    save(&tx, &current)?;
    tx.commit()?;
    Ok(json!({}))
}

fn next_sequence(db: &Connection) -> Result<i64, Error> {
    Ok(db.query_row(
        "SELECT COALESCE((SELECT seq FROM sqlite_sequence WHERE name='kinesis_records'),0)+1",
        [],
        |r| r.get(0),
    )?)
}
pub(crate) struct PreparedPut {
    stream: Stream,
    input: Value,
    action: String,
    entries: Vec<(String, Vec<u8>, String)>,
    start: i64,
    encrypted: Vec<(String, Vec<u8>)>,
}

pub(crate) async fn prepare_put(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    services: Option<&Discovery>,
) -> Result<Option<PreparedPut>, Error> {
    validate_request(input)?;
    let (stream, entries, start) = {
        let db = store.lock()?;
        let stream = load(&db, ctx, input)?;
        if !stream.kms_remote || stream.doc["EncryptionType"] != "KMS" {
            return Ok(None);
        }
        let entries = records::entries(&db, &stream, action, input)?;
        (stream, entries, next_sequence(&db)?)
    };
    let request=entries.iter().enumerate().map(|(i,(partition,data,shard))|json!({"KeyId":stream.doc["KeyId"],"Plaintext":STANDARD.encode(data),"EncryptionContext":encryption::context(stream.doc["StreamARN"].as_str().expect("arn"),shard,start+i as i64,partition)})).collect::<Vec<_>>();
    let response = services
        .ok_or_else(unavailable)?
        .json(
            ctx,
            "kms",
            "AwsEmulatedKms.EncryptKinesisRecords",
            &json!({"Records":request}),
        )
        .await
        .map_err(encryption::kms_error)?;
    let encrypted = response["Records"]
        .as_array()
        .filter(|v| v.len() == entries.len())
        .ok_or_else(|| Error::internal("Invalid KMS stream batch"))?
        .iter()
        .map(|v| {
            Ok((
                required(v, "KeyId")?.to_owned(),
                STANDARD
                    .decode(required(v, "CiphertextBlob")?)
                    .map_err(|_| Error::internal("Invalid KMS ciphertext"))?,
            ))
        })
        .collect::<Result<Vec<_>, Error>>()?;
    Ok(Some(PreparedPut {
        stream,
        input: input.clone(),
        action: action.to_owned(),
        entries,
        start,
        encrypted,
    }))
}
impl PreparedPut {
    pub(crate) fn commit(&self, db: &Connection, ctx: &Context) -> Result<Value, Error> {
        let current = load(db, ctx, &self.input)?;
        if current.id != self.stream.id
            || current.doc["KeyId"] != self.stream.doc["KeyId"]
            || current.doc["EncryptionType"] != self.stream.doc["EncryptionType"]
            || current.kms_remote != self.stream.kms_remote
            || records::entries(db, &current, &self.action, &self.input)? != self.entries
            || next_sequence(db)? != self.start
        {
            return Err(changed());
        }
        db.execute(
            "DELETE FROM kinesis_records WHERE stream=?1 AND arrival<?2",
            params![
                current.id,
                now() - current.doc["RetentionPeriodHours"].as_f64().unwrap_or(24.0) * 3600.0
            ],
        )?;
        let mut records = Vec::with_capacity(self.entries.len());
        for (i, ((partition, _, shard), (key, ciphertext))) in
            self.entries.iter().zip(&self.encrypted).enumerate()
        {
            let seq = self.start + i as i64;
            db.execute("INSERT INTO kinesis_records(seq,stream,shard,partition_key,data,arrival,kms_key,kms_remote) VALUES(?1,?2,?3,?4,?5,?6,?7,1)",params![seq,current.id,shard,partition,ciphertext,now(),key])?;
            records.push(json!({"ShardId":shard,"SequenceNumber":records::sequence(seq)}));
        }
        Ok(if self.action == "PutRecord" {
            let mut value = records.remove(0);
            value["EncryptionType"] = json!("KMS");
            value
        } else {
            json!({"Records":records,"EncryptionType":"KMS","FailedRecordCount":0})
        })
    }
}
async fn put(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    services: Option<&Discovery>,
) -> Result<Value, Error> {
    let mut original = None;
    for _ in 0..8 {
        let Some(prepared) = prepare_put(store, ctx, action, input, services).await? else {
            if let Some(original) = original {
                let mut db = store.lock()?;
                let tx = db.transaction()?;
                let stream = load(&tx, ctx, input)?;
                if stream.id != original {
                    return Err(changed());
                }
                let result = records::put(&tx, ctx, &stream, action, input)?;
                tx.commit()?;
                return Ok(result);
            }
            return super::handle(store, ctx, action, input);
        };
        if original.is_some_and(|id| id != prepared.stream.id) {
            return Err(changed());
        }
        original = Some(prepared.stream.id);
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        match prepared.commit(&tx, ctx) {
            Err(error) if error.code == "ResourceInUseException" => continue,
            Err(error) => return Err(error),
            Ok(value) => {
                tx.commit()?;
                return Ok(value);
            }
        }
    }
    Err(changed())
}

pub(crate) async fn prepare_decryption(
    store: &Store,
    ctx: &Context,
    stream: i64,
    shard: Option<&str>,
    after: i64,
    end: Option<i64>,
    through: i64,
    admitted: &[i64],
    limit: u64,
    max_bytes: usize,
    services: Option<&Discovery>,
) -> Result<encryption::Decryption, Error> {
    let mut prepared = encryption::Decryption::default();
    let pending = {
        let db = store.lock()?;
        let row:Option<(String,f64)>=db.query_row("SELECT json_extract(document,'$.StreamARN'),json_extract(document,'$.RetentionPeriodHours') FROM kinesis_streams WHERE id=?1 AND account=?2 AND region=?3",params![stream,ctx.account,ctx.region],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
        let (arn, retention) = row.ok_or_else(|| {
            Error::new(
                "ResourceNotFoundException",
                "Kinesis source was deleted or replaced",
            )
        })?;
        let mut stmt=db.prepare("SELECT seq,shard,partition_key,data,kms_key,kms_remote FROM kinesis_records WHERE stream=?1 AND (?2 IS NULL OR shard=?2) AND seq>?3 AND seq<=?5 AND (?4 IS NULL OR seq<=?4) AND seq IN (SELECT value FROM json_each(?6)) AND arrival>=?7 UNION ALL SELECT seq,shard,partition_key,data,kms_key,kms_remote FROM kinesis_records WHERE stream=?1 AND (?2 IS NULL OR shard=?2) AND seq>max(?3,?5) AND (?4 IS NULL OR seq<=?4) AND arrival>=?7 ORDER BY seq LIMIT ?8")?;
        let mut rows = stmt.query(params![
            stream,
            shard,
            after,
            end,
            through,
            serde_json::to_string(admitted)?,
            now() - retention * 3600.0,
            limit as i64
        ])?;
        let mut pending = Vec::new();
        let mut bytes = 0;
        while let Some(row) = rows.next()? {
            let seq: i64 = row.get(0)?;
            let shard: String = row.get(1)?;
            let partition: String = row.get(2)?;
            let data: Vec<u8> = row.get(3)?;
            bytes += data.len();
            if row.get::<_, bool>(5)? {
                let key: String = row.get(4)?;
                let context = encryption::context(&arn, &shard, seq, &partition);
                pending.push(json!({"KeyId":key,"CiphertextBlob":STANDARD.encode(&data),"EncryptionContext":context}));
                prepared.records.insert(
                    seq,
                    (
                        key,
                        context,
                        data,
                        Err(Error::internal("Missing KMS plaintext")),
                    ),
                );
            }
            // Include the overflow record. KMS ciphertext overhead is below this allowance.
            if bytes > max_bytes + (limit as usize + 1) * 128 {
                break;
            }
        }
        pending
    };
    if !pending.is_empty() {
        let response = services
            .ok_or_else(unavailable)?
            .json(
                ctx,
                "kms",
                "AwsEmulatedKms.DecryptKinesisRecords",
                &json!({"Records":pending}),
            )
            .await
            .map_err(encryption::kms_error)?;
        let records = response["Records"]
            .as_array()
            .filter(|v| v.len() == prepared.records.len())
            .ok_or_else(|| Error::internal("Invalid KMS stream plaintext batch"))?;
        // Source selection and the request both use sequence order.
        let mut ids = prepared.records.keys().copied().collect::<Vec<_>>();
        ids.sort_unstable();
        for (id, record) in ids.into_iter().zip(records) {
            let entry = prepared.records.get_mut(&id).expect("selected record");
            if record["KeyId"] != entry.0 {
                return Err(Error::internal("KMS returned a different key"));
            }
            entry.3 = if let Some(failure) = record.get("Error") {
                let mut error =
                    Error::new(required(failure, "Code")?, required(failure, "Message")?);
                error.status = failure["Status"]
                    .as_u64()
                    .and_then(|v| u16::try_from(v).ok())
                    .and_then(|v| axum::http::StatusCode::from_u16(v).ok())
                    .filter(|v| v.is_client_error() || v.is_server_error())
                    .ok_or_else(|| Error::internal("Invalid KMS error status"))?;
                Err(encryption::kms_error(error))
            } else {
                Ok(STANDARD
                    .decode(required(record, "Plaintext")?)
                    .map_err(|_| Error::internal("Invalid KMS plaintext"))?)
            };
        }
    }
    Ok(prepared)
}
