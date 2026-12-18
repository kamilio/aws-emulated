//! Independent KMS owns the wrapping key. Only the data key crosses the service boundary.
use super::*;
use crate::discovery::Discovery;
use base64::engine::general_purpose::STANDARD;

async fn data_key(
    services: Option<&Discovery>,
    ctx: &Context,
    table: &str,
    key: &str,
    wrapped: Option<&[u8]>,
) -> Result<(Aes256Gcm, Value), Error> {
    let mut input = json!({"KeyId":key,"EncryptionContext":{"aws:logs:arn":arn(ctx,table)}});
    let target = if let Some(bytes) = wrapped {
        input["CiphertextBlob"] = json!(STANDARD.encode(bytes));
        "TrentService.Decrypt"
    } else {
        input["KeySpec"] = json!("AES_256");
        "TrentService.GenerateDataKey"
    };
    let mut response = services
        .ok_or_else(encryption::unavailable)?
        .json(ctx, "kms", target, &input)
        .await
        .map_err(encryption::kms_error)?;
    if response["KeyId"] != key {
        return Err(invalid("Unexpected lookup KMS key"));
    }
    let bytes = STANDARD
        .decode(required(&response, "Plaintext")?)
        .map_err(|_| invalid("Invalid lookup data key"))?;
    let cipher =
        Aes256Gcm::new_from_slice(&bytes).map_err(|_| invalid("Invalid lookup data key"))?;
    Ok((cipher, response["CiphertextBlob"].take()))
}

pub(in crate::logs) async fn prepare(
    store: &Store,
    services: Option<&Discovery>,
    ctx: &Context,
    table: &str,
    input: &Value,
) -> Result<Option<DataKey>, Error> {
    name(table)?;
    metadata(ctx, input)?;
    let previous = {
        let db = store.lock()?;
        saved(&db, ctx, table)?
    };
    let Some(key) = input
        .get("kmsKeyId")
        .or_else(|| previous.as_ref()?.get("kmsKeyId"))
        .and_then(Value::as_str)
        .filter(|k| !k.is_empty())
    else {
        return Ok(None);
    };
    let existing = previous.as_ref().and_then(|p| p["kmsKeyId"].as_str());
    if previous.as_ref().is_none_or(|p| p["_remote"] != true)
        && (existing == Some(key) || cfg!(feature = "kms") || services.is_none())
    {
        return Ok(None);
    }
    let (cipher, wrapped) = data_key(services, ctx, table, key, None).await?;
    let wrapped = STANDARD
        .decode(wrapped.as_str().unwrap_or_default())
        .map_err(|_| invalid("Invalid wrapped lookup key"))?;
    if wrapped.is_empty() || wrapped.len() > 6144 {
        return Err(invalid("Invalid wrapped lookup key"));
    }
    Ok(Some(DataKey {
        cipher,
        wrapped,
        previous,
    }))
}

pub(in crate::logs) async fn read(
    services: Option<&Discovery>,
    ctx: &Context,
    table: &str,
    key: &str,
    mut body: Vec<u8>,
) -> Result<String, Error> {
    let len = body
        .get(4..8)
        .and_then(|n| n.try_into().ok())
        .map(u32::from_be_bytes)
        .ok_or_else(|| invalid("Invalid lookup envelope"))? as usize;
    if !body.starts_with(b"LKT1") || !(1..=6144).contains(&len) || body.len() < 8 + len + 28 {
        return Err(invalid("Invalid lookup envelope"));
    }
    let (cipher, _) = data_key(services, ctx, table, key, Some(&body[8..8 + len])).await?;
    body.drain(..8 + len);
    open(cipher, table, body)
}

pub(in crate::logs) async fn handle(
    store: &Store,
    services: Option<&Discovery>,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let table = if action == "CreateLookupTable" {
        required(input, "lookupTableName")?
    } else {
        identifier(ctx, required(input, "lookupTableArn")?)?
    };
    if action == "GetLookupTable" {
        let (document, body) = {
            let db = store.lock()?;
            let document = saved(&db, ctx, table)?.ok_or_else(missing)?;
            if document["_remote"] != true {
                return super::handle(&db, ctx, action, input, None);
            }
            let body = db.query_row(
                "SELECT body FROM logs_lookup_tables WHERE account=?1 AND region=?2 AND name=?3",
                params![ctx.account, ctx.region, table],
                |r| r.get(0),
            )?;
            (document, body)
        };
        let body = read(services, ctx, table, required(&document, "kmsKeyId")?, body).await?;
        return Ok(response(document, body));
    }
    let prepared = prepare(store, services, ctx, table, input).await?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    authorization::check(&tx, ctx, action, input)?;
    let result = super::handle(&tx, ctx, action, input, prepared)?;
    tx.commit()?;
    Ok(result)
}
