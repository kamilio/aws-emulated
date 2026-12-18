//! Scoped reference tables shared by API uploads, query snapshots and scheduled refreshes.
use super::*;
use aes_gcm::{Aes256Gcm, KeyInit, aead::{AeadCore, AeadInPlace, OsRng}};
use std::collections::BTreeSet;

#[cfg(feature = "discovery")]
pub(super) mod remote;

pub(super) struct DataKey {
    cipher: Aes256Gcm,
    wrapped: Vec<u8>,
    previous: Option<Value>,
}

const MAX_BYTES: usize = 10 * 1024 * 1024;
fn missing() -> Error {
    Error::new("ResourceNotFoundException", "Lookup table does not exist")
}
fn name(value: &str) -> Result<(), Error> {
    if value.is_empty()
        || value.len() > 256
        || !value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'_')
    {
        return Err(invalid(
            "Lookup table names require 1 to 256 alphanumeric characters or underscores",
        ));
    }
    Ok(())
}
fn arn(ctx: &Context, name: &str) -> String {
    format!(
        "arn:{}:logs:{}:{}:lookup-table:{name}",
        ctx.partition(),
        ctx.region,
        ctx.account
    )
}
fn identifier<'a>(ctx: &Context, value: &'a str) -> Result<&'a str, Error> {
    let prefix = format!(
        "arn:{}:logs:{}:{}:lookup-table:",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let value = value.strip_prefix(&prefix).ok_or_else(missing)?;
    name(value)?;
    Ok(value)
}
fn metadata(ctx: &Context, input: &Value) -> Result<(), Error> {
    if let Some(value) = input.get("description") {
        if value.as_str().is_none_or(|v| v.chars().count() > 1024) {
            return Err(invalid("description must contain at most 1024 characters"));
        }
    }
    if let Some(value) = input.get("kmsKeyId") {
        let key = value.as_str().ok_or_else(|| invalid("kmsKeyId must be a string"))?;
        if !key.is_empty() {
            encryption::validate_key(ctx, key)?;
            if !cfg!(any(feature = "kms", feature = "discovery")) {
                return Err(Error::unsupported("Lookup table encryption requires the kms feature"));
            }
        }
    }
    if let Some(tags) = input.get("tags") {
        valid_tags(tags)?;
    }
    Ok(())
}
fn validate_csv(body: &str) -> Result<(Vec<String>, i64), Error> {
    if body.is_empty() || body.len() > MAX_BYTES {
        return Err(invalid(
            "tableBody must contain 1 byte to 10 MiB of UTF-8 CSV",
        ));
    }
    let mut reader = csv::ReaderBuilder::new().from_reader(body.as_bytes());
    let headers = reader
        .headers()
        .map_err(|e| invalid(format!("Invalid CSV headers: {e}")))?
        .iter()
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let mut seen = BTreeSet::new();
    if headers.is_empty()
        || headers
            .iter()
            .any(|header| header.is_empty() || !seen.insert(header))
    {
        return Err(invalid("CSV headers must be nonempty and unique"));
    }
    let mut count = 0;
    for row in reader.records() {
        row.map_err(|e| invalid(format!("Invalid CSV record: {e}")))?;
        count += 1;
    }
    Ok((headers, count))
}
fn saved(db: &Connection, ctx: &Context, name: &str) -> Result<Option<Value>, Error> {
    let raw = db
        .query_row(
            "SELECT document FROM logs_lookup_tables WHERE account=?1 AND region=?2 AND name=?3",
            params![ctx.account, ctx.region, name],
            |r| r.get::<_, String>(0),
        )
        .optional()?;
    raw.map(|raw| serde_json::from_str(&raw).map_err(Error::from))
        .transpose()
}
pub(super) fn snapshot_metadata(db: &Connection, ctx: &Context, table: &str) -> Result<Value, Error> {
    name(table)?;
    saved(db, ctx, table)?.ok_or_else(missing)
}

fn owned_key(db: &Connection, account: &str, region: &str) -> Result<Option<Aes256Gcm>, Error> {
    let bytes: Option<Vec<u8>> = db.query_row(
        "SELECT material FROM logs_lookup_keys WHERE account=?1 AND region=?2",
        params![account, region], |r| r.get(0),
    ).optional()?;
    bytes.map(|key| Aes256Gcm::new_from_slice(&key)
        .map_err(|_| Error::internal("Invalid lookup table key"))).transpose()
}

fn seal(db: &Connection, account: &str, region: &str, name: &str, body: Vec<u8>) -> Result<Vec<u8>, Error> {
    let cipher = if let Some(key) = owned_key(db, account, region)? {
        key
    } else {
        let key = Aes256Gcm::generate_key(&mut OsRng);
        db.execute("INSERT INTO logs_lookup_keys(account,region,material) VALUES(?1,?2,?3)",
            params![account, region, key.as_slice()])?;
        Aes256Gcm::new(&key)
    };
    encrypt(cipher, name, body)
}

fn encrypt(cipher: Aes256Gcm, name: &str, mut body: Vec<u8>) -> Result<Vec<u8>, Error> {
    let nonce = Aes256Gcm::generate_nonce(&mut OsRng);
    body.reserve(28);
    cipher.encrypt_in_place(&nonce, name.as_bytes(), &mut body)
        .map_err(|_| Error::internal("Lookup table encryption failed"))?;
    body.extend_from_slice(&nonce);
    Ok(body)
}

// Older databases stored default-encrypted tables and in-flight snapshots as TEXT.
// Read one body at a time, including snapshots whose source table has since been deleted.
pub(crate) fn encrypt_legacy(db: &Connection) -> Result<(), Error> {
    let tx = db.unchecked_transaction()?;
    for (table, select) in [
        ("logs_lookup_tables", "SELECT rowid,account,region,name FROM logs_lookup_tables WHERE typeof(body)='text'"),
        ("logs_query_lookups", "SELECT l.rowid,q.account,q.region,l.name FROM logs_query_lookups l JOIN logs_queries q ON q.id=l.query_id WHERE typeof(l.body)='text'"),
    ] {
        let rows = tx.prepare(select)?.query_map([], |r| Ok((
            r.get::<_, i64>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?, r.get::<_, String>(3)?
        )))?.collect::<Result<Vec<_>, _>>()?;
        if rows.is_empty() { continue; }
        let mut read = tx.prepare(&format!("SELECT body FROM {table} WHERE rowid=?1"))?;
        let mut write = tx.prepare(&format!("UPDATE {table} SET body=?1 WHERE rowid=?2"))?;
        for (id, account, region, name) in rows {
            let body: String = read.query_row([id], |r| r.get(0))?;
            let encrypted = seal(&tx, &account, &region, &name, body.into_bytes())?;
            write.execute(params![encrypted, id])?;
        }
    }
    tx.commit()?;
    Ok(())
}

fn open(cipher: Aes256Gcm, table: &str, mut body: Vec<u8>) -> Result<String, Error> {
    if body.len() < 28 { return Err(invalid("Invalid encrypted lookup table")); }
    let nonce = body.split_off(body.len() - 12);
    cipher.decrypt_in_place(aes_gcm::Nonce::from_slice(&nonce), table.as_bytes(), &mut body)
        .map_err(|_| invalid("Invalid encrypted lookup table"))?;
    String::from_utf8(body).map_err(|_| invalid("Invalid encrypted lookup table"))
}

pub(super) fn read_body(
    db: &Connection, ctx: &Context, table: &str, key: Option<&str>, body: Vec<u8>,
) -> Result<String, Error> {
    match key {
        None => {
            let cipher = owned_key(db, &ctx.account, &ctx.region)?
                .ok_or_else(|| invalid("Missing lookup table key"))?;
            open(cipher, table, body)
        }
        Some(_) if body.starts_with(b"LKT1") => Err(encryption::unavailable()),
        #[cfg(feature = "kms")]
        Some(key) => {
            let data = crate::kms::decrypt_data(db, ctx, key, &body,
                &json!({"aws:logs:arn":arn(ctx, table)})).map_err(encryption::kms_error)?;
            String::from_utf8(data).map_err(|_| invalid("Invalid encrypted lookup table"))
        }
        #[cfg(not(feature = "kms"))]
        Some(_) => {
            Err(Error::unsupported("Reading encrypted lookup tables requires the kms feature"))
        }
    }
}
fn write(
    db: &Connection,
    ctx: &Context,
    table: &str,
    input: &Value,
    body: String,
    previous: Option<Value>,
    prepared: Option<DataKey>,
) -> Result<Value, Error> {
    if prepared.as_ref().is_some_and(|p| p.previous != previous) {
        return Err(encryption::changed());
    }
    if prepared.is_none() && previous.as_ref().is_some_and(|p|
        p["_remote"] == true && input.get("kmsKeyId").is_none_or(|key| *key == p["kmsKeyId"]))
    {
        return Err(encryption::unavailable());
    }
    name(table)?;
    metadata(ctx, input)?;
    let (headers, count) = validate_csv(&body)?;
    if previous.is_none()
        && db.query_row(
            "SELECT count(*) FROM logs_lookup_tables WHERE account=?1 AND region=?2",
            params![ctx.account, ctx.region],
            |r| r.get::<_, i64>(0),
        )? >= 100
    {
        return Err(Error::new(
            "LimitExceededException",
            "At most 100 lookup tables are supported per account and Region",
        ));
    }
    let clock = now();
    let mut document=previous.unwrap_or_else(||json!({"lookupTableArn":arn(ctx,table),"lookupTableName":table,"createdAt":clock,"tags":input.get("tags").cloned().unwrap_or(json!({}))}));
    if let Some(description) = input.get("description") {
        document["description"] = description.clone();
    }
    document["tableFields"] = json!(headers);
    document["recordsCount"] = json!(count);
    document["sizeBytes"] = json!(body.len());
    document["lastUpdatedTime"] = json!(clock);
    if let Some(key) = input.get("kmsKeyId") {
        if key == "" {
            document.as_object_mut().unwrap().remove("kmsKeyId");
        } else {
            document["kmsKeyId"] = key.clone();
        }
    }
    document.as_object_mut().unwrap().remove("_remote");
    let stored = if let Some(data) = prepared {
        document["_remote"] = json!(true);
        let mut envelope = Vec::with_capacity(8 + data.wrapped.len() + body.len() + 28);
        envelope.extend_from_slice(b"LKT1");
        envelope.extend_from_slice(&(data.wrapped.len() as u32).to_be_bytes());
        envelope.extend_from_slice(&data.wrapped);
        envelope.extend(encrypt(data.cipher, table, body.into_bytes())?);
        envelope
    } else if let Some(key) = document["kmsKeyId"].as_str() {
        #[cfg(feature = "kms")]
        {
            let context = json!({"aws:logs:arn":document["lookupTableArn"]});
            crate::kms::encrypt_data(db, ctx, key, body.as_bytes(), &context)
                .map_err(encryption::kms_error)?
        }
        #[cfg(not(feature = "kms"))]
        {
            let _ = key;
            return Err(Error::unsupported("Writing encrypted lookup tables requires the kms feature"));
        }
    } else {
        seal(db, &ctx.account, &ctx.region, table, body.into_bytes())?
    };
    db.execute("INSERT INTO logs_lookup_tables(account,region,name,document,body) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(account,region,name) DO UPDATE SET document=excluded.document,body=excluded.body",params![ctx.account,ctx.region,table,document.to_string(),stored])?;
    Ok(document)
}

fn columns(rows: impl Iterator<Item = Result<Value, Error>>) -> Result<Vec<String>, Error> {
    let mut columns = Vec::new();
    let mut seen = BTreeSet::new();
    let mut bytes = 0;
    for row in rows {
        let row = row?;
        for field in row
            .as_array()
            .ok_or_else(|| invalid("Invalid query result row"))?
        {
            let name = required(field, "field")?;
            if name == "@ptr" {
                continue;
            }
            if seen.insert(name.to_owned()) {
                bytes += name.len() + 1;
                if bytes > MAX_BYTES {
                    return Err(invalid("Lookup table headers exceed 10 MiB"));
                }
                columns.push(name.to_owned());
            }
        }
    }
    if columns.is_empty() {
        return Err(invalid(
            "Query results have no columns; an empty result cannot define a lookup table",
        ));
    }
    Ok(columns)
}
fn convert(
    columns: &[String],
    rows: impl Iterator<Item = Result<Value, Error>>,
) -> Result<String, Error> {
    let mut writer = csv::Writer::from_writer(Vec::new());
    writer
        .write_record(columns)
        .map_err(|e| invalid(e.to_string()))?;
    for row in rows {
        let row = row?;
        let mut fields = std::collections::BTreeMap::new();
        for field in row
            .as_array()
            .ok_or_else(|| invalid("Invalid query result row"))?
        {
            let name = required(field, "field")?;
            if name == "@ptr" {
                continue;
            }
            let value = match field.get("value") {
                None => "",
                Some(value) => value
                    .as_str()
                    .ok_or_else(|| invalid("Query result values must be strings"))?,
            };
            if fields.insert(name, value).is_some() {
                return Err(invalid("Duplicate query result field"));
            }
        }
        writer
            .write_record(
                columns
                    .iter()
                    .map(|name| fields.get(name.as_str()).copied().unwrap_or("")),
            )
            .map_err(|e| invalid(e.to_string()))?;
        if writer.get_ref().len() > MAX_BYTES {
            return Err(invalid(
                "Query results exceed the 10 MiB lookup table limit",
            ));
        }
    }
    let bytes = writer.into_inner().map_err(|e| invalid(e.to_string()))?;
    if bytes.len() > MAX_BYTES {
        return Err(invalid(
            "Query results exceed the 10 MiB lookup table limit",
        ));
    }
    String::from_utf8(bytes).map_err(|_| invalid("Query results must be UTF-8"))
}
pub(super) fn results_csv(rows: &Value) -> Result<String, Error> {
    let rows = rows
        .as_array()
        .ok_or_else(|| invalid("Query results must contain rows"))?;
    let headers = columns(rows.iter().cloned().map(Ok))?;
    convert(&headers, rows.iter().cloned().map(Ok))
}
fn query_body(db: &Connection, ctx: &Context, id: &str) -> Result<String, Error> {
    if id.is_empty() || id.len() > 256 {
        return Err(invalid("Invalid queryId"));
    }
    let status=db.query_row("SELECT status FROM logs_queries WHERE id=?1 AND account=?2 AND region=?3 AND expires>=?4",params![id,ctx.account,ctx.region,now()],|r|r.get::<_,String>(0)).optional()?.ok_or_else(||Error::new("ResourceNotFoundException","Query does not exist"))?;
    if !matches!(status.as_str(), "Complete" | "Cancelled") {
        return Err(invalid(
            "queryId must refer to a completed or cancelled query",
        ));
    }
    let mut statement =
        db.prepare("SELECT document FROM logs_query_results WHERE query_id=?1 ORDER BY position")?;
    let rows = statement.query_map([id], |r| r.get::<_, String>(0))?;
    let headers = columns(rows.map(|raw| Ok(serde_json::from_str::<Value>(&raw?)?)))?;
    let rows = statement.query_map([id], |r| r.get::<_, String>(0))?;
    convert(
        &headers,
        rows.map(|raw| Ok(serde_json::from_str::<Value>(&raw?)?)),
    )
}
fn source(db: &Connection, ctx: &Context, input: &Value) -> Result<String, Error> {
    match (input.get("tableBody"), input.get("queryId")) {
        (Some(body), None) => body
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| invalid("tableBody must be a UTF-8 CSV string")),
        (None, Some(id)) => query_body(
            db,
            ctx,
            id.as_str()
                .ok_or_else(|| invalid("queryId must be a string"))?,
        ),
        _ => Err(invalid("Specify exactly one of tableBody or queryId")),
    }
}
pub(super) fn validate_destination(ctx: &Context, config: &Value) -> Result<(), Error> {
    name(required(config, "tableName")?)?;
    required(config, "roleArn")?;
    metadata(ctx, config)
}
pub(super) fn replace_results(
    db: &Connection,
    ctx: &Context,
    config: &Value,
    rows: &Value,
    prepared: Option<DataKey>,
) -> Result<Value, Error> {
    validate_destination(ctx, config)?;
    let table = required(config, "tableName")?;
    let previous = saved(db, ctx, table)?;
    let action = if previous.is_some() { "logs:UpdateLookupTable" } else { "logs:CreateLookupTable" };
    authorization::destination_write(db, ctx, action, &arn(ctx, table), &ctx.account, &Value::Null)?;
    let body = results_csv(rows)?;
    write(db, ctx, table, config, body, previous, prepared)
}

fn response(mut value: Value, body: String) -> Value {
    for key in ["tags", "createdAt", "recordsCount", "tableFields", "_remote"] {
        value.as_object_mut().unwrap().remove(key);
    }
    value["tableBody"] = Value::String(body);
    value
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    prepared: Option<DataKey>,
) -> Result<Value, Error> {
    match action {
        "CreateLookupTable" => {
            let table = required(input, "lookupTableName")?;
            name(table)?;
            if saved(db, ctx, table)?.is_some() {
                return Err(Error::new(
                    "ResourceAlreadyExistsException",
                    "Lookup table already exists",
                ));
            }
            let body = source(db, ctx, input)?;
            let value = write(db, ctx, table, input, body, None, prepared)?;
            Ok(json!({"lookupTableArn":value["lookupTableArn"],"createdAt":value["createdAt"]}))
        }
        "UpdateLookupTable" => {
            let table = identifier(ctx, required(input, "lookupTableArn")?)?;
            let previous = saved(db, ctx, table)?.ok_or_else(missing)?;
            let body = source(db, ctx, input)?;
            let value = write(db, ctx, table, input, body, Some(previous), prepared)?;
            Ok(
                json!({"lookupTableArn":value["lookupTableArn"],"lastUpdatedTime":value["lastUpdatedTime"]}),
            )
        }
        "GetLookupTable" => {
            let table = identifier(ctx, required(input, "lookupTableArn")?)?;
            let value = saved(db, ctx, table)?.ok_or_else(missing)?;
            let body = db.query_row(
                "SELECT body FROM logs_lookup_tables WHERE account=?1 AND region=?2 AND name=?3",
                params![ctx.account, ctx.region, table], |r| r.get(0))?;
            let body = read_body(db, ctx, table, value["kmsKeyId"].as_str(), body)?;
            Ok(response(value, body))
        }
        "DeleteLookupTable" => {
            let table = identifier(ctx, required(input, "lookupTableArn")?)?;
            if db.execute(
                "DELETE FROM logs_lookup_tables WHERE account=?1 AND region=?2 AND name=?3",
                params![ctx.account, ctx.region, table],
            )? == 0
            {
                return Err(missing());
            }
            Ok(json!({}))
        }
        "DescribeLookupTables" => describe(db, ctx, input),
        "TagResource" | "UntagResource" | "ListTagsForResource" => tags(db, ctx, action, input),
        _ => Err(Error::unsupported(action)),
    }
}
fn describe(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let prefix = optional(input, "lookupTableNamePrefix")?.unwrap_or("");
    if input.get("lookupTableNamePrefix").is_some() {
        name(prefix)?;
    }
    let maximum = match input.get("maxResults") {
        None => 50,
        Some(value) => value
            .as_u64()
            .filter(|v| (1..=100).contains(v))
            .ok_or_else(|| invalid("maxResults must be 1 to 100"))? as usize,
    };
    let mut filters = input.clone();
    filters.as_object_mut().unwrap().remove("maxResults");
    let binding = scope(ctx, "DescribeLookupTables", &filters, "");
    let cursor = token(input, &binding)?;
    let after = match &cursor {
        None => "",
        Some(value) => value["name"].as_str().ok_or_else(invalid_next_token)?,
    };
    let mut stmt=db.prepare("SELECT name,document FROM logs_lookup_tables WHERE account=?1 AND region=?2 AND name>?3 AND substr(name,1,length(?4))=?4 ORDER BY name LIMIT ?5")?;
    let rows = stmt
        .query_map(
            params![ctx.account, ctx.region, after, prefix, (maximum + 1) as i64],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
        )?
        .collect::<Result<Vec<_>, _>>()?;
    let mut tables = Vec::new();
    for (_, raw) in rows.iter().take(maximum) {
        let mut table: Value = serde_json::from_str(raw)?;
        for key in ["tags", "createdAt", "_remote"] {
            table.as_object_mut().unwrap().remove(key);
        }
        tables.push(table);
    }
    let mut result = json!({"lookupTables":tables});
    if rows.len() > maximum {
        result["nextToken"] = json!(encode(&binding, json!({"name":rows[maximum-1].0})));
    }
    Ok(result)
}
fn tags(db: &Connection, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let table = identifier(ctx, required(input, "resourceArn")?)?;
    let mut document = saved(db, ctx, table)?.ok_or_else(missing)?;
    if action == "ListTagsForResource" {
        return Ok(json!({"tags":document["tags"]}));
    }
    if action == "TagResource" {
        valid_tags(&input["tags"])?;
        for (key, value) in input["tags"].as_object().unwrap() {
            document["tags"][key] = value.clone();
        }
        valid_tags(&document["tags"])?;
    } else {
        let keys = input["tagKeys"]
            .as_array()
            .filter(|keys| !keys.is_empty() && keys.len() <= 50)
            .ok_or_else(|| invalid("tagKeys requires 1 to 50 keys"))?;
        for key in keys {
            document["tags"]
                .as_object_mut()
                .unwrap()
                .remove(key.as_str().ok_or_else(|| invalid("Invalid tag key"))?);
        }
    }
    db.execute(
        "UPDATE logs_lookup_tables SET document=?4 WHERE account=?1 AND region=?2 AND name=?3",
        params![ctx.account, ctx.region, table, document.to_string()],
    )?;
    Ok(json!({}))
}
