use super::*;

/// Flush due buffers. Object writes and record deletion share a SQLite transaction.
pub fn tick(store: &Store) -> Result<usize, Error> {
    let mut db = store.lock()?;
    super::source::poll(&mut db)?;
    let ids = {
        let mut stmt=db.prepare("SELECT id FROM firehose_streams WHERE retry_at<=?1 AND EXISTS(SELECT 1 FROM firehose_records WHERE stream=firehose_streams.id) ORDER BY id")?;
        stmt.query_map([now()], |r| r.get::<_, i64>(0))?
            .collect::<Result<Vec<_>, _>>()?
    };
    let mut delivered = 0;
    for id in ids {
        let tx = db.transaction()?;
        match flush(&tx, id) {
            Ok(count) => {
                tx.commit()?;
                delivered += count;
            }
            Err(error) => {
                drop(tx);
                db.execute(
                    "UPDATE firehose_streams SET retry_at=?2,last_error=?3 WHERE id=?1",
                    params![id, now() + 1.0, error.to_string()],
                )?;
            }
        }
    }
    Ok(delivered)
}
fn flush(db: &Connection, id: i64) -> Result<usize, Error> {
    let (account, region, name, raw): (String, String, String, String) = db.query_row(
        "SELECT account,region,name,document FROM firehose_streams WHERE id=?1",
        [id],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
    )?;
    let doc: Value = serde_json::from_str(&raw)?;
    let config = destination(&doc);
    let (oldest, bytes): (f64, i64) = db.query_row(
        "SELECT min(arrived),sum(length(data)) FROM firehose_records WHERE stream=?1",
        [id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let limit = config["BufferingHints"]["SizeInMBs"].as_u64().unwrap_or(5) * 1024 * 1024;
    if bytes < limit as i64
        && now() - oldest
            < config["BufferingHints"]["IntervalInSeconds"]
                .as_f64()
                .unwrap_or(300.0)
    {
        return Ok(0);
    }
    let ctx = Context {
        account,
        region,
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    let mut data = Vec::new();
    let mut last = 0;
    let mut count = 0;
    let mut stmt =
        db.prepare("SELECT id,data FROM firehose_records WHERE stream=?1 ORDER BY id LIMIT 10000")?;
    let mut rows = stmt.query([id])?;
    while let Some(row) = rows.next()? {
        let chunk: Vec<u8> = row.get(1)?;
        if !data.is_empty() && data.len() + chunk.len() > 128 * 1024 * 1024 {
            break;
        }
        data.extend_from_slice(&chunk);
        last = row.get::<_, i64>(0)?;
        count += 1;
        if data.len() as u64 >= limit {
            break;
        }
    }
    let key = destination::key(config, &name, required(&doc, "VersionId")?, oldest)?;
    let (data, encoding) = destination::compress(required(config, "CompressionFormat")?, data)?;
    deliver(db, &ctx, config, &key, &data, encoding)?;
    db.execute(
        "DELETE FROM firehose_records WHERE stream=?1 AND id<=?2",
        params![id, last],
    )?;
    db.execute(
        "UPDATE firehose_streams SET retry_at=0,last_error=NULL WHERE id=?1",
        [id],
    )?;
    Ok(count)
}
#[cfg(feature = "s3")]
fn deliver(
    db: &Connection,
    ctx: &Context,
    config: &Value,
    key: &str,
    data: &[u8],
    encoding: Option<&str>,
) -> Result<(), Error> {
    let bucket = required(config, "BucketARN")?
        .rsplit(':')
        .next()
        .expect("bucket ARN");
    crate::s3::put_firehose_object(
        db,
        ctx,
        bucket,
        key,
        data,
        encoding,
        config["EncryptionConfiguration"]["KMSEncryptionConfig"]["AWSKMSKeyARN"].as_str(),
    )
}
#[cfg(not(feature = "s3"))]
fn deliver(
    _db: &Connection,
    _ctx: &Context,
    _config: &Value,
    _key: &str,
    _data: &[u8],
    _encoding: Option<&str>,
) -> Result<(), Error> {
    Err(Error::unsupported(
        "Firehose delivery requires the S3 module",
    ))
}
