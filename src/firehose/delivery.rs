use super::*;

/// Flush due buffers. Object writes and record deletion share a SQLite transaction.
pub fn tick(store: &Store) -> Result<usize, Error> {
    let mut db = store.lock()?;
    super::source::poll(&mut db)?;
    let ids = due(&db)?;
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
    let Some(batch) = prepare(db, id, 128 * 1024 * 1024)? else {
        return Ok(0);
    };
    deliver(
        db,
        &batch.ctx,
        &batch.config,
        &batch.key,
        &batch.data,
        batch.encoding.as_deref(),
    )?;
    acknowledge(db, id, &batch)?;
    Ok(batch.count)
}

pub(super) fn due(db: &Connection) -> Result<Vec<i64>, Error> {
    let mut stmt = db.prepare("SELECT id FROM firehose_streams WHERE retry_at<=?1 AND EXISTS(SELECT 1 FROM firehose_records WHERE stream=firehose_streams.id) ORDER BY id")?;
    Ok(stmt
        .query_map([now()], |r| r.get(0))?
        .collect::<Result<_, _>>()?)
}

pub(super) struct Batch {
    pub ctx: Context,
    pub config: Value,
    pub key: String,
    pub data: Vec<u8>,
    pub encoding: Option<String>,
    pub last: i64,
    pub count: usize,
}

pub(super) fn prepare(db: &Connection, id: i64, max_bytes: usize) -> Result<Option<Batch>, Error> {
    let (account, region, name, raw): (String, String, String, String) = db.query_row(
        "SELECT account,region,name,document FROM firehose_streams WHERE id=?1",
        [id],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
    )?;
    let ctx = Context {
        account,
        region,
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    let saved = db.query_row(
        "SELECT last_record,record_count,destination,object_key,data,encoding FROM firehose_s3_deliveries WHERE stream=?1", [id],
        |r| Ok((r.get::<_,i64>(0)?, r.get::<_,i64>(1)?, r.get::<_,String>(2)?, r.get::<_,String>(3)?, r.get::<_,Vec<u8>>(4)?, r.get::<_,Option<String>>(5)?)),
    ).optional()?;
    if let Some((last, count, config, key, data, encoding)) = saved {
        return Ok(Some(Batch {
            ctx,
            config: serde_json::from_str(&config)?,
            key,
            data,
            encoding,
            last,
            count: count as usize,
        }));
    }
    let doc: Value = serde_json::from_str(&raw)?;
    let config = destination(&doc);
    let (oldest, bytes): (Option<f64>, i64) = db.query_row(
        "SELECT min(arrived),coalesce(sum(length(data)),0) FROM firehose_records WHERE stream=?1",
        [id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let Some(oldest) = oldest else {
        return Ok(None);
    };
    let limit = config["BufferingHints"]["SizeInMBs"].as_u64().unwrap_or(5) * 1024 * 1024;
    if bytes < limit as i64
        && now() - oldest
            < config["BufferingHints"]["IntervalInSeconds"]
                .as_f64()
                .unwrap_or(300.0)
    {
        return Ok(None);
    }
    let mut data = Vec::new();
    let mut last = 0;
    let mut count = 0;
    let mut stmt =
        db.prepare("SELECT id,data FROM firehose_records WHERE stream=?1 ORDER BY id LIMIT 10000")?;
    let mut rows = stmt.query([id])?;
    while let Some(row) = rows.next()? {
        let chunk: Vec<u8> = row.get(1)?;
        if !data.is_empty() && data.len() + chunk.len() > max_bytes {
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
    Ok(Some(Batch {
        ctx,
        config: config.clone(),
        key,
        data,
        encoding: encoding.map(str::to_owned),
        last,
        count,
    }))
}

pub(super) fn acknowledge(db: &Connection, id: i64, batch: &Batch) -> Result<(), Error> {
    db.execute(
        "DELETE FROM firehose_records WHERE stream=?1 AND id<=?2",
        params![id, batch.last],
    )?;
    db.execute("DELETE FROM firehose_s3_deliveries WHERE stream=?1", [id])?;
    db.execute(
        "UPDATE firehose_streams SET retry_at=0,last_error=NULL WHERE id=?1",
        [id],
    )?;
    Ok(())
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
    crate::s3::put_delivery_object(
        db,
        ctx,
        bucket,
        key,
        data,
        encoding,
        config["EncryptionConfiguration"]["KMSEncryptionConfig"]["AWSKMSKeyARN"].as_str(),
        None,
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

#[cfg(all(feature = "s3", feature = "discovery"))]
pub(super) async fn flush_discovered(
    store: &Store,
    services: &crate::discovery::Discovery,
    id: i64,
) -> Result<usize, Error> {
    let (batch, document) = {
        let db = store.lock()?;
        let document: Option<String> = db
            .query_row(
                "SELECT document FROM firehose_streams WHERE id=?1",
                [id],
                |r| r.get(0),
            )
            .optional()?;
        let Some(document) = document else {
            return Ok(0);
        };
        let Some(batch) = prepare(&db, id, 128 * 1024 * 1024)? else {
            return Ok(0);
        };
        (batch, document)
    };
    let bucket = required(&batch.config, "BucketARN")?
        .rsplit(':')
        .next()
        .expect("bucket ARN");
    let kms =
        batch.config["EncryptionConfiguration"]["KMSEncryptionConfig"]["AWSKMSKeyARN"].as_str();
    let prepared = crate::s3::prepare_delivery_object(
        store,
        services,
        &batch.ctx,
        bucket,
        &batch.key,
        batch.encoding.as_deref(),
        kms,
    )
    .await?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let current: Option<String> = tx
        .query_row(
            "SELECT document FROM firehose_streams WHERE id=?1",
            [id],
            |r| r.get(0),
        )
        .optional()?;
    if current.is_none() {
        return Ok(0);
    }
    if current.as_deref() != Some(&document) {
        return Err(Error::new(
            "ConcurrentModificationException",
            "Firehose destination changed during S3 encryption; retry delivery",
        ));
    }
    let count: i64 = tx.query_row(
        "SELECT count(*) FROM firehose_records WHERE stream=?1 AND id<=?2",
        params![id, batch.last],
        |r| r.get(0),
    )?;
    if count != batch.count as i64 {
        return Ok(0);
    }
    // Local object creation and the source checkpoint still share one commit.
    // A second worker cannot publish the same records after this transaction.
    crate::s3::put_delivery_object(
        &tx,
        &batch.ctx,
        bucket,
        &batch.key,
        &batch.data,
        batch.encoding.as_deref(),
        kms,
        Some(&prepared),
    )?;
    acknowledge(&tx, id, &batch)?;
    tx.commit()?;
    Ok(batch.count)
}
