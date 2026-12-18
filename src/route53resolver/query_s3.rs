use super::*;
use flate2::{Compression, write::GzEncoder};
use std::io::Write;

struct Batch {
    ctx: Context,
    bucket: String,
    prefix: String,
    rows: Vec<(i64, String)>,
}

impl Batch {
    fn compressed(&self) -> Result<Vec<u8>, Error> {
        let mut gzip = GzEncoder::new(Vec::new(), Compression::fast());
        for (_, message) in &self.rows {
            writeln!(gzip, "{message}").map_err(|e| Error::internal(e.to_string()))?;
        }
        gzip.finish().map_err(|e| Error::internal(e.to_string()))
    }
}

fn pending_batches(store: &Store, remote: bool) -> Result<Vec<Batch>, Error> {
    let db = store.lock()?;
    let mut partitions = db.prepare_cached(
        "SELECT DISTINCT account,region,bucket,prefix FROM resolver_query_batches WHERE remote=?1",
    )?;
    let mut messages = db.prepare_cached(
        "SELECT id,message FROM resolver_query_batches WHERE account=?1 AND region=?2 AND bucket=?3 AND prefix=?4 AND remote=?5 ORDER BY id LIMIT 256",
    )?;
    let partitions = partitions.query_map([remote], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, String>(2)?,
            r.get::<_, String>(3)?,
        ))
    })?;
    let mut batches = Vec::new();
    for partition in partitions {
        let (account, region, bucket, prefix) = partition?;
        let rows = messages
            .query_map(params![account, region, bucket, prefix, remote], |r| {
                Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        batches.push(Batch {
            ctx: Context {
                account,
                region,
                endpoint: String::new(),
                identity: None,
                access_key: String::new(),
            },
            bucket,
            prefix,
            rows,
        });
    }
    Ok(batches)
}

/// Bound each object and compress outside the shared database lock. An object
/// and its acknowledgement commit together, even across process restarts.
#[cfg(feature = "s3")]
pub fn flush_query_logs(store: &Store) -> Result<usize, Error> {
    let mut delivered = 0;
    for batch in pending_batches(store, false)? {
        let Some((last, _)) = batch.rows.last() else {
            continue;
        };
        let body = batch.compressed()?;
        let key = format!("{}{}.json.gz", batch.prefix, uuid::Uuid::new_v4());
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        if tx.execute("DELETE FROM resolver_query_batches WHERE account=?1 AND region=?2 AND bucket=?3 AND prefix=?4 AND id<=?5 AND remote=0",
            params![batch.ctx.account,batch.ctx.region,batch.bucket,batch.prefix,last])? != batch.rows.len() {
            continue;
        }
        if let Err(error) = crate::s3::put_delivery_object(
            &tx,
            &batch.ctx,
            &batch.bucket,
            &key,
            &body,
            Some("gzip"),
            None,
            None,
        ) {
            tracing::warn!(%error,"Resolver S3 partition will retry");
            continue;
        }
        tx.commit()?;
        delivered += batch.rows.len();
    }
    Ok(delivered)
}

/// Remote delivery retains rows until S3 acknowledges the write. Retrying the
/// same batch uses the same key, including after a process restart.
pub async fn flush_remote(store: &Store, services: &Discovery) -> Result<usize, Error> {
    let mut delivered = 0;
    for mut batch in pending_batches(store, true)? {
        let Some(&(first, _)) = batch.rows.first() else {
            continue;
        };
        // Freeze both the key and the batch boundary before sending. An
        // interrupted PUT must not absorb later arrivals into the same object.
        let (last, key) = {
            let db = store.lock()?;
            db.execute(
                "INSERT OR IGNORE INTO resolver_query_uploads(first_id,last_id,object_key) VALUES(?1,?2,?3)",
                params![first,batch.rows.last().unwrap().0,format!("{}{}.json.gz",batch.prefix,uuid::Uuid::new_v4())],
            )?;
            db.query_row(
                "SELECT last_id,object_key FROM resolver_query_uploads WHERE first_id=?1",
                [first],
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)),
            )?
        };
        batch.rows.retain(|(id, _)| *id <= last);
        let body = batch.compressed()?;
        if let Err(error) = services
            .s3_object(&batch.ctx, &batch.bucket, &key, body, Some("gzip"), None)
            .await
        {
            tracing::warn!(%error,"Resolver remote S3 partition will retry");
            continue;
        }
        delivered += store.lock()?.execute(
            "DELETE FROM resolver_query_batches WHERE account=?1 AND region=?2 AND bucket=?3 AND prefix=?4 AND id>=?5 AND id<=?6 AND remote=1",
            params![batch.ctx.account,batch.ctx.region,batch.bucket,batch.prefix,first,last],
        )?;
    }
    Ok(delivered)
}
