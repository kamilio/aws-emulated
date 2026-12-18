use super::*;
use flate2::{Compression, write::GzEncoder};
use std::io::Write;

/// Bound each object and compress outside the shared database lock. An object
/// and its acknowledgement commit together, even across process restarts.
pub fn flush_query_logs(store: &Store) -> Result<usize, Error> {
    let partitions = {
        let db = store.lock()?;
        let mut stmt = db.prepare_cached(
            "SELECT DISTINCT account,region,bucket,prefix FROM resolver_query_batches",
        )?;
        stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    let mut delivered = 0;
    for (account, region, bucket, prefix) in partitions {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let rows = {
            let db = store.lock()?;
            let mut stmt = db.prepare_cached(
                "SELECT id,message FROM resolver_query_batches WHERE account=?1 AND region=?2 AND bucket=?3 AND prefix=?4 ORDER BY id LIMIT 256"
            )?;
            stmt.query_map(params![ctx.account, ctx.region, bucket, prefix], |r| {
                Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
            })?
            .collect::<Result<Vec<_>, _>>()?
        };
        let Some((last, _)) = rows.last() else {
            continue;
        };
        let mut gzip = GzEncoder::new(Vec::new(), Compression::fast());
        for (_, message) in &rows {
            writeln!(gzip, "{message}").map_err(|e| Error::internal(e.to_string()))?;
        }
        let body = gzip.finish().map_err(|e| Error::internal(e.to_string()))?;
        let key = format!("{prefix}{}.json.gz", uuid::Uuid::new_v4());
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        if tx.execute("DELETE FROM resolver_query_batches WHERE account=?1 AND region=?2 AND bucket=?3 AND prefix=?4 AND id<=?5",
            params![ctx.account,ctx.region,bucket,prefix,last])? != rows.len() {
            continue;
        }
        if let Err(error) = crate::s3::put_delivery_object(
            &tx,
            &ctx,
            &bucket,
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
        delivered += rows.len();
    }
    Ok(delivered)
}
