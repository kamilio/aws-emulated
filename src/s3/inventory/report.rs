//! Metadata snapshots and bounded CSV deliveries; each S3 chunk shares its checkpoint transaction.
use super::*;
use std::{
    collections::VecDeque,
    io::Write,
    time::{Duration, Instant},
};

/// Produce due reports with a 100ms work budget. Native reports start promptly;
/// subsequent completed reports follow the configured Daily or Weekly interval.
pub fn tick(store: &Store) -> Result<usize, Error> {
    let started = Instant::now();
    let mut due = {
        let db = store.lock()?;
        let mut stmt = db.prepare("SELECT bucket,id FROM s3_inventory WHERE next_run<=?1 AND json_extract(document,'$.IsEnabled')=1 ORDER BY next_run,bucket,id LIMIT 100")?;
        stmt.query_map([now()], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })?
        .collect::<Result<VecDeque<_>, _>>()?
    };
    let mut completed = 0;
    while let Some((bucket, id)) = due.pop_front() {
        match step(store, &bucket, &id) {
            Ok(Some(true)) => completed += 1,
            Ok(Some(false)) => due.push_back((bucket, id)),
            Ok(None) => {}
            Err(error) => {
                store.lock()?.execute(
                    "UPDATE s3_inventory SET next_run=?3,last_error=?4 WHERE bucket=?1 AND id=?2",
                    params![bucket, id, now() + 5, error.message],
                )?;
                tracing::warn!(%bucket,%id,%error,"S3 inventory delivery will retry");
            }
        }
        if started.elapsed() >= Duration::from_millis(100) {
            break;
        }
    }
    Ok(completed)
}

fn columns(config: &Value) -> Vec<&str> {
    let mut columns = vec!["Bucket", "Key"];
    if config["IncludedObjectVersions"] == "All" {
        columns.extend(["VersionId", "IsLatest", "IsDeleteMarker"]);
    }
    for field in [
        "Size",
        "LastModifiedDate",
        "ETag",
        "StorageClass",
        "IsMultipartUploaded",
        "EncryptionStatus",
    ] {
        if config["OptionalFields"]
            .as_array()
            .is_some_and(|values| values.iter().any(|v| v == field))
        {
            columns.push(field);
        }
    }
    columns
}

fn record(bucket: &str, row: &Value, columns: &[&str]) -> Vec<String> {
    let deleted = row["deleted"] == 1;
    columns
        .iter()
        .map(|field| match *field {
            "Bucket" => bucket.to_owned(),
            "Key" => {
                percent_encoding::utf8_percent_encode(row["key"].as_str().expect("key"), URL_CHARS)
                    .to_string()
            }
            "VersionId" => row["version"].as_str().expect("version").to_owned(),
            "IsLatest" => (row["latest"] == 1).to_string(),
            "IsDeleteMarker" => deleted.to_string(),
            "LastModifiedDate" => timestamp(row["modified"].as_i64().expect("modified")),
            _ if deleted => String::new(),
            "Size" => row["size"].to_string(),
            "ETag" => row["etag"]
                .as_str()
                .expect("etag")
                .trim_matches('"')
                .to_owned(),
            "StorageClass" => row["storageClass"]
                .as_str()
                .unwrap_or("STANDARD")
                .to_owned(),
            "IsMultipartUploaded" => row["etag"]
                .as_str()
                .and_then(|etag| etag.trim_matches('"').rsplit_once('-'))
                .is_some_and(|(_, parts)| parts.parse::<u64>().is_ok_and(|n| n > 0))
                .to_string(),
            "EncryptionStatus" => match row["encryption"].as_str() {
                Some("AES256") => "SSE-S3",
                Some("aws:kms") => "SSE-KMS",
                Some("aws:kms:dsse") => "DSSE-KMS",
                _ => "NOT-SSE",
            }
            .to_owned(),
            _ => unreachable!("validated inventory column"),
        })
        .collect()
}

fn step(store: &Store, bucket: &str, id: &str) -> Result<Option<bool>, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let row:Option<(String,String,String)> = tx.query_row("SELECT i.document,b.account,b.region FROM s3_inventory i JOIN s3_buckets b ON b.name=i.bucket WHERE i.bucket=?1 AND i.id=?2 AND i.next_run<=?3 AND json_extract(i.document,'$.IsEnabled')=1",params![bucket,id,now()],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    let Some((config, account, region)) = row else {
        return Ok(None);
    };
    let config: Value = serde_json::from_str(&config)?;
    let job:Option<(String,i64,String,i64,i64)> = tx.query_row("SELECT run,created,document,cursor,part FROM s3_inventory_reports WHERE bucket=?1 AND configuration_id=?2",params![bucket,id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).optional()?;
    let Some((run, created, snapshot, mut cursor, part)) = job else {
        let run = uuid::Uuid::new_v4().to_string();
        let created = chrono::Utc::now().timestamp_millis();
        tx.execute("INSERT INTO s3_inventory_reports(bucket,configuration_id,run,created,document) VALUES(?1,?2,?3,?4,?5)",params![bucket,id,run,created,config.to_string()])?;
        let prefix = config["Filter"]["Prefix"].as_str().unwrap_or("");
        // One transaction freezes version/current flags and metadata without copying bodies.
        tx.execute("WITH latest AS (SELECT key,max(id) latest FROM s3_objects WHERE bucket=?1 AND substr(key,1,length(?3))=?3 GROUP BY key) INSERT INTO s3_inventory_report_items(bucket,configuration_id,seq,row) SELECT ?1,?2,o.id,json_object('key',o.key,'version',o.version,'latest',o.id=l.latest,'deleted',o.deleted,'size',coalesce(o.size,length(o.body)),'modified',o.modified,'etag',o.etag,'storageClass',coalesce(json_extract(o.headers,'$.x-amz-storage-class'),'STANDARD'),'encryption',coalesce(json_extract(o.headers,'$.x-amz-server-side-encryption'),'')) FROM s3_objects o JOIN latest l ON l.key=o.key WHERE o.bucket=?1 AND (?4 OR (o.id=l.latest AND o.deleted=0))",params![bucket,id,prefix,config["IncludedObjectVersions"]=="All"])?;
        tx.execute(
            "UPDATE s3_inventory SET next_run=?3 WHERE bucket=?1 AND id=?2",
            params![bucket, id, now()],
        )?;
        tx.commit()?;
        return Ok(Some(false));
    };
    let config: Value = serde_json::from_str(&snapshot)?;
    let target = &config["Destination"]["S3BucketDestination"];
    let destination = target["Bucket"]
        .as_str()
        .expect("destination ARN")
        .rsplit(':')
        .next()
        .expect("bucket");
    let ctx = Context {
        account,
        region,
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    };
    destination_bucket(&tx, &ctx, destination)?;
    let prefix = target["Prefix"]
        .as_str()
        .unwrap_or("")
        .trim_end_matches('/');
    let root = format!(
        "{}{bucket}/{id}/",
        if prefix.is_empty() {
            String::new()
        } else {
            format!("{prefix}/")
        }
    );
    let columns = columns(&config);
    let mut csv = csv::WriterBuilder::new()
        .quote_style(csv::QuoteStyle::Always)
        .from_writer(Vec::new());
    let mut bytes = 0;
    let mut count = 0;
    let mut statement = tx.prepare("SELECT seq,row FROM s3_inventory_report_items WHERE bucket=?1 AND configuration_id=?2 AND seq>?3 ORDER BY seq LIMIT 256")?;
    let mut rows = statement.query(params![bucket, id, cursor])?;
    while let Some(row) = rows.next()? {
        cursor = row.get(0)?;
        let raw: String = row.get(1)?;
        bytes += raw.len();
        let row: Value = serde_json::from_str(&raw)?;
        csv.write_record(record(bucket, &row, &columns))
            .map_err(|e| Error::internal(e.to_string()))?;
        count += 1;
        if bytes >= 1024 * 1024 {
            break;
        }
    }
    drop(rows);
    drop(statement);
    let put = |key: &str, body: &[u8], encoding: Option<&str>| {
        if key.len() > 1024 {
            return Err(invalid("Inventory output key exceeds 1024 bytes"));
        }
        let mut headers = delivery_headers(encoding, None)?;
        if target["Encryption"].get("SSES3").is_some() {
            headers.insert(
                "x-amz-server-side-encryption",
                axum::http::HeaderValue::from_static("AES256"),
            );
        }
        put_delivery_object_with_headers(&tx, &ctx, destination, key, body, &headers, None)
    };
    if count > 0 || part == 0 {
        let data = csv
            .into_inner()
            .map_err(|e| Error::internal(e.to_string()))?;
        let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        gzip.write_all(&data)
            .map_err(|e| Error::internal(e.to_string()))?;
        let body = gzip.finish().map_err(|e| Error::internal(e.to_string()))?;
        let key = format!("{root}data/{run}-{part:08}.csv.gz");
        put(&key, &body, Some("gzip"))?;
        let file =
            json!({"key":key,"size":body.len(),"MD5checksum":format!("{:x}",Md5::digest(&body))});
        tx.execute("UPDATE s3_inventory_reports SET files=json_insert(files,'$[#]',json(?3)) WHERE bucket=?1 AND configuration_id=?2",params![bucket,id,file.to_string()])?;
    }
    let more:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM s3_inventory_report_items WHERE bucket=?1 AND configuration_id=?2 AND seq>?3)",params![bucket,id,cursor],|r|r.get(0))?;
    if more {
        tx.execute("UPDATE s3_inventory_reports SET cursor=?3,part=part+1 WHERE bucket=?1 AND configuration_id=?2",params![bucket,id,cursor])?;
        tx.execute(
            "UPDATE s3_inventory SET next_run=?3,last_error=NULL WHERE bucket=?1 AND id=?2",
            params![bucket, id, now()],
        )?;
    } else {
        let files: String = tx.query_row(
            "SELECT files FROM s3_inventory_reports WHERE bucket=?1 AND configuration_id=?2",
            params![bucket, id],
            |r| r.get(0),
        )?;
        let files: Value = serde_json::from_str(&files)?;
        let manifest = json!({"sourceBucket":bucket,"destinationBucket":target["Bucket"],"version":"2016-11-30","creationTimestamp":created.to_string(),"fileFormat":"CSV","fileSchema":columns.join(", "),"files":files});
        let body = serde_json::to_vec(&manifest)?;
        let date = chrono::DateTime::from_timestamp_millis(created).expect("report time");
        let report_root = format!("{root}{}/", date.format("%Y-%m-%dT%H-%MZ"));
        put(&format!("{report_root}manifest.json"), &body, None)?;
        put(
            &format!("{report_root}manifest.checksum"),
            format!("{:x}", Md5::digest(&body)).as_bytes(),
            None,
        )?;
        let mut links = String::new();
        for file in files.as_array().expect("files") {
            links.push_str(&format!(
                "s3://{destination}/{}\n",
                file["key"].as_str().expect("file key")
            ));
        }
        put(
            &format!(
                "{root}hive/dt={}/symlink.txt",
                date.format("%Y-%m-%d-%H-%M")
            ),
            links.as_bytes(),
            None,
        )?;
        let interval = if config["Schedule"]["Frequency"] == "Weekly" {
            7 * 86400
        } else {
            86400
        };
        tx.execute("UPDATE s3_inventory SET last_run=?3,next_run=?4,last_error=NULL WHERE bucket=?1 AND id=?2",params![bucket,id,created/1000,now()+interval])?;
        tx.execute(
            "DELETE FROM s3_inventory_reports WHERE bucket=?1 AND configuration_id=?2",
            params![bucket, id],
        )?;
    }
    tx.commit()?;
    Ok(Some(!more))
}
