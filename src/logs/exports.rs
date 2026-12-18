use super::*;
#[cfg(feature = "s3")]
use std::io::Write;
use std::sync::Arc;

const STATUSES: [&str; 6] = [
    "CANCELLED",
    "COMPLETED",
    "FAILED",
    "PENDING",
    "PENDING_CANCEL",
    "RUNNING",
];
fn text<'a>(input: &'a Value, key: &str, max: usize) -> Result<&'a str, Error> {
    required(input, key).and_then(|s| {
        if s.chars().count() <= max {
            Ok(s)
        } else {
            Err(invalid(format!("{key} is too long")))
        }
    })
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "CreateExportTask" => create(db, ctx, input),
        "DescribeExportTasks" => {
            let limit = limit(input, 50)?;
            if input.get("taskId").is_some() {
                text(input, "taskId", 512)?;
            }
            if let Some(status) = input.get("statusCode") {
                if !status.as_str().is_some_and(|s| STATUSES.contains(&s)) {
                    return Err(invalid("Invalid statusCode"));
                }
            }
            let scope = scope(ctx, action, input, "");
            let cursor = token(input, &scope)?;
            let offset = cursor
                .as_ref()
                .map(|v| {
                    v["offset"]
                        .as_i64()
                        .filter(|v| *v >= 0)
                        .ok_or_else(invalid_next_token)
                })
                .transpose()?
                .unwrap_or(0);
            let watermark = cursor
                .as_ref()
                .map(|v| v["watermark"].as_i64().ok_or_else(invalid_next_token))
                .transpose()?
                .unwrap_or(now());
            let mut stmt=db.prepare("SELECT document FROM logs_export_tasks WHERE account=?1 AND region=?2 AND created<=?3 AND (?4 IS NULL OR id=?4) AND (?5 IS NULL OR status=?5) ORDER BY created DESC,id LIMIT ?6 OFFSET ?7")?;
            let rows = stmt
                .query_map(
                    params![
                        ctx.account,
                        ctx.region,
                        watermark,
                        input["taskId"].as_str(),
                        input["statusCode"].as_str(),
                        (limit + 1) as i64,
                        offset
                    ],
                    |r| r.get::<_, String>(0),
                )?
                .collect::<Result<Vec<_>, _>>()?;
            let more = rows.len() > limit;
            let tasks = rows
                .into_iter()
                .take(limit)
                .map(|s| serde_json::from_str::<Value>(&s))
                .collect::<Result<Vec<_>, _>>()?;
            let mut result = json!({"exportTasks":tasks});
            if more {
                result["nextToken"] = json!(encode(
                    &scope,
                    json!({"offset":offset+limit as i64,"watermark":watermark})
                ));
            }
            Ok(result)
        }
        "CancelExportTask" => {
            let id = text(input, "taskId", 512)?;
            let row: Option<(String,String)>=db.query_row("SELECT status,document FROM logs_export_tasks WHERE id=?1 AND account=?2 AND region=?3",params![id,ctx.account,ctx.region],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
            let (status, document) = row.ok_or_else(|| {
                Error::new("ResourceNotFoundException", "Export task does not exist")
            })?;
            if !matches!(status.as_str(), "PENDING" | "RUNNING") {
                return Err(Error::new(
                    "InvalidOperationException",
                    "Only a PENDING or RUNNING export task can be cancelled",
                ));
            }
            let mut document: Value = serde_json::from_str(&document)?;
            finish(
                db,
                id,
                &mut document,
                "PENDING_CANCEL",
                "Cancellation requested",
            )?;
            Ok(json!({}))
        }
        _ => Err(Error::unsupported(action)),
    }
}
#[cfg(not(feature = "s3"))]
fn create(_db: &Connection, _ctx: &Context, _input: &Value) -> Result<Value, Error> {
    Err(Error::unsupported("Logs exports require native S3 support"))
}
#[cfg(feature = "s3")]
fn create(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let name = text(input, "logGroupName", 512)?;
    valid_group(name)?;
    let (group_id, group) = group(db, ctx, name)?;
    if group["logGroupClass"]
        .as_str()
        .is_some_and(|s| s != "STANDARD")
    {
        return Err(invalid("Export tasks require a STANDARD log group"));
    }
    let from = input["from"]
        .as_i64()
        .filter(|v| *v >= 0)
        .ok_or_else(|| invalid("from must be nonnegative milliseconds"))?;
    let to = input["to"]
        .as_i64()
        .filter(|v| *v >= from)
        .ok_or_else(|| invalid("to must be at least from"))?;
    if to < group["creationTime"].as_i64().unwrap_or(0) {
        return Err(invalid("to must not precede log group creation"));
    }
    let bucket = text(input, "destination", 512)?;
    crate::s3::destination_bucket(db, ctx, bucket).map_err(|e| invalid(e.message))?;
    let prefix = match input.get("destinationPrefix") {
        None => "exportedlogs",
        Some(v) => v
            .as_str()
            .ok_or_else(|| invalid("Invalid destinationPrefix"))?,
    };
    // Task/stream UUIDs and the event cursor form the remaining object key.
    if prefix.len() + 98 > 1024 {
        return Err(invalid(
            "destinationPrefix leaves no room for exported object keys",
        ));
    }
    let stream_prefix = if input.get("logStreamNamePrefix").is_some() {
        let p = text(input, "logStreamNamePrefix", 512)?;
        if p.contains([':', '*']) {
            return Err(invalid("Invalid logStreamNamePrefix"));
        }
        p
    } else {
        ""
    };
    if input.get("taskName").is_some() {
        text(input, "taskName", 512)?;
    }
    let active:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM logs_export_tasks WHERE account=?1 AND region=?2 AND status IN ('PENDING','RUNNING','PENDING_CANCEL'))",params![ctx.account,ctx.region],|r|r.get(0))?;
    if active {
        return Err(Error::new(
            "LimitExceededException",
            "An export task is already active in this account and region",
        ));
    }
    let high_water:i64=db.query_row("SELECT COALESCE(MAX(e.id),0) FROM logs_events e JOIN logs_streams s ON s.id=e.stream_id WHERE s.group_id=?1",[&group_id],|r|r.get(0))?;
    let id = uuid::Uuid::new_v4().to_string();
    let created = now();
    let mut document = json!({"taskId":id,"logGroupName":name,"from":from,"to":to,"destination":bucket,"destinationPrefix":prefix,"status":{"code":"PENDING"},"executionInfo":{"creationTime":created}});
    if let Some(name) = input.get("taskName") {
        document["taskName"] = name.clone();
    }
    db.execute("INSERT INTO logs_export_tasks(id,account,region,group_id,stream_prefix,document,high_water,status,created) VALUES(?1,?2,?3,?4,?5,?6,?7,'PENDING',?8)",params![id,ctx.account,ctx.region,group_id,stream_prefix,document.to_string(),high_water,created])?;
    Ok(json!({"taskId":id}))
}
fn finish(
    db: &Connection,
    id: &str,
    document: &mut Value,
    status: &str,
    message: &str,
) -> Result<(), Error> {
    document["status"] = json!({"code":status,"message":message});
    if matches!(status, "COMPLETED" | "FAILED" | "CANCELLED") {
        document["executionInfo"]["completionTime"] = json!(now());
    }
    db.execute(
        "UPDATE logs_export_tasks SET status=?2,document=?3 WHERE id=?1",
        params![id, status, document.to_string()],
    )?;
    Ok(())
}

pub fn start_worker(store: &Arc<Store>) -> tokio::task::JoinHandle<()> {
    start_worker_bound(store, #[cfg(feature="discovery")] None)
}

pub fn start_worker_bound(
    store: &Arc<Store>,
    #[cfg(feature="discovery")] services: Option<crate::discovery::Discovery>,
) -> tokio::task::JoinHandle<()> {
    let store = Arc::downgrade(store);
    tokio::spawn(async move {
        let local = async {
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(100));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let Some(store) = store.upgrade() else { break };
                if let Err(error) = tokio::task::spawn_blocking(move || tick(&store)).await {
                    tracing::warn!(%error,"Logs export worker failed");
                }
            }
        };
        #[cfg(feature="discovery")]
        if let Some(services) = services {
            tokio::select! {
                _ = local => (),
                _ = super::imports::poll(&store, &services) => (),
            }
            return;
        }
        local.await;
    })
}
fn tick(store: &Store) {
    #[cfg(feature = "cloudtrail")]
    if let Err(error) = super::imports::tick(store) {
        tracing::warn!(%error,"Logs import progress will retry");
    }
    let result = (|| -> Result<(), Error> {
        let ids = {
            let db = store.lock()?;
            let mut stmt=db.prepare("SELECT id FROM logs_export_tasks WHERE status IN ('PENDING','RUNNING','PENDING_CANCEL') ORDER BY created,id LIMIT 10")?;
            stmt.query_map([], |r| r.get::<_, String>(0))?
                .collect::<Result<Vec<_>, _>>()?
        };
        for id in ids {
            if let Err(error) = step(store, &id) {
                let mut db = store.lock()?;
                let tx = db.transaction()?;
                let row:Option<String>=tx.query_row("SELECT document FROM logs_export_tasks WHERE id=?1 AND status IN ('PENDING','RUNNING')",[&id],|r|r.get(0)).optional()?;
                if let Some(row) = row {
                    let mut document = serde_json::from_str(&row)?;
                    finish(&tx, &id, &mut document, "FAILED", &error.message)?;
                }
                tx.commit()?;
            }
        }
        Ok(())
    })();
    if let Err(error) = result {
        tracing::warn!(%error,"Logs export progress will retry");
    }
}
fn step(store: &Store, id: &str) -> Result<(), Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let row:Option<(String,String,String,String,String,i64,i64,String)>=tx.query_row("SELECT account,region,group_id,stream_prefix,document,cursor,high_water,status FROM logs_export_tasks WHERE id=?1",[id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?,r.get(7)?))).optional()?;
    let Some((account, region, group_id, prefix, document, cursor, high_water, status)) = row
    else {
        return Ok(());
    };
    let mut document: Value = serde_json::from_str(&document)?;
    if status == "PENDING_CANCEL" {
        finish(&tx, id, &mut document, "CANCELLED", "Export cancelled")?;
        tx.commit()?;
        return Ok(());
    }
    if !matches!(status.as_str(), "PENDING" | "RUNNING") {
        return Ok(());
    }
    #[cfg(feature = "s3")]
    {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let group_exists: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM logs_groups WHERE id=?1)",
            [&group_id],
            |r| r.get(0),
        )?;
        if !group_exists {
            return Err(group_not_found());
        }
        // Both row count and uncompressed size are bounded. Equal timestamps are
        // distinguished by durable event IDs, including across worker restarts.
        let mut stmt=tx.prepare("SELECT e.id,e.timestamp,e.ingested,e.message,s.id,e.kms_key,e.ciphertext,e.encryption_id,e.message_bytes,e.kms_remote FROM logs_events e JOIN logs_streams s ON s.id=e.stream_id WHERE s.group_id=?1 AND e.id>?2 AND e.id<=?3 AND e.timestamp>=?4 AND e.timestamp<=?5 AND substr(s.name,1,length(?6))=?6 ORDER BY e.id LIMIT 256")?;
        let mut rows = stmt.query(params![
            group_id,
            cursor,
            high_water,
            document["from"].as_i64(),
            document["to"].as_i64(),
            prefix
        ])?;
        let mut batches = std::collections::BTreeMap::<String, (i64, Vec<u8>)>::new();
        let mut last = cursor;
        let mut bytes = 0;
        while let Some(row) = rows.next()? {
            let event_id: i64 = row.get(0)?;
            let timestamp: i64 = row.get(1)?;
            let ingested: i64 = row.get(2)?;
            let stream_id: String = row.get(4)?;
            let stored = encryption::Stored::read(row, 5)?;
            let message = encryption::decrypt(
                &tx,
                &ctx,
                &arn(&ctx, required(&document, "logGroupName")?),
                &stream_id,
                timestamp,
                ingested,
                row.get(3)?,
                &stored,
                None,
            )?;
            let date = chrono::DateTime::from_timestamp_millis(timestamp)
                .ok_or_else(|| invalid("Invalid event timestamp"))?
                .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
            let batch = batches
                .entry(stream_id)
                .or_insert_with(|| (event_id, Vec::new()));
            writeln!(&mut batch.1, "{date} {message}")
                .map_err(|e| Error::internal(e.to_string()))?;
            bytes += message.len();
            last = event_id;
            if bytes >= 1024 * 1024 {
                break;
            }
        }
        drop(rows);
        drop(stmt);
        if batches.is_empty() {
            finish(&tx, id, &mut document, "COMPLETED", "Export completed")?;
        } else {
            for (stream, (first, data)) in batches {
                let mut gzip =
                    flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
                gzip.write_all(&data)
                    .map_err(|e| Error::internal(e.to_string()))?;
                let data = gzip.finish().map_err(|e| Error::internal(e.to_string()))?;
                let prefix = document["destinationPrefix"]
                    .as_str()
                    .expect("export prefix");
                let separator = if prefix.is_empty() { "" } else { "/" };
                let key = format!("{prefix}{separator}{id}/{stream}/{first:020}.gz");
                crate::s3::put_delivery_object(
                    &tx,
                    &ctx,
                    required(&document, "destination")?,
                    &key,
                    &data,
                    Some("gzip"),
                    None,
                    None,
                )?;
            }
            tx.execute(
                "UPDATE logs_export_tasks SET cursor=?2 WHERE id=?1",
                params![id, last],
            )?;
            finish(&tx, id, &mut document, "RUNNING", "Export in progress")?;
        }
    }
    #[cfg(not(feature = "s3"))]
    {
        let _ = (account, region, group_id, prefix, cursor, high_water);
        return Err(Error::unsupported("Logs exports require native S3 support"));
    }
    #[cfg(feature = "s3")]
    tx.commit()?;
    #[cfg(feature = "s3")]
    Ok(())
}
