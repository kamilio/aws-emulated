use super::*;

fn path(databases: &Databases, document: &Value) -> Result<PathBuf, Error> {
    Ok(databases
        .directory(document)?
        .join(if document["Local"]["Backend"] == "pglite" {
            "pglite.log"
        } else {
            "postgres.log"
        }))
}

// Keep the source identity independently of the DB record, which deletion removes.
// This runs without Logs as well, so returning to that module can finish delivery.
pub(super) fn archive(
    databases: &Databases,
    store: &Store,
    ctx: &Context,
    document: &Value,
) -> Result<(), Error> {
    let current = path(databases, document)?;
    if !current.exists() {
        return Ok(());
    }
    let id = required(&document["Local"], "Id")?;
    let archive = databases.root.with_extension("rds-logs");
    private_directory(&archive).map_err(runtime_error)?;
    store.lock()?.execute(
        "INSERT INTO rds_log_sources(account,region,instance,name,archived) VALUES(?1,?2,?3,?4,1)
         ON CONFLICT(account,region,instance) DO UPDATE SET archived=1",
        params![
            ctx.account,
            ctx.region,
            id,
            required(document, "DBInstanceIdentifier")?
        ],
    )?;
    fs::rename(current, archive.join(format!("{id}.log"))).map_err(runtime_error)?;
    Ok(())
}

#[cfg(feature = "logs")]
impl Databases {
    /// Deliver native PostgreSQL output to CloudWatch Logs. Embedders should call this periodically.
    pub async fn collect_logs(&self, store: &Store) -> Result<(), Error> {
        // Serialize file discovery with instance start, stop, and archive operations.
        let _live = self.children.lock().await;
        let rows = {
            let db = store.lock()?;
            let mut stmt =
                db.prepare("SELECT account,region,document FROM rds_resources WHERE kind='db'")?;
            stmt.query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
        };
        for (account, region, raw) in rows {
            let ctx = Context {
                account,
                region,
                endpoint: String::new(),
                identity: None,
                access_key: String::new(),
            };
            let result = (|| -> Result<(), Error> {
                let document: Value = serde_json::from_str(&raw)?;
                sync(
                    store,
                    &ctx,
                    required(&document["Local"], "Id")?,
                    required(&document, "DBInstanceIdentifier")?,
                    &path(self, &document)?,
                    matches!(
                        text(&document, "DBInstanceStatus"),
                        Some("stopped" | "failed")
                    ),
                )?;
                Ok(())
            })();
            if let Err(error) = result {
                tracing::warn!(%error,"RDS log delivery will retry");
            }
        }
        let archived = {
            let db = store.lock()?;
            let mut stmt = db.prepare("SELECT s.account,s.region,s.instance,s.name FROM rds_log_sources s
                WHERE s.archived=1 AND NOT EXISTS(SELECT 1 FROM rds_resources r WHERE r.account=s.account
                AND r.region=s.region AND r.kind='db' AND r.name=s.name AND json_extract(r.document,'$.Local.Id')=s.instance)")?;
            stmt.query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
        };
        for (account, region, id, name) in archived {
            let ctx = Context {
                account,
                region,
                endpoint: String::new(),
                identity: None,
                access_key: String::new(),
            };
            let result = (|| -> Result<(), Error> {
                uuid::Uuid::parse_str(&id).map_err(runtime_error)?;
                let file = self
                    .root
                    .with_extension("rds-logs")
                    .join(format!("{id}.log"));
                if sync(store, &ctx, &id, &name, &file, true)? {
                    match fs::remove_file(file) {
                        Ok(()) => {}
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        Err(error) => return Err(runtime_error(error)),
                    }
                    store.lock()?.execute("DELETE FROM rds_log_sources WHERE account=?1 AND region=?2 AND instance=?3",
                        params![ctx.account,ctx.region,id])?;
                }
                Ok(())
            })();
            if let Err(error) = result {
                tracing::warn!(%id,%error,"Archived RDS log delivery will retry");
            }
        }
        Ok(())
    }
}

#[cfg(feature = "logs")]
fn sync(
    store: &Store,
    ctx: &Context,
    id: &str,
    name: &str,
    path: &Path,
    stopped: bool,
) -> Result<bool, Error> {
    use std::io::{Read, Seek, SeekFrom};
    use std::os::unix::fs::MetadataExt;
    const LIMIT: usize = 256 * 1024;
    let mut file = match fs::File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(true),
        Err(error) => return Err(runtime_error(error)),
    };
    let metadata = file.metadata().map_err(runtime_error)?;
    let identity = format!("{}:{}", metadata.dev(), metadata.ino());
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let previous: Option<(String,i64)> = tx.query_row(
        "SELECT file_identity,offset FROM rds_log_sources WHERE account=?1 AND region=?2 AND instance=?3",
        params![ctx.account,ctx.region,id], |row| Ok((row.get(0)?,row.get(1)?)),
    ).optional()?;
    let offset = previous
        .filter(|(old, offset)| {
            old == &identity && *offset >= 0 && *offset as u64 <= metadata.len()
        })
        .map(|(_, offset)| offset as u64)
        .unwrap_or(0);
    file.seek(SeekFrom::Start(offset)).map_err(runtime_error)?;
    let mut bytes = Vec::new();
    file.take(LIMIT as u64)
        .read_to_end(&mut bytes)
        .map_err(runtime_error)?;
    let final_page = stopped && offset + bytes.len() as u64 >= metadata.len();
    let mut consumed = 0;
    let mut events = Vec::new();
    let now = chrono::Utc::now().timestamp_millis();
    while consumed < bytes.len() && events.len() < 1000 {
        let remaining = &bytes[consumed..];
        let (end, delimiter) = if let Some(end) = remaining.iter().position(|byte| *byte == b'\n') {
            (end, 1)
        } else if final_page || remaining.len() == LIMIT {
            let mut end = remaining.len();
            if !final_page
                && let Some(start) = remaining.iter().rposition(|byte| byte & 0xc0 != 0x80)
            {
                let width = match remaining[start] {
                    0xc2..=0xdf => 2,
                    0xe0..=0xef => 3,
                    0xf0..=0xf4 => 4,
                    _ => 1,
                };
                if end - start < width {
                    end = start;
                }
            }
            (end, 0)
        } else {
            break;
        };
        if end + delimiter == 0 {
            break;
        }
        let message = String::from_utf8_lossy(&remaining[..end]);
        if !message.is_empty() {
            events.push(json!({"timestamp":now,"message":message}));
        }
        consumed += end + delimiter;
    }
    if consumed == 0 {
        return Ok(offset == metadata.len());
    }
    if !events.is_empty() {
        let group = format!("/aws/rds/instance/{name}/postgresql");
        for (action, input) in [
            ("CreateLogGroup", json!({"logGroupName":group})),
            (
                "CreateLogStream",
                json!({"logGroupName":group,"logStreamName":id}),
            ),
        ] {
            if let Err(error) = crate::logs::dispatch(&tx, ctx, action, &input)
                && error.code != "ResourceAlreadyExistsException"
            {
                return Err(error);
            }
        }
        crate::logs::dispatch(
            &tx,
            ctx,
            "PutLogEvents",
            &json!({"logGroupName":group,"logStreamName":id,"logEvents":events}),
        )?;
    }
    tx.execute("INSERT INTO rds_log_sources(account,region,instance,name,file_identity,offset) VALUES(?1,?2,?3,?4,?5,?6)
        ON CONFLICT(account,region,instance) DO UPDATE SET file_identity=excluded.file_identity,offset=excluded.offset",
        params![ctx.account,ctx.region,id,name,identity,i64::try_from(offset+consumed as u64).map_err(runtime_error)?])?;
    tx.commit()?;
    Ok(offset + consumed as u64 == metadata.len())
}
