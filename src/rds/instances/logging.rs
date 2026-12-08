use super::*;

fn path(databases: &Databases, document: &Value) -> Result<PathBuf, Error> {
    Ok(databases
        .directory(document)?
        .join(if document["Local"]["Backend"] == "pglite" {
            "pglite.log"
        } else if mysql::engine(document) {
            "mysql.log"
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
    source: &Value,
) -> Result<(), Error> {
    let current = path(databases, source)?;
    if !current.exists() {
        return Ok(());
    }
    let id = required(&source["Local"], "Id")?;
    let cluster = document.get("DBClusterIdentifier").is_some();
    let archive = if document["StorageEncrypted"] == true {
        databases.encrypted.path()?.join("logs")
    } else {
        databases.root.with_extension("rds-logs")
    };
    private_directory(&archive).map_err(runtime_error)?;
    store.lock()?.execute(
        "INSERT INTO rds_log_sources(account,region,instance,name,archived,kind,log_type) VALUES(?1,?2,?3,?4,1,?5,?6)
         ON CONFLICT(account,region,instance) DO UPDATE SET archived=1",
        params![
            ctx.account,
            ctx.region,
            id,
            required(document, if cluster {"DBClusterIdentifier"} else {"DBInstanceIdentifier"})?,
            if cluster {"cluster"} else {"instance"},
            if mysql::engine(document) {"error"} else {"postgresql"}
        ],
    )?;
    fs::rename(current, archive.join(format!("{id}.log"))).map_err(runtime_error)?;
    Ok(())
}

#[cfg(any(feature = "logs", feature = "discovery"))]
impl Databases {
    /// Deliver native database output to CloudWatch Logs. Embedders should call this periodically.
    #[cfg(feature = "logs")]
    pub async fn collect_logs(&self, store: &Store) -> Result<(), Error> {
        self.collect_output(store, false).await
    }

    /// Capture output durably for `discovery::deliver_logs`, without enabling Logs locally.
    #[cfg(feature = "discovery")]
    pub async fn collect_logs_discovered(&self, store: &Store) -> Result<(), Error> {
        self.collect_output(store, true).await
    }

    async fn collect_output(&self, store: &Store, discovered: bool) -> Result<(), Error> {
        // Serialize file discovery with instance start, stop, and archive operations.
        let mut live = self.children.lock().await;
        let rows = {
            let db = store.lock()?;
            let mut stmt =
                db.prepare("SELECT account,region,document FROM rds_resources WHERE kind='cluster' OR (kind='db' AND json_extract(document,'$.Local.ClusterId') IS NULL)")?;
            stmt.query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
        };
        let mut sources = BTreeSet::new();
        for (account, region, raw) in rows {
            let ctx = Context {
                account,
                region,
                endpoint: String::new(),
                identity: None,
                access_key: String::new(),
            };
            let document: Value = serde_json::from_str(&raw)?;
            let cluster = document.get("DBClusterIdentifier").is_some();
            for source in
                std::iter::once(document.clone()).chain(readers::documents(&document, true))
            {
                let id = required(&source["Local"], "Id")?;
                let result = (|| -> Result<(), Error> {
                    let current = path(self, &source)?;
                    if current.exists() {
                        sources.insert(id.to_owned());
                    }
                    let stopped = match live.get_mut(id) {
                        Some(child) => child.try_wait().map_err(runtime_error)?.is_some(),
                        None => true,
                    };
                    sync(
                        store,
                        discovered,
                        &ctx,
                        id,
                        required(
                            &document,
                            if cluster {
                                "DBClusterIdentifier"
                            } else {
                                "DBInstanceIdentifier"
                            },
                        )?,
                        if cluster { "cluster" } else { "instance" },
                        if mysql::engine(&document) { "error" } else { "postgresql" },
                        &current,
                        stopped,
                    )?;
                    Ok(())
                })();
                if let Err(error) = result {
                    tracing::warn!(%id,%error,"RDS log delivery will retry");
                }
            }
        }
        let archived = {
            let db = store.lock()?;
            let mut stmt = db.prepare(
                "SELECT account,region,instance,name,kind,log_type FROM rds_log_sources WHERE archived=1",
            )?;
            stmt.query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, String>(5)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
        };
        for (account, region, id, name, kind, log_type) in archived {
            let ctx = Context {
                account,
                region,
                endpoint: String::new(),
                identity: None,
                access_key: String::new(),
            };
            let result = (|| -> Result<(), Error> {
                uuid::Uuid::parse_str(&id).map_err(runtime_error)?;
                let mut file = self
                    .root
                    .with_extension("rds-logs")
                    .join(format!("{id}.log"));
                if !file.exists() && self.encrypted.exists() {
                    let encrypted = self
                        .encrypted
                        .path()?
                        .join("logs")
                        .join(format!("{id}.log"));
                    if encrypted.exists() {
                        file = encrypted;
                    }
                }
                // A crash can leave the archive marker committed before the
                // rename. Keep that live source's checkpoint until archive retries.
                if !file.exists() && sources.contains(&id) {
                    return Ok(());
                }
                if sync(store, discovered, &ctx, &id, &name, &kind, &log_type, &file, true)? {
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

#[cfg(any(feature = "logs", feature = "discovery"))]
#[allow(clippy::too_many_arguments)]
fn sync(
    store: &Store,
    discovered: bool,
    ctx: &Context,
    id: &str,
    name: &str,
    kind: &str,
    log_type: &str,
    path: &Path,
    stopped: bool,
) -> Result<bool, Error> {
    use std::os::unix::fs::MetadataExt;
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
    let (consumed, events) = crate::native_logs::read_output(&mut file, offset, stopped)?;
    if consumed == 0 {
        drop(tx);
        drop(db);
        crate::native_logs::reclaim_output(path, &metadata, offset);
        return Ok(offset == metadata.len());
    }
    crate::native_logs::write(
        &tx,
        ctx,
        &format!("/aws/rds/{kind}/{name}/{log_type}"),
        id,
        &events,
        discovered,
    )?;
    tx.execute("INSERT INTO rds_log_sources(account,region,instance,name,file_identity,offset,kind,log_type) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)
        ON CONFLICT(account,region,instance) DO UPDATE SET file_identity=excluded.file_identity,offset=excluded.offset",
        params![ctx.account,ctx.region,id,name,identity,i64::try_from(offset+consumed as u64).map_err(runtime_error)?,kind,log_type])?;
    tx.commit()?;
    drop(db);
    crate::native_logs::reclaim_output(path, &metadata, offset + consumed as u64);
    Ok(offset + consumed as u64 == metadata.len())
}
