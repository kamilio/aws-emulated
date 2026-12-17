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
                        if mysql::engine(&document) {
                            "error"
                        } else {
                            "postgresql"
                        },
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
                if sync(
                    store, discovered, &ctx, &id, &name, &kind, &log_type, &file, true,
                )? {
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

// Linux reclaims committed prefixes of native output without changing append
// offsets. Expose only the retained extent while keeping download cursors stable.
fn retained_start(file: &fs::File) -> Result<u64, Error> {
    #[cfg(target_os = "linux")]
    {
        use nix::{
            errno::Errno,
            unistd::{Whence, lseek},
        };
        match lseek(file, 0, Whence::SeekData) {
            Ok(offset) => Ok(offset as u64),
            Err(Errno::ENXIO) => Ok(file.metadata().map_err(runtime_error)?.len()),
            Err(Errno::EINVAL | Errno::ENOTSUP) => Ok(0),
            Err(error) => Err(runtime_error(error)),
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = file;
        Ok(0)
    }
}

pub(super) fn dispatch(
    store: &Store,
    runtime: &Databases,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    use std::io::{Read, Seek, SeekFrom};
    let instance = {
        let db = store.lock()?;
        let instance = load(
            &db,
            ctx,
            "db",
            &instance_name(ctx, required(input, "DBInstanceIdentifier")?)?,
        )?;
        if instance.get("DBClusterIdentifier").is_some() {
            let cluster = members::parent(&db, ctx, &instance)?;
            if readers::writer(&cluster, &instance) {
                cluster
            } else if let Some(reader) = readers::selected(&cluster, &instance) {
                readers::native(&cluster, reader)
            } else {
                return Err(Error::new(
                    "DBInstanceNotReady",
                    "DB instance logs are not ready",
                ));
            }
        } else {
            instance
        }
    };
    let file = path(runtime, &instance)?;
    let name = if mysql::engine(&instance) {
        "error/mysql-error.log"
    } else {
        "error/postgresql.log"
    };
    let metadata = match fs::metadata(&file) {
        Ok(metadata) => Some(metadata),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(runtime_error(error)),
    };
    if action == "DescribeDBLogFiles" {
        no_filters(input)?;
        let integer = |field| -> Result<Option<u64>, Error> {
            text(input, field)
                .map(|value| {
                    value
                        .parse()
                        .map_err(|_| invalid(format!("Invalid {field}")))
                })
                .transpose()
        };
        let since = integer("FileLastWritten")?;
        let size = integer("FileSize")?;
        let mut files = Vec::new();
        if let Some(metadata) = metadata {
            let written = metadata
                .modified()
                .map_err(runtime_error)?
                .duration_since(std::time::UNIX_EPOCH)
                .map_err(runtime_error)?
                .as_millis() as u64;
            let file = fs::File::open(&file).map_err(runtime_error)?;
            let available = metadata.len().saturating_sub(retained_start(&file)?);
            if text(input, "FilenameContains").is_none_or(|value| name.contains(value))
                && since.is_none_or(|value| written >= value)
                && size.is_none_or(|value| available > value)
            {
                files.push(json!({"LogFileName":name,"LastWritten":written,"Size":available}));
            }
        }
        return page(ctx, action, input, "DescribeDBLogFiles", files);
    }
    if required(input, "LogFileName")? != name || metadata.is_none() {
        let mut error = Error::new("DBLogFileNotFoundFault", "Log file does not exist");
        error.status = StatusCode::NOT_FOUND;
        return Err(error);
    }
    let lines = text(input, "NumberOfLines")
        .map(|value| {
            value
                .parse::<usize>()
                .ok()
                .filter(|v| *v > 0)
                .ok_or_else(|| invalid("NumberOfLines must be positive"))
        })
        .transpose()?
        .unwrap_or(10_000);
    let mut file = fs::File::open(file).map_err(runtime_error)?;
    let length = file.metadata().map_err(runtime_error)?.len();
    let retained = retained_start(&file)?.min(length);
    let binding = json!([ctx.account, ctx.region, instance["Local"]["Id"], name]);
    let marker = text(input, "Marker");
    let start = match marker {
        Some("0") => 0,
        Some(token) => {
            let token: Value = URL_SAFE_NO_PAD
                .decode(token)
                .ok()
                .and_then(|raw| serde_json::from_slice(&raw).ok())
                .ok_or_else(|| invalid("Invalid Marker"))?;
            if token["binding"] != binding {
                return Err(invalid("Marker belongs to another log file"));
            }
            token["offset"]
                .as_u64()
                .filter(|offset| *offset <= length)
                .ok_or_else(|| invalid("Invalid Marker"))?
        }
        None => length.saturating_sub(1024 * 1024),
    };
    let start = start.max(retained);
    file.seek(SeekFrom::Start(start)).map_err(runtime_error)?;
    let mut bytes = Vec::new();
    file.take((length - start).min(1024 * 1024))
        .read_to_end(&mut bytes)
        .map_err(runtime_error)?;
    let mut begin = 0;
    let mut end = bytes.len();
    // Reclamation can start the retained extent inside a UTF-8 character.
    while begin < end && bytes[begin] & 0xc0 == 0x80 {
        begin += 1;
    }
    if marker.is_none() {
        let mut remaining = lines;
        for i in (0..bytes.len()).rev() {
            if bytes[i] == b'\n' && i + 1 < bytes.len() {
                remaining -= 1;
                if remaining == 0 {
                    begin = i + 1;
                    break;
                }
            }
        }
        // An arbitrary byte window can begin in the middle of a UTF-8 character.
        while begin < end && bytes[begin] & 0xc0 == 0x80 {
            begin += 1;
        }
    } else {
        let mut remaining = lines;
        for (i, byte) in bytes.iter().enumerate() {
            if *byte == b'\n' {
                remaining -= 1;
                if remaining == 0 {
                    end = i + 1;
                    break;
                }
            }
        }
        if let Err(error) = std::str::from_utf8(&bytes[begin..end]) {
            if error.error_len().is_none() {
                end = begin + error.valid_up_to();
            }
        }
    }
    let offset = start + end as u64;
    Ok(
        json!({"LogFileData":String::from_utf8_lossy(&bytes[begin..end]),
        "Marker":URL_SAFE_NO_PAD.encode(serde_json::to_vec(&json!({"binding":binding,"offset":offset}))?),
        "AdditionalDataPending":offset < length}),
    )
}

#[cfg(test)]
mod download_tests {
    use super::*;

    #[test]
    fn mysql_logs_missing_files_and_cross_instance_cursors() {
        let root = std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("rds-log-download-{}", uuid::Uuid::new_v4()));
        let store = Store::open(&root.join("state.sqlite")).unwrap();
        let runtime = Databases::new(
            PathBuf::new(),
            &root.join("state.sqlite"),
            "127.0.0.1".parse().unwrap(),
            "localhost".into(),
        )
        .unwrap();
        let ctx = Context::from_request(&axum::http::HeaderMap::new(), &"/".parse().unwrap(), "");
        for name in ["first", "second"] {
            let document = json!({"DBInstanceIdentifier":name,"Engine":"mysql","Local":{"Id":uuid::Uuid::new_v4().to_string()}});
            save(&store.lock().unwrap(), &ctx, "db", name, &document).unwrap();
            let input = json!({"DBInstanceIdentifier":name});
            assert_eq!(
                dispatch(&store, &runtime, &ctx, "DescribeDBLogFiles", &input).unwrap()["DescribeDBLogFiles"],
                json!([])
            );
            let path = path(&runtime, &document).unwrap();
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, b"mysql native output\n").unwrap();
        }
        let input = json!({"DBInstanceIdentifier":"first", "LogFileName":"error/mysql-error.log","Marker":"0"});
        let response =
            dispatch(&store, &runtime, &ctx, "DownloadDBLogFilePortion", &input).unwrap();
        assert_eq!(response["LogFileData"], "mysql native output\n");
        let mut next = input.clone();
        next["DBInstanceIdentifier"] = json!("second");
        next["Marker"] = response["Marker"].clone();
        assert_eq!(
            dispatch(&store, &runtime, &ctx, "DownloadDBLogFilePortion", &next)
                .unwrap_err()
                .code,
            "InvalidParameterValue"
        );
        drop(store);
        fs::remove_dir_all(root).unwrap();
    }
}

#[cfg(all(test, feature = "discovery"))]
mod retention_tests {
    use super::*;

    #[test]
    fn log_export_reclaims_prefix_and_downloads_retained_native_bytes() {
        let root = std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("rds-log-retention-{}", uuid::Uuid::new_v4()));
        let store = Store::open(&root.join("state.sqlite")).unwrap();
        let ctx = Context::from_request(&axum::http::HeaderMap::new(), &"/".parse().unwrap(), "");
        let path = root.join("postgres.log");
        let contents = format!("{}\n", "x".repeat(2 * 1024 * 1024));
        fs::write(&path, &contents).unwrap();
        for _ in 0..10 {
            if sync(
                &store,
                true,
                &ctx,
                "instance",
                "application",
                "instance",
                "postgresql",
                &path,
                true,
            )
            .unwrap()
            {
                break;
            }
        }
        let file = fs::File::open(&path).unwrap();
        let start = retained_start(&file).unwrap();
        #[cfg(target_os = "linux")]
        assert!(start > 0);
        use std::io::{Read, Seek, SeekFrom};
        let mut file = file;
        file.seek(SeekFrom::Start(start)).unwrap();
        let mut retained = String::new();
        file.read_to_string(&mut retained).unwrap();
        assert!(!retained.contains('\0'));
        assert_eq!(retained, contents[start as usize..]);
        drop(store);
        fs::remove_dir_all(root).unwrap();
    }
}
