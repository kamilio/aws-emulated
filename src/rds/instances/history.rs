//! Native base backups and archived WAL for timestamp recovery.
use super::*;
use crate::rds::backups as catalog;

pub(super) fn configuration(runtime: &Databases, document: &Value) -> Result<String, Error> {
    // archive_mode is startup-only. Keep it stable across instance promotion.
    let independent = document.get("DBInstanceIdentifier").is_some();
    let shared = document["Local"].get("StandbySource").is_some() && !independent;
    let archive = if shared {
        "../../wal"
    } else {
        "../wal"
    };
    let command = if document["BackupRetentionPeriod"].as_u64().unwrap_or(0) > 0 {
        let directory = runtime.directory(document)?;
        let root = if shared {
            directory.parent().unwrap()
        } else {
            &directory
        };
        private_directory(&root.join("wal")).map_err(runtime_error)?;
        // PostgreSQL supplies only WAL segment/history names. Publish an entire,
        // durable file before acknowledging it to the native archiver.
        format!(
            "if test ! -f \"{archive}/%f.gz\"; then gzip -1 -c -- \"%p\" > \"{archive}/%f.gz.partial\" && sync \"{archive}/%f.gz.partial\" && mv -- \"{archive}/%f.gz.partial\" \"{archive}/%f.gz\" || exit 1; fi; sync \"{archive}/%f.gz\" \"{archive}\""
        )
    } else {
        "true".to_owned()
    };
    Ok(format!(
        "archive_mode = {}\narchive_command = {}\n",
        if independent { "always" } else { "on" },
        quote(&command)
    ))
}

fn entries(document: &Value) -> Vec<Value> {
    document["Local"]["History"]
        .as_array()
        .cloned()
        .unwrap_or_default()
}
pub(super) fn base(root: &Path, entry: &Value) -> Result<PathBuf, Error> {
    let id = required(entry, "Id")?;
    uuid::Uuid::parse_str(id).map_err(runtime_error)?;
    Ok(root.join("history").join(id))
}
fn segment(name: &str) -> bool {
    name.len() == 24 && name.bytes().all(|c| c.is_ascii_hexdigit())
}
fn wal_file(name: &str) -> bool {
    let name = name.strip_suffix(".gz").unwrap_or(name);
    segment(name)
        || name
            .strip_suffix(".history")
            .is_some_and(|s| s.len() == 8 && s.bytes().all(|c| c.is_ascii_hexdigit()))
}
fn sync(path: &Path) -> Result<(), Error> {
    fs::File::open(path)
        .and_then(|file| file.sync_all())
        .map_err(runtime_error)
}

pub(super) async fn maintain(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    document: &mut Value,
) -> Result<(), Error> {
    if mysql::engine(document) { return mysql::history::maintain(runtime,store,ctx,document).await; }
    if runtime.pglite.is_some() || read_replicas::terminated(document) {
        return Ok(());
    }
    let root = runtime.directory(document)?;
    if document["Local"]["Initialized"] == true && document["Local"].get("RestoreTime").is_some() {
        let recovery = root.join("recovery-wal");
        if recovery.exists() {
            fs::remove_dir_all(recovery).map_err(runtime_error)?;
        }
        document["Local"]
            .as_object_mut()
            .unwrap()
            .remove("RestoreTime");
        save_database(store, ctx, document)?;
    }
    let retention = document["BackupRetentionPeriod"].as_i64().unwrap_or(0);
    if retention == 0 {
        if document["Local"].get("History").is_some()
            || root.join("history").exists()
            || root.join("wal").exists()
        {
            // Invalidate the catalog before deleting files. An interrupted
            // cleanup must not reuse missing baselines if retention is enabled again.
            document["Local"]["History"] = json!([]);
            save_database(store, ctx, document)?;
            for path in [root.join("history"), root.join("wal")] {
                if path.exists() {
                    fs::remove_dir_all(path).map_err(runtime_error)?;
                }
            }
            for key in ["History", "HistoryLatestTime", "HistoryPauses"] {
                document["Local"].as_object_mut().unwrap().remove(key);
            }
            save_database(store, ctx, document)?;
        }
        return Ok(());
    }
    let mut history = entries(document);
    let now = chrono::Utc::now();
    let window = super::scheduled::window(document, now)?;
    if history.last().is_none_or(|last| {
        window.is_some_and(|start| last["Window"] != start)
            || catalog::time(&last["Time"]).is_ok_and(|time| time + chrono::Duration::days(1) <= now)
    }) {
        let directory = root.join("history");
        private_directory(&directory).map_err(runtime_error)?;
        // Unpublished captures are disposable. Published baselines stay intact
        // until their replacement has been committed to the catalog.
        for entry in fs::read_dir(&directory).map_err(runtime_error)? {
            let entry = entry.map_err(runtime_error)?;
            if entry.file_name() != "pending"
                && !history.iter().any(|item| {
                    item["Id"]
                        .as_str()
                        .is_some_and(|id| entry.file_name() == id)
                })
            {
                fs::remove_dir_all(entry.path()).map_err(runtime_error)?;
            }
        }
        let pending = directory.join("pending");
        snapshots::capture_to(runtime, document, &pending).await?;
        if let Some(last) = history.last() {
            incremental::compact(base(&root, last)?, pending.clone()).await;
        }
        let label =
            fs::read_to_string(pending.join("backup/backup_label")).map_err(runtime_error)?;
        let start = label
            .lines()
            .find(|line| line.starts_with("START WAL LOCATION:"))
            .and_then(|line| line.split("(file ").nth(1))
            .and_then(|s| s.strip_suffix(')'))
            .filter(|s| segment(s))
            .ok_or_else(|| runtime_error("Invalid PostgreSQL base-backup WAL location"))?;
        let entry = json!({"Id":uuid::Uuid::new_v4().to_string(),"Window":window,"Time":chrono::Utc::now().to_rfc3339(),"StartWal":start});
        fs::rename(&pending, base(&root, &entry)?).map_err(runtime_error)?;
        sync(&directory)?;
        history.push(entry);
        document["Local"]["History"] = json!(history);
        save_database(store, ctx, document)?;
    }
    let cutoff = catalog::cutoff(document, now)?;
    // Preserve the newest baseline preceding the retention boundary.
    let keep = history
        .iter()
        .rposition(|entry| catalog::time(&entry["Time"]).is_ok_and(|time| time <= cutoff))
        .unwrap_or(0);
    if keep > 0 {
        let discarded = history.drain(..keep).collect::<Vec<_>>();
        document["Local"]["History"] = json!(history);
        let earliest = catalog::time(&history[0]["Time"])?;
        if let Some(pauses) = document["Local"]["HistoryPauses"].as_array_mut() {
            pauses.retain(|pause| {
                pause
                    .get("End")
                    .is_none_or(|end| catalog::time(end).is_ok_and(|end| end >= earliest))
            });
        }
        save_database(store, ctx, document)?;
        for entry in discarded {
            fs::remove_dir_all(base(&root, &entry)?).map_err(runtime_error)?;
        }
    }
    if let Some(first) = history.first() {
        let first = required(first, "StartWal")?;
        for entry in fs::read_dir(root.join("wal")).map_err(runtime_error)? {
            let entry = entry.map_err(runtime_error)?;
            let name = entry.file_name().to_string_lossy().into_owned();
            let name = name.strip_suffix(".gz").unwrap_or(&name);
            if segment(name) && name[8..] < first[8..] {
                fs::remove_file(entry.path()).map_err(runtime_error)?;
            }
        }
    }
    let latest = document["Local"]
        .get("HistoryLatestTime")
        .map(catalog::time)
        .transpose()?;
    if latest.is_none_or(|latest| {
        latest + chrono::Duration::minutes(5) <= chrono::Utc::now()
            || history
                .last()
                .is_some_and(|entry| catalog::time(&entry["Time"]).is_ok_and(|time| time > latest))
    }) {
        checkpoint(runtime, store, ctx, document).await?;
    }
    Ok(())
}

pub(super) async fn checkpoint(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    document: &mut Value,
) -> Result<(), Error> {
    if runtime.pglite.is_some()
        || read_replicas::terminated(document)
        || (document["BackupRetentionPeriod"].as_u64().unwrap_or(0) == 0 && document["BacktrackWindow"].as_u64().unwrap_or(0) == 0)
        || entries(document).is_empty()
    {
        return Ok(());
    }
    if mysql::engine(document) {
        mysql::history::checkpoint(runtime,document).await?;
        return save_database(store,ctx,document);
    }
    output(Command::new("gzip").arg("--version").kill_on_drop(true)).await.map_err(|_| runtime_error(
        "PostgreSQL WAL backups require gzip; install it with your package manager (for example, apt install gzip)"
    ))?;
    // Publish only after a later commit marker and its WAL are durable.
    let latest = chrono::Utc::now();
    // Standbys cannot switch WAL. Emit the marker on the current primary,
    // then wait for this instance's own archiver before publishing its time.
    let (_, primary) = read_replicas::ancestry(&*store.lock()?, ctx, document)?;
    let primary = primary.as_ref().unwrap_or(document);
    if read_replicas::terminated(primary) {
        return Ok(());
    }
    flush(runtime, primary, document).await?;
    document["Local"]["HistoryLatestTime"] = json!(latest.to_rfc3339());
    save_database(store, ctx, document)
}

pub(super) fn pause(document: &mut Value) {
    if let Some(latest) = document["Local"].get("HistoryLatestTime").cloned() {
        if !document["Local"]["HistoryPauses"].is_array() {
            document["Local"]["HistoryPauses"] = json!([]);
        }
        document["Local"]["HistoryPauses"]
            .as_array_mut()
            .unwrap()
            .push(json!({"Start":latest}));
    }
}

pub(super) fn resume(document: &mut Value) {
    if let Some(pause) = document["Local"]["HistoryPauses"]
        .as_array_mut()
        .and_then(|pauses| pauses.last_mut())
        && pause.get("End").is_none()
    {
        pause["End"] = json!(chrono::Utc::now().to_rfc3339());
    }
}

pub(super) async fn reconcile(runtime: &Databases, store: &Store) -> Result<(), Error> {
    if runtime.pglite.is_some() {
        return Ok(());
    }
    let rows = {
        let db = store.lock()?;
        let mut query = db.prepare("SELECT account,region,document FROM rds_resources WHERE kind IN ('db','cluster') AND (kind='cluster' OR json_extract(document,'$.DBClusterIdentifier') IS NULL) AND COALESCE(json_extract(document,'$.DBInstanceStatus'),json_extract(document,'$.Status'))='available' AND (json_extract(document,'$.Local.RestoreTime') IS NOT NULL OR ((json_extract(document,'$.BackupRetentionPeriod')>0 OR COALESCE(json_extract(document,'$.BacktrackWindow'),0)>0) AND (json_extract(document,'$.Local.History[#-1].Time') IS NULL OR julianday(json_extract(document,'$.Local.History[#-1].Time'))<=julianday(?1) OR json_extract(document,'$.Local.HistoryLatestTime') IS NULL OR julianday(json_extract(document,'$.Local.HistoryLatestTime'))<=julianday(?2))) OR (json_extract(document,'$.BackupRetentionPeriod')=0 AND COALESCE(json_extract(document,'$.BacktrackWindow'),0)=0 AND json_extract(document,'$.Local.History') IS NOT NULL))")?;
        query
            .query_map(
                [
                    (chrono::Utc::now() - chrono::Duration::days(1)).to_rfc3339(),
                    (chrono::Utc::now() - chrono::Duration::minutes(5)).to_rfc3339(),
                ],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                    ))
                },
            )?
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
        let mut document = serde_json::from_str(&raw)?;
        if let Err(error) = maintain(runtime, store, &ctx, &mut document).await {
            tracing::warn!(%error,"Database history maintenance will retry");
        }
    }
    Ok(())
}

async fn flush(runtime: &Databases, source: &Value, target: &Value) -> Result<(), Error> {
    let data = runtime.directory(source)?.join("pgdata");
    let port = native_port(source)?;
    // A committed WAL message gives idle databases a transaction after the
    // requested time, so PostgreSQL can prove it reached the recovery target.
    runtime
        .sql(
            &data,
            port,
            "SELECT pg_logical_emit_message(true,'aws-emulated-recovery','');",
        )
        .await?;
    let segment = runtime
        .sql(&data, port, "SELECT pg_walfile_name(pg_switch_wal());")
        .await?;
    let segment = segment.trim();
    if !self::segment(segment) {
        return Err(runtime_error("Invalid PostgreSQL WAL file"));
    }
    let archive = runtime.directory(target)?.join("wal");
    let file = archive.join(format!("{segment}.gz"));
    let legacy = archive.join(segment);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while !file.exists() && !legacy.exists() {
        if tokio::time::Instant::now() >= deadline {
            return Err(runtime_error(
                "PostgreSQL WAL archiving timed out; install gzip if missing and inspect postgres.log and available disk space",
            ));
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    sync(if file.exists() { &file } else { &legacy })?;
    sync(&archive)
}

fn copy_wal(source: &Path, target: &Path) -> Result<(), Error> {
    let pending = target.with_extension("partial");
    if pending.exists() {
        fs::remove_dir_all(&pending).map_err(runtime_error)?;
    }
    private_directory(&pending).map_err(runtime_error)?;
    for entry in fs::read_dir(source).map_err(runtime_error)? {
        let entry = entry.map_err(runtime_error)?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if !wal_file(&name) {
            continue;
        }
        if !entry.file_type().map_err(runtime_error)?.is_file() {
            return Err(runtime_error("WAL archive contains a non-regular file"));
        }
        let destination = pending.join(name);
        fs::copy(entry.path(), &destination).map_err(runtime_error)?;
        sync(&destination)?;
    }
    sync(&pending)?;
    if target.exists() {
        fs::remove_dir_all(target).map_err(runtime_error)?;
    }
    fs::rename(pending, target).map_err(runtime_error)?;
    sync(target.parent().unwrap())
}

pub(super) async fn retain(
    runtime: &Databases,
    source: &Value,
    backup: &mut Value,
) -> Result<(), Error> {
    if entries(source).is_empty() {
        return Ok(());
    }
    let from = runtime.directory(source)?;
    let to = runtime.directory(backup)?;
    let history = to.join("history");
    if history.exists() {
        fs::remove_dir_all(&history).map_err(runtime_error)?;
    }
    snapshots::copy_backup(&from.join("history"), &history)?;
    if mysql::engine(source) { mysql::history::copy_logs(&from.join("wal"), &to.join("wal"),required(&source["Local"]["History"][0],"StartBinlog")?,required(&source["Local"],"HistoryBinlogEnd")?)?;
        backup["Local"]["HistoryBinlogEnd"] = source["Local"]["HistoryBinlogEnd"].clone(); }
    else { copy_wal(&from.join("wal"), &to.join("wal"))?; }
    backup["Local"]["History"] = source["Local"]["History"].clone();
    Ok(())
}

pub(super) async fn materialize(
    runtime: &Databases,
    source: &Value,
    backup: &mut Value,
    time: chrono::DateTime<chrono::Utc>,
) -> Result<(), Error> {
    let history = entries(source);
    let entry = history
        .iter()
        .rev()
        .find(|entry| catalog::time(&entry["Time"]).is_ok_and(|start| start <= time))
        .ok_or_else(|| invalid("No retained native base backup precedes the requested time"))?;
    let root = runtime.directory(source)?;
    snapshots::copy_archive(runtime, &base(&root, entry)?.join("backup"), backup).await?;
    if mysql::engine(source) { mysql::history::copy_logs(&root.join("wal"), &runtime.directory(backup)?.join("wal"),required(entry,"StartBinlog")?,required(&source["Local"],"HistoryBinlogEnd")?)?; }
    else { copy_wal(&root.join("wal"), &runtime.directory(backup)?.join("wal"))?; }
    backup["Local"]["RestoreTime"] = json!(time.to_rfc3339());
    Ok(())
}

pub(super) fn prepare_restore(
    runtime: &Databases,
    document: &Value,
    staging: &Path,
) -> Result<(), Error> {
    let Some(time) = document["Local"].get("RestoreTime") else {
        return Ok(());
    };
    let time = catalog::time(time)?;
    let source = runtime.directory(&json!({"Local":{"Id":document["Local"]["RestoreSnapshotId"]},"StorageEncrypted":document["Local"]["RestoreSnapshotEncrypted"]}))?;
    copy_wal(
        &source.join("wal"),
        &runtime.directory(document)?.join("recovery-wal"),
    )?;
    private_write(&staging.join("postgresql.auto.conf"),format!("restore_command = 'if test -f ../recovery-wal/%f.gz; then gzip -dc -- ../recovery-wal/%f.gz > %p; else cp -- ../recovery-wal/%f %p; fi'\nrecovery_target_time = {}\nrecovery_target_action = 'promote'\nrecovery_target_timeline = 'latest'\n",quote(&time.to_rfc3339())).as_bytes())?;
    private_write(&staging.join("recovery.signal"), b"")
}
