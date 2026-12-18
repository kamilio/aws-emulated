//! Clone baselines plus immutable native binlogs for point-in-time recovery.
use super::*;
use crate::rds::backups as catalog;

fn binlog(name: &str) -> bool {
    name.strip_prefix("binlog.")
        .is_some_and(|suffix| suffix.len() >= 6 && suffix.bytes().all(|b| b.is_ascii_digit()))
}

pub(in crate::rds::instances) async fn checkpoint(
    runtime: &Databases,
    document: &mut Value,
) -> Result<(), Error> {
    let root = runtime.directory(document)?;
    let latest = chrono::Utc::now();
    sql(runtime, &root, "FLUSH BINARY LOGS").await?;
    let logs = sql(runtime, &root, "SHOW BINARY LOGS").await?;
    let logs = logs
        .lines()
        .filter_map(|line| line.split('\t').next())
        .collect::<Vec<_>>();
    let archive = root.join("wal");
    private_directory(&archive).map_err(runtime_error)?;
    for name in logs.iter().take(logs.len().saturating_sub(1)) {
        if !binlog(name) {
            return Err(runtime_error("Unexpected MySQL binlog name"));
        }
        let target = archive.join(name);
        if target.exists() {
            continue;
        }
        let staging = archive.join(format!("{name}.partial"));
        fs::copy(root.join(name), &staging).map_err(runtime_error)?;
        fs::File::open(&staging)
            .and_then(|f| f.sync_all())
            .map_err(runtime_error)?;
        fs::rename(staging, target).map_err(runtime_error)?;
    }
    fs::File::open(&archive)
        .and_then(|f| f.sync_all())
        .map_err(runtime_error)?;
    document["Local"]["HistoryBinlogEnd"] = json!(
        logs.get(logs.len().saturating_sub(2))
            .ok_or_else(|| runtime_error("MySQL did not rotate the binlog"))?
    );
    document["Local"]["HistoryLatestTime"] = json!(latest.to_rfc3339());
    Ok(())
}

pub(in crate::rds::instances) async fn maintain(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    document: &mut Value,
) -> Result<(), Error> {
    let root = runtime.directory(document)?;
    if document["Local"]["Initialized"] == true && document["Local"].get("RestoreTime").is_some() {
        document["Local"]
            .as_object_mut()
            .unwrap()
            .remove("RestoreTime");
        save_database(store, ctx, document)?;
    }
    let mut history = document["Local"]["History"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    if document["BackupRetentionPeriod"].as_u64().unwrap_or(0) == 0 && document["BacktrackWindow"].as_u64().unwrap_or(0) == 0 {
        document["Local"]["History"] = json!([]);
        save_database(store, ctx, document)?;
        document["Local"]
            .as_object_mut()
            .unwrap()
            .remove("HistoryLatestTime");
        document["Local"]
            .as_object_mut()
            .unwrap()
            .remove("HistoryPauses");
        for name in ["history", "wal"] {
            if root.join(name).exists() {
                fs::remove_dir_all(root.join(name)).map_err(runtime_error)?;
            }
        }
        document["Local"].as_object_mut().unwrap().remove("History");
        document["Local"]
            .as_object_mut()
            .unwrap()
            .remove("HistoryBinlogEnd");
        save_database(store, ctx, document)?;
        if document.get("BacktrackWindow").is_some() { super::super::backtrack::prune(runtime, store, ctx, document).await?; }
        return Ok(());
    }
    if history.is_empty() {
        output(command(&runtime.mysql_client.with_file_name("mysqlbinlog")).args(["--no-defaults","--version"])).await.map_err(|_|runtime_error(
            "MySQL automated backups require mysqlbinlog beside the configured mysql client; install the matching MySQL client tools manually"
        ))?;
    }
    let now = chrono::Utc::now();
    let window = super::super::scheduled::window(document, now)?;
    if history.last().is_none_or(|last| {
        window.is_some_and(|start| last["Window"] != start)
            || catalog::time(&last["Time"]).is_ok_and(|time| time + chrono::Duration::days(1) <= now)
    }) {
        let directory = root.join("history");
        private_directory(&directory).map_err(runtime_error)?;
        for entry in fs::read_dir(&directory).map_err(runtime_error)? {
            let entry = entry.map_err(runtime_error)?;
            if !history.iter().any(|item| {
                item["Id"]
                    .as_str()
                    .is_some_and(|id| entry.file_name() == id)
            }) {
                fs::remove_dir_all(entry.path()).map_err(runtime_error)?;
            }
        }
        let pending = directory.join("pending");
        if pending.exists() {
            fs::remove_dir_all(&pending).map_err(runtime_error)?;
        }
        let logs = sql(runtime, &root, "SHOW BINARY LOGS").await?;
        let start = logs
            .lines()
            .last()
            .and_then(|line| line.split('\t').next())
            .filter(|name| binlog(name))
            .ok_or_else(|| runtime_error("MySQL binlog is unavailable"))?;
        backups::capture(runtime, document, &pending).await?;
        if let Some(last) = history.last() {
            incremental::compact(super::super::history::base(&root, last)?, pending.clone()).await;
        }
        let entry = json!({"Id":uuid::Uuid::new_v4().to_string(),"Window":window,"Time":chrono::Utc::now().to_rfc3339(),"StartBinlog":start});
        fs::rename(&pending, directory.join(required(&entry, "Id")?)).map_err(runtime_error)?;
        fs::File::open(&directory)
            .and_then(|f| f.sync_all())
            .map_err(runtime_error)?;
        history.push(entry);
        document["Local"]["History"] = json!(history);
        save_database(store, ctx, document)?;
    }
    if document.get("BacktrackWindow").is_some() && document["Local"].get("BacktrackEarliest").is_none() {
        document["Local"]["BacktrackEarliest"] = history[0]["Time"].clone();
        save_database(store, ctx, document)?;
    }
    let cutoff = catalog::cutoff(document, now)?.min(now - chrono::Duration::seconds(document["BacktrackWindow"].as_i64().unwrap_or(0)));
    let keep = history
        .iter()
        .rposition(|entry| catalog::time(&entry["Time"]).is_ok_and(|time| time <= cutoff))
        .unwrap_or(0);
    if keep > 0 {
        let discarded = history.drain(..keep).collect::<Vec<_>>();
        document["Local"]["History"] = json!(history);
        save_database(store, ctx, document)?;
        for entry in discarded {
            fs::remove_dir_all(root.join("history").join(required(&entry, "Id")?))
                .map_err(runtime_error)?;
        }
    }
    if document["Local"]
        .get("HistoryLatestTime")
        .is_none_or(|latest| {
            catalog::time(latest).is_ok_and(|time| {
                time + chrono::Duration::minutes(5) <= now
                    || history.last().is_some_and(|entry| {
                        catalog::time(&entry["Time"]).is_ok_and(|start| start > time)
                    })
            })
        })
    {
        checkpoint(runtime, document).await?;
        save_database(store, ctx, document)?;
    }
    if let Some(first) = history.first() {
        let start = required(first, "StartBinlog")?;
        for entry in fs::read_dir(root.join("wal")).map_err(runtime_error)? {
            let entry = entry.map_err(runtime_error)?;
            let name = entry.file_name().to_string_lossy().into_owned();
            if binlog(&name) && name.as_str() < start {
                fs::remove_file(entry.path()).map_err(runtime_error)?;
            }
        }
        // Native MySQL retains files required by the oldest baseline. Replica
        // recovery uses these same logs; no second archiving process is needed.
        sql(
            runtime,
            &root,
            &format!("PURGE BINARY LOGS TO {}", literal(start)),
        )
        .await?;
    }
    if document.get("BacktrackWindow").is_some() && document["Local"].get("Backtrack").is_none() {
        super::super::backtrack::prune(runtime, store, ctx, document).await?;
    }
    Ok(())
}

pub(in crate::rds::instances) fn copy_logs(
    source: &Path,
    destination: &Path,
    first: &str,
    last: &str,
) -> Result<(), Error> {
    let number = |name: &str| -> Result<u64, Error> {
        if !binlog(name) {
            return Err(runtime_error("Invalid retained MySQL binlog name"));
        }
        name[7..].parse().map_err(runtime_error)
    };
    let first = number(first)?;
    let last = number(last)?;
    if first > last {
        return Err(runtime_error("Invalid retained MySQL binlog range"));
    }
    private_directory(destination).map_err(runtime_error)?;
    let mut names = Vec::new();
    for index in first..=last {
        let name = format!("binlog.{index:06}");
        let path = source.join(&name);
        if !fs::symlink_metadata(&path)
            .map_err(runtime_error)?
            .is_file()
        {
            return Err(runtime_error("MySQL binlog is not a regular file"));
        }
        let target = destination.join(&name);
        fs::copy(path, &target).map_err(runtime_error)?;
        fs::File::open(target)
            .and_then(|f| f.sync_all())
            .map_err(runtime_error)?;
        names.push(name);
    }
    private_write(
        &destination.join("files.json"),
        &serde_json::to_vec(&names).map_err(runtime_error)?,
    )?;
    fs::File::open(destination)
        .and_then(|f| f.sync_all())
        .map_err(runtime_error)?;
    Ok(())
}

pub(super) async fn replay(runtime: &Databases, document: &Value) -> Result<(), Error> {
    let Some(time) = document["Local"].get("RestoreTime") else {
        return Ok(());
    };
    if document["Local"]["Initialized"] == true {
        return Ok(());
    }
    let time = catalog::time(time)?;
    let root = runtime.directory(document)?;
    let snapshot = runtime.directory(&json!({"Local":{"Id":document["Local"]["RestoreSnapshotId"]},"StorageEncrypted":document["Local"]["RestoreSnapshotEncrypted"]}))?;
    let names: Vec<String> =
        serde_json::from_slice(&fs::read(snapshot.join("wal/files.json")).map_err(runtime_error)?)
            .map_err(runtime_error)?;
    if names.is_empty() || names.iter().any(|name| !binlog(name)) {
        return Err(runtime_error("Invalid MySQL recovery binlog manifest"));
    }
    let files = names
        .iter()
        .map(|name| snapshot.join("wal").join(name))
        .collect::<Vec<_>>();
    if files.iter().any(|file| !file.is_file()) {
        return Err(runtime_error("MySQL recovery binlogs are missing"));
    }
    let executed = sql(runtime, &root, "SELECT @@GLOBAL.gtid_executed").await?;
    // mysqlbinlog timestamps are seconds in the process timezone. Restore up to
    // the requested second, excluding later events, using its native decoder.
    let binary = runtime.mysql_client.with_file_name("mysqlbinlog");
    let mut decoder = command(&binary).args(["--no-defaults","--verify-binlog-checksum"])
        .arg(format!("--exclude-gtids={}",executed.trim()))
        .arg(format!("--stop-datetime={}",(time+chrono::Duration::seconds(1)).format("%Y-%m-%d %H:%M:%S")))
        .env("TZ","UTC").args(files).stdout(Stdio::piped()).stderr(Stdio::null()).spawn()
        .map_err(|_|runtime_error("MySQL point-in-time recovery requires mysqlbinlog beside the configured mysql client; install the matching MySQL client tools manually"))?;
    let mut client = command(&runtime.mysql_client)
        .arg(format!(
            "--defaults-file={}",
            root.join("mysql-client.cnf").display()
        ))
        .args([
            "--binary-mode",
            "--protocol=SOCKET",
            "--socket=/proc/self/cwd/mysql.sock",
        ])
        .current_dir(root.join("mysql-data"))
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(runtime_error)?;
    tokio::time::timeout(Duration::from_secs(120), async {
        let mut input = client.stdin.take().unwrap();
        tokio::io::copy(&mut decoder.stdout.take().unwrap(), &mut input)
            .await
            .map_err(runtime_error)?;
        drop(input);
        let decoded = decoder.wait().await.map_err(runtime_error)?;
        let applied = client.wait().await.map_err(runtime_error)?;
        if !decoded.success() || !applied.success() {
            return Err(runtime_error("MySQL binlog recovery failed"));
        }
        Ok(())
    })
    .await
    .map_err(|_| runtime_error("MySQL binlog recovery timed out"))?
}
