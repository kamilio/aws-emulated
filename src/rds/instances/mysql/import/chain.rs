use super::*;

pub(super) fn order(layers: Vec<PathBuf>, version: &str) -> Result<Vec<PathBuf>, Error> {
    let family = version.split('.').take(2).collect::<Vec<_>>().join(".");
    let mut release = None;
    let mut backups = BTreeMap::new();
    let multiple = layers.len() > 1;
    for path in layers {
        let info = metadata(&path.join("xtrabackup_info"))?;
        let checkpoints = metadata(&path.join("xtrabackup_checkpoints"))?;
        if info.get("tool_name").map(String::as_str) != Some("xtrabackup")
            || info.get("partial").map(String::as_str) != Some("N")
            || !matches!(
                info.get("compressed").map(String::as_str),
                Some("N" | "compressed" | "Y")
            )
            || info.get("encrypted").is_some_and(|value| value != "N")
        {
            return Err(invalid(
                "Expected complete, unencrypted Percona XtraBackup backups",
            ));
        }
        let server = info
            .get("server_version")
            .ok_or_else(|| invalid("Backup server_version is missing"))?;
        let tool = info
            .get("tool_version")
            .ok_or_else(|| invalid("Backup tool_version is missing"))?;
        if !matches!(family.as_str(), "8.0" | "8.4")
            || !compatible_version(version, server.split('-').next().unwrap(), false)
            || !tool.starts_with(&format!("{family}."))
            || release.as_ref().is_some_and(|release| release != tool)
        {
            return Err(invalid(
                "Backups must use the same XtraBackup release and match the requested MySQL 8 version",
            ));
        }
        release = Some(tool.clone());
        let lsn = |name: &str| {
            checkpoints
                .get(name)
                .and_then(|value| value.parse::<u64>().ok())
                .ok_or_else(|| invalid(format!("Missing or invalid backup {name}")))
        };
        let from = lsn("from_lsn")?;
        let to = lsn("to_lsn")?;
        let last = lsn("last_lsn")?;
        if from > to || to == 0 || last < to {
            return Err(invalid("Invalid backup LSN range"));
        }
        let kind = checkpoints.get("backup_type").map(String::as_str);
        let full = matches!(kind, Some("full-backuped" | "full-prepared"));
        if (full && (from != 0 || info.get("incremental").map(String::as_str) != Some("N")))
            || (!full
                && (kind != Some("incremental")
                    || from == 0
                    || info.get("incremental").map(String::as_str) != Some("Y")))
        {
            return Err(invalid("Invalid full or incremental XtraBackup metadata"));
        }
        if full && (!path.join("ibdata1").is_file() || !path.join("mysql.ibd").is_file()) {
            return Err(invalid("The full backup lacks required MySQL data files"));
        }
        if multiple && kind == Some("full-prepared") {
            return Err(invalid("A prepared full backup cannot accept incrementals"));
        }
        // Redo can advance while the checkpoint stays fixed. Order those
        // layers by last_lsn, independent of S3 key order.
        if backups.insert((from, to, last), path).is_some() {
            return Err(invalid("Duplicate XtraBackup LSN range"));
        }
    }
    let mut next = 0;
    let mut previous_last = 0;
    for &(from, to, last) in backups.keys() {
        if from != next || last < previous_last {
            return Err(invalid(
                "XtraBackup LSN ranges must be contiguous without gaps, overlaps, or branches",
            ));
        }
        next = to;
        previous_last = last;
    }
    Ok(backups.into_values().collect())
}
