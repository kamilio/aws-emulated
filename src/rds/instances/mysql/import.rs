//! Restore plain, full Percona XtraBackup directories from local S3 objects.
use super::*;

pub(in crate::rds::instances) struct Import {
    pub(in crate::rds::instances) fields: Value,
    directory: PathBuf,
}

impl Drop for Import {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.directory);
    }
}

impl Import {
    pub(in crate::rds::instances) fn install(&self, directory: &Path) -> Result<(), Error> {
        fs::rename(&self.directory, directory).map_err(runtime_error)
    }
}

pub(in crate::rds::instances) async fn prepare(
    store: &Store,
    runtime: &Databases,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Import, Error> {
    #[cfg(not(feature = "s3"))]
    {
        let _ = (store, runtime, ctx, action, input);
        Err(Error::unsupported("S3 restore requires local S3"))
    }
    #[cfg(feature = "s3")]
    {
        let cluster = action == "RestoreDBClusterFromS3";
        let (engine, kind, key) = if cluster {
            ("aurora-mysql", "cluster", "DBClusterIdentifier")
        } else {
            ("mysql", "db", "DBInstanceIdentifier")
        };
        if required(input, "Engine")? != engine || required(input, "SourceEngine")? != "mysql" {
            return Err(invalid(format!(
                "Restore requires source mysql and target {engine}"
            )));
        }
        if !cluster && required(input, "DBInstanceClass")? == "db.t2.micro" {
            return Err(invalid("Cannot import into db.t2.micro"));
        }
        if input.get("ReplicationSourceIdentifier").is_some()
            || input.get("GlobalClusterIdentifier").is_some()
            || (!cluster && input.get("DBClusterIdentifier").is_some())
        {
            return Err(invalid(
                "S3 restore must create a standalone instance or a new Aurora cluster",
            ));
        }
        required(input, "S3IngestionRoleArn")?;
        required(input, "S3BucketName")?;
        let id = name(input, key)?;
        absent(&*store.lock()?, ctx, kind, &id)?;
        let version = runtime.version_for(engine).await?;
        let source = required(input, "SourceEngineVersion")?;
        if !compatible_version(source, &version, false) || source.split('.').count() < 2 {
            return Err(invalid(format!(
                "Expected an XtraBackup matching local MySQL {version}"
            )));
        }
        let root = if text(input, "StorageEncrypted") == Some("true") {
            runtime.encrypted.path()?
        } else {
            &runtime.root
        };
        let mut fields = input.clone();
        for key in [
            "S3IngestionRoleArn",
            "S3BucketName",
            "S3Prefix",
            "SourceEngine",
            "SourceEngineVersion",
        ] {
            fields.as_object_mut().unwrap().remove(key);
        }
        let import = Import {
            fields,
            directory: root.join(format!("s3-import-{}", uuid::Uuid::new_v4())),
        };
        private_directory(&import.directory).map_err(runtime_error)?;
        prepare_directory(store, ctx, input, &version, &import.directory).await?;
        initialize_admin(&import.directory)?;
        Ok(import)
    }
}

#[cfg(feature = "s3")]
async fn prepare_directory(
    store: &Store,
    ctx: &Context,
    input: &Value,
    version: &str,
    directory: &Path,
) -> Result<(), Error> {
    let directory = fs::canonicalize(directory).map_err(runtime_error)?;
    let data = directory.join("mysql-data");
    let temporary = directory.join("prepare-tmp");
    private_directory(&data).map_err(runtime_error)?;
    private_directory(&temporary).map_err(runtime_error)?;
    {
        let db = store.lock()?;
        let bucket = required(input, "S3BucketName")?;
        let prefix = input["S3Prefix"].as_str().unwrap_or("");
        let objects =
            crate::s3::source_objects(&db, ctx, bucket, prefix, usize::MAX).map_err(|e| match e
                .code
                .as_str()
            {
                "NoSuchBucket" | "AccessDenied" | "PermanentRedirect" => Error::new(
                    "InvalidS3BucketFault",
                    "S3 bucket does not exist or is inaccessible",
                ),
                _ => e,
            })?;
        if objects.is_empty() {
            return Err(invalid("The S3 prefix contains no backup objects"));
        }
        for object in objects {
            let key = required(&object, "Key")?;
            let relative = key.strip_prefix(prefix).unwrap();
            let relative = if !prefix.is_empty() && !prefix.ends_with('/') {
                relative.strip_prefix('/').unwrap_or(relative)
            } else {
                relative
            };
            // S3 folder markers carry no backup bytes.
            if relative.is_empty() && object["Size"] == 0 {
                continue;
            }
            let name = relative.strip_suffix('/').unwrap_or(relative);
            if name.is_empty()
                || name.contains('\\')
                || name.contains(':')
                || name.chars().any(char::is_control)
                || name
                    .split('/')
                    .any(|part| part.is_empty() || part == "." || part == "..")
                || Path::new(name).is_absolute()
            {
                return Err(invalid(format!("Unsafe backup object path: {key}")));
            }
            if matches!(name, "auto.cnf" | "mysqld-auto.cnf" | "binlog.index") {
                continue;
            }
            if (name.ends_with(".cnf") && name != "backup-my.cnf")
                || name.ends_with(".so")
                || name.ends_with(".dll")
                || name.ends_with(".dylib")
            {
                return Err(invalid(
                    "Additional MySQL configuration and plugin files are not supported",
                ));
            }
            if relative.ends_with('/') {
                if object["Size"] != 0 {
                    return Err(invalid("Backup directory markers must be empty"));
                }
                private_directory(&data.join(name)).map_err(runtime_error)?;
                continue;
            }
            if [
                ".gz",
                ".bz2",
                ".xz",
                ".zst",
                ".lz4",
                ".qp",
                ".xbcrypt",
                ".xbstream",
                ".tar",
                ".zip",
                ".delta",
                ".isl",
            ]
            .iter()
            .any(|suffix| name.ends_with(suffix))
                || name == "xtrabackup_keys"
            {
                return Err(invalid(
                    "Only plain, uncompressed, unencrypted full XtraBackup directories without external tablespaces are supported",
                ));
            }
            let path = data.join(name);
            private_directory(path.parent().unwrap()).map_err(runtime_error)?;
            let body = crate::s3::source_object(&db, ctx, bucket, key, None, usize::MAX)?;
            if name == "xtrabackup_tablespaces" {
                let manifest: Value = serde_json::from_slice(&body)
                    .map_err(|_| invalid("Invalid XtraBackup tablespace manifest"))?;
                if manifest["external_tablespaces"] != json!([]) {
                    return Err(invalid("External tablespaces are not supported"));
                }
                continue;
            }
            private_write(&path, &body)?;
        }
    }
    let info = metadata(&data.join("xtrabackup_info"))?;
    let checkpoints = metadata(&data.join("xtrabackup_checkpoints"))?;
    if info.get("tool_name").map(String::as_str) != Some("xtrabackup")
        || !matches!(info.get("partial").map(String::as_str), Some("N"))
        || !matches!(info.get("incremental").map(String::as_str), Some("N"))
        || !matches!(info.get("compressed").map(String::as_str), Some("N"))
        || info.get("encrypted").is_some_and(|value| value != "N")
        || !matches!(
            checkpoints.get("backup_type").map(String::as_str),
            Some("full-backuped" | "full-prepared")
        )
        || checkpoints.get("from_lsn").map(String::as_str) != Some("0")
        || !data.join("ibdata1").is_file()
        || !data.join("mysql.ibd").is_file()
    {
        return Err(invalid(
            "Expected a complete, uncompressed full Percona XtraBackup 8 backup",
        ));
    }
    let server = info
        .get("server_version")
        .ok_or_else(|| invalid("Backup server_version is missing"))?;
    let server = server.split('-').next().unwrap();
    let tool = info
        .get("tool_version")
        .ok_or_else(|| invalid("Backup tool_version is missing"))?;
    let family = version.split('.').take(2).collect::<Vec<_>>().join(".");
    if !matches!(family.as_str(), "8.0" | "8.4")
        || !compatible_version(version, server, false)
        || !tool.starts_with(&format!("{family}."))
    {
        return Err(invalid(
            "The backup server and XtraBackup versions must match the requested MySQL 8 version",
        ));
    }
    // XtraBackup reads backup-my.cnf even with --no-defaults. Rebuild it from
    // scalar engine settings so an uploaded configuration cannot name host paths.
    let settings = metadata(&data.join("backup-my.cnf"))?;
    let mut configuration = String::from("[mysqld]\n");
    for (name, value) in settings {
        if name == "innodb_data_file_path" {
            if value.split(';').any(|file| {
                let Some((name, size)) = file.split_once(':') else {
                    return true;
                };
                !name.starts_with("ibdata")
                    || name.len() == 6
                    || !name[6..].bytes().all(|b| b.is_ascii_digit())
                    || size.is_empty()
                    || !size.bytes().all(|b| b.is_ascii_alphanumeric() || b == b':')
            }) {
                return Err(invalid("External InnoDB data files are not supported"));
            }
        } else if !matches!(
            name.as_str(),
            "innodb_page_size"
                | "innodb_checksum_algorithm"
                | "innodb_log_checksum_algorithm"
                | "innodb_log_files_in_group"
                | "innodb_log_file_size"
                | "innodb_undo_tablespaces"
                | "server_id"
                | "redo_log_version"
        ) {
            continue;
        } else if value.is_empty()
            || !value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_')
        {
            return Err(invalid("Invalid XtraBackup engine setting"));
        }
        configuration.push_str(&format!("{name}={value}\n"));
    }
    private_write(&data.join("backup-my.cnf"), configuration.as_bytes())?;
    let mut prepare = command(Path::new("xtrabackup"));
    prepare
        .args(["--no-defaults", "--prepare"])
        .arg(format!("--target-dir={}", data.display()))
        .arg(format!("--tmpdir={}", temporary.display()))
        .env("TMPDIR", &temporary)
        .env("HOME", &directory)
        .current_dir(&data)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let mut child = prepare.spawn().map_err(|error| runtime_error(format!(
        "Cannot run xtrabackup: {error}; install the matching Percona XtraBackup 8 binary in PATH"
    )))?;
    let status = match tokio::time::timeout(Duration::from_secs(300), child.wait()).await {
        Ok(status) => status.map_err(runtime_error)?,
        Err(_) => {
            child.kill().await.map_err(runtime_error)?;
            child.wait().await.map_err(runtime_error)?;
            return Err(runtime_error("XtraBackup prepare timed out"));
        }
    };
    if !status.success() {
        return Err(invalid("XtraBackup could not prepare the supplied backup"));
    }
    if !data.join("mysql").is_dir() {
        return Err(invalid("Prepared backup lacks the mysql schema"));
    }
    fs::remove_dir_all(temporary).map_err(runtime_error)?;
    Ok(())
}

#[cfg(feature = "s3")]
fn metadata(path: &Path) -> Result<BTreeMap<String, String>, Error> {
    let text = fs::read_to_string(path).map_err(|_| {
        invalid(format!(
            "Missing or invalid XtraBackup metadata: {}",
            path.file_name().unwrap().to_string_lossy()
        ))
    })?;
    let mut fields = BTreeMap::new();
    // Percona can repeat settings such as innodb_log_checksums in backup-my.cnf.
    for line in text.lines().map(str::trim) {
        if line.is_empty() || line.starts_with('#') || line == "[mysqld]" {
            continue;
        }
        let (name, value) = line
            .split_once('=')
            .ok_or_else(|| invalid("Invalid XtraBackup metadata"))?;
        if fields
            .insert(name.trim().to_owned(), value.trim().to_owned())
            .is_some()
            && !path.ends_with("backup-my.cnf")
        {
            return Err(invalid("Duplicate XtraBackup metadata field"));
        }
    }
    Ok(fields)
}
