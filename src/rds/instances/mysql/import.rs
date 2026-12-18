//! Restore plain Percona XtraBackup directories and incremental chains from local S3 objects.
use super::*;
#[cfg(feature = "s3")]
mod chain;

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
    private_directory(&temporary).map_err(runtime_error)?;
    let mut layers = BTreeMap::new();
    let mut partners = Vec::new();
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
        let files = objects
            .iter()
            .map(|object| {
                let key = required(object, "Key")?;
                let relative = key.strip_prefix(prefix).unwrap();
                let relative = if !prefix.is_empty() && !prefix.ends_with('/') {
                    relative.strip_prefix('/').unwrap_or(relative)
                } else {
                    relative
                };
                Ok((key, relative, object["Size"] == 0))
            })
            .collect::<Result<Vec<_>, Error>>()?;
        // Directory names carry no ordering information. Give each checkpoint
        // its own work directory, even when increments live under the base.
        for &(_, relative, _) in &files {
            let path = Path::new(relative);
            if path.ends_with("xtrabackup_checkpoints") && !relative.ends_with('/') {
                let root = path.parent().unwrap();
                layers.insert(root.to_owned(), temporary.join(layers.len().to_string()));
            }
        }
        if layers.is_empty() {
            return Err(invalid("The S3 prefix contains no XtraBackup checkpoints"));
        }
        for (key, relative, empty) in files {
            // S3 folder markers carry no backup bytes.
            if relative.is_empty() && empty {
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
            let path = Path::new(name);
            let Some((root, layer)) = path.ancestors().find_map(|dir| layers.get_key_value(dir))
            else {
                if relative.ends_with('/') && empty {
                    continue;
                }
                return Err(invalid("Backup files outside a checkpoint directory"));
            };
            let name = path.strip_prefix(root).unwrap().to_str().unwrap();
            if name.is_empty() && relative.ends_with('/') && empty {
                continue;
            }
            if name.is_empty() || name.ends_with("/xtrabackup_info") {
                return Err(invalid("Incomplete XtraBackup directory"));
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
                if !empty {
                    return Err(invalid("Backup directory markers must be empty"));
                }
                private_directory(&layer.join(name)).map_err(runtime_error)?;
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
                ".isl",
            ]
            .iter()
            .any(|suffix| name.ends_with(suffix))
                || name == "xtrabackup_keys"
            {
                return Err(invalid(
                    "Only plain, uncompressed, unencrypted XtraBackup directories without external tablespaces are supported",
                ));
            }
            let path = layer.join(name);
            // XtraBackup can skip a missing delta during prepare. Require both
            // the changed pages and their tablespace metadata before merging.
            match path.extension().and_then(|e| e.to_str()) {
                Some("meta") => partners.push(path.with_extension("delta")),
                Some("delta") => partners.push(path.with_extension("meta")),
                _ => {}
            }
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
    if partners.iter().any(|path| !path.is_file()) {
        return Err(invalid("Missing XtraBackup delta or metadata file"));
    }
    let ordered = chain::order(layers.into_values().collect(), version)?;
    for layer in &ordered {
        configure(layer)?;
    }
    fs::rename(&ordered[0], &data).map_err(runtime_error)?;
    for (index, layer) in ordered.iter().enumerate() {
        let incremental = (index != 0).then_some(layer.as_path());
        apply(&data, &temporary, incremental, index + 1 < ordered.len()).await?;
    }
    if !data.join("mysql").is_dir() {
        return Err(invalid("Prepared backup lacks the mysql schema"));
    }
    fs::remove_dir_all(temporary).map_err(runtime_error)?;
    Ok(())
}

#[cfg(feature = "s3")]
fn configure(data: &Path) -> Result<(), Error> {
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
    Ok(())
}

#[cfg(feature = "s3")]
async fn apply(
    data: &Path,
    temporary: &Path,
    incremental: Option<&Path>,
    more: bool,
) -> Result<(), Error> {
    let mut prepare = command(Path::new("xtrabackup"));
    prepare
        .args(["--no-defaults", "--prepare"])
        .arg(format!("--target-dir={}", data.display()))
        .arg(format!("--tmpdir={}", temporary.display()))
        .env("TMPDIR", temporary)
        .env("HOME", temporary)
        .current_dir(data)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    // Undo must wait until the last increment has been applied.
    if more {
        prepare.arg("--apply-log-only");
    }
    if let Some(delta) = incremental {
        prepare.arg(format!("--incremental-dir={}", delta.display()));
    }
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
