//! MySQL Clone provides native, transactionally consistent snapshot data.
use super::*;

fn manifest(
    root: &Path,
    directory: &Path,
    files: &mut BTreeMap<String, String>,
) -> Result<(), Error> {
    use sha2::{Digest, Sha256};
    use std::io::Read;
    for entry in fs::read_dir(directory).map_err(runtime_error)? {
        let entry = entry.map_err(runtime_error)?;
        let path = entry.path();
        if path == root.join(".aws-emulated-manifest.json") {
            continue;
        }
        let kind = entry.file_type().map_err(runtime_error)?;
        if kind.is_dir() {
            manifest(root, &path, files)?;
        } else if kind.is_file() {
            let mut source = fs::File::open(&path).map_err(runtime_error)?;
            let mut digest = Sha256::new();
            let mut buffer = [0; 65536];
            loop {
                let count = source.read(&mut buffer).map_err(runtime_error)?;
                if count == 0 {
                    break;
                }
                digest.update(&buffer[..count]);
            }
            files.insert(
                path.strip_prefix(root)
                    .map_err(runtime_error)?
                    .to_string_lossy()
                    .into_owned(),
                format!("{:x}", digest.finalize()),
            );
        } else {
            return Err(runtime_error("MySQL backup contains a non-regular file"));
        }
    }
    Ok(())
}

pub(in crate::rds::instances) fn verify(archive: &Path) -> Result<(), Error> {
    if !archive.join("mysql").is_dir()
        || !archive.join("ibdata1").is_file()
        || !archive.join(".aws-emulated-client.cnf").is_file()
    {
        return Err(runtime_error("Native MySQL backup is incomplete"));
    }
    let expected: BTreeMap<String, String> = serde_json::from_slice(
        &fs::read(archive.join(".aws-emulated-manifest.json")).map_err(runtime_error)?,
    )
    .map_err(runtime_error)?;
    let mut actual = BTreeMap::new();
    manifest(archive, archive, &mut actual)?;
    if actual != expected {
        return Err(runtime_error(
            "Native MySQL backup checksum verification failed",
        ));
    }
    Ok(())
}
pub(in crate::rds::instances) async fn capture(
    runtime: &Databases,
    source: &Value,
    directory: &Path,
) -> Result<(), Error> {
    let archive = directory.join("backup");
    if archive.exists() {
        return verify(&archive);
    }
    private_directory(directory).map_err(runtime_error)?;
    let staging = directory.join("backup.partial");
    if staging.exists() {
        fs::remove_dir_all(&staging).map_err(runtime_error)?;
    }
    let source = runtime.directory(source)?;
    if sql(runtime,&source,"SELECT COUNT(*) FROM information_schema.plugins WHERE plugin_name='clone' AND plugin_status='ACTIVE'").await?.trim() != "1" {
        sql(runtime,&source,"INSTALL PLUGIN clone SONAME 'mysql_clone.so'").await.map_err(|mut error| {
            error.message.push_str("; native MySQL snapshots and replicas require the matching MySQL Clone plugin (mysql_clone.so); install it manually with your MySQL server package");
            error
        })?;
    }
    sql(
        runtime,
        &source,
        &format!(
            "CLONE LOCAL DATA DIRECTORY = {}",
            literal(&staging.to_string_lossy())
        ),
    )
    .await?;
    private_write(
        &staging.join(".aws-emulated-client.cnf"),
        &fs::read(source.join("mysql-client.cnf")).map_err(runtime_error)?,
    )?;
    let hash = staging.clone();
    tokio::task::spawn_blocking(move || {
        let mut files = BTreeMap::new();
        manifest(&hash, &hash, &mut files)?;
        private_write(
            &hash.join(".aws-emulated-manifest.json"),
            &serde_json::to_vec(&files).map_err(runtime_error)?,
        )
    })
    .await
    .map_err(runtime_error)??;
    fs::rename(&staging, &archive).map_err(runtime_error)?;
    fs::File::open(directory)
        .and_then(|f| f.sync_all())
        .map_err(runtime_error)?;
    Ok(())
}

pub(in crate::rds::instances) async fn restore(
    runtime: &Databases,
    document: &Value,
    archive: &Path,
) -> Result<(), Error> {
    let directory = runtime.directory(document)?;
    let data = directory.join("mysql-data");
    if data.exists() {
        return Ok(());
    }
    private_directory(&directory).map_err(runtime_error)?;
    let staging = directory.join("restore.partial");
    let source = archive.to_owned();
    let target = staging.clone();
    tokio::task::spawn_blocking(move || {
        if target.exists() {
            fs::remove_dir_all(&target).map_err(runtime_error)?;
        }
        verify(&source)?;
        snapshots::copy_backup(&source, &target)?;
        verify(&target)
    })
    .await
    .map_err(runtime_error)??;
    // A restored instance has its own UUID and replication topology.
    if staging.join("auto.cnf").exists() {
        fs::remove_file(staging.join("auto.cnf")).map_err(runtime_error)?;
    }
    private_write(
        &directory.join("mysql-client.cnf"),
        &fs::read(staging.join(".aws-emulated-client.cnf")).map_err(runtime_error)?,
    )?;
    fs::rename(staging, &data).map_err(runtime_error)?;
    fs::File::open(&directory)
        .and_then(|f| f.sync_all())
        .map_err(runtime_error)?;
    Ok(())
}

pub(super) async fn seed(runtime: &Databases, document: &Value) -> Result<(), Error> {
    let Some(id) = document["Local"]["RestoreSnapshotId"].as_str() else {
        return Ok(());
    };
    let directory = runtime.directory(document)?;
    if directory.join("mysql-data").exists() {
        return Ok(());
    }
    if document["Local"]["Initialized"] == true {
        return Err(runtime_error(
            "Initialized MySQL data is missing; refusing to replay the snapshot",
        ));
    }
    let archive = runtime.directory(&json!({"Local":{"Id":id},"StorageEncrypted":document["Local"]["RestoreSnapshotEncrypted"]}))?.join("backup");
    restore(runtime, document, &archive).await
}
