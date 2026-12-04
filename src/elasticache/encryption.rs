//! Native encrypted storage, including AOF rewrites and snapshot files.
use super::{runtime::*, *};
use std::{
    fs,
    io::Write,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::{
    process::{Child, Command},
    sync::Mutex,
};

pub(super) struct Storage {
    pub executable: PathBuf,
    mount: PathBuf,
    cipher: PathBuf,
    password: PathBuf,
    child: Mutex<Option<Child>>,
}

impl Storage {
    pub fn new(root: &Path) -> Self {
        Self {
            executable: "gocryptfs".into(),
            mount: root.with_extension("elasticache-secure"),
            cipher: root.with_extension("elasticache-cipher"),
            password: root.with_extension("elasticache-key"),
            child: Mutex::new(None),
        }
    }
    fn mounted(&self) -> bool {
        fs::metadata(&self.mount)
            .ok()
            .zip(fs::metadata(self.mount.parent().expect("parent")).ok())
            .is_some_and(|(mount, parent)| mount.dev() != parent.dev())
    }
    pub fn path(&self) -> Result<&Path, Error> {
        if !self.mounted() {
            return Err(runtime_error("Encrypted cache storage is not mounted"));
        }
        Ok(&self.mount)
    }
    pub fn exists(&self) -> bool {
        self.cipher.exists()
    }

    pub async fn ensure(&self, caches: &Caches) -> Result<(), Error> {
        let mut child = self.child.lock().await;
        if let Some(process) = child.as_mut() {
            if process.try_wait().map_err(runtime_error)?.is_none() && self.mounted() {
                return Ok(());
            }
            stop_child(process).await;
            *child = None;
        }
        // A killed owner leaves a disconnected FUSE mount. Detach it before
        // recovery; never write plaintext into the underlying mount directory.
        if self.mount.exists()
            || fs::symlink_metadata(&self.mount).is_err_and(|e| e.raw_os_error() == Some(107))
        {
            let _ = Command::new("fusermount")
                .args(["-uz"])
                .arg(&self.mount)
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .await;
        }
        private_directory(&self.cipher).map_err(runtime_error)?;
        private_directory(&self.mount).map_err(runtime_error)?;
        let initialized = self.cipher.join("gocryptfs.conf").exists();
        if !self.password.exists() {
            if initialized {
                return Err(runtime_error(
                    "Encrypted cache key is missing; refusing to replace it",
                ));
            }
            let mut file = fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&self.password)
                .map_err(runtime_error)?;
            writeln!(
                file,
                "{}{}",
                uuid::Uuid::new_v4().simple(),
                uuid::Uuid::new_v4().simple()
            )
            .map_err(runtime_error)?;
            file.sync_all().map_err(runtime_error)?;
        }
        if !initialized {
            let output = tokio::time::timeout(
                Duration::from_secs(30),
                caches
                    .child_command(&self.executable)
                    .args(["-q", "-init", "-passfile"])
                    .arg(&self.password)
                    .arg(&self.cipher)
                    .output(),
            )
            .await
            .map_err(|_| runtime_error("Encrypted cache initialization timed out"))?
            .map_err(runtime_error)?;
            // Initialization output may include a recovery key; never log it.
            if !output.status.success() {
                return Err(runtime_error(
                    "Encrypted cache initialization failed; install gocryptfs and FUSE",
                ));
            }
        }
        let mut process = caches
            .child_command(&self.executable)
            .args(["-q", "-fg", "-nosyslog", "-passfile"])
            .arg(&self.password)
            .arg(&self.cipher)
            .arg(&self.mount)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .map_err(runtime_error)?;
        for _ in 0..100 {
            if process.try_wait().map_err(runtime_error)?.is_some() {
                return Err(runtime_error(
                    "Cannot mount encrypted cache storage; check gocryptfs, fusermount and /dev/fuse",
                ));
            }
            if self.mounted() {
                *child = Some(process);
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        stop_child(&mut process).await;
        Err(runtime_error("Encrypted cache mount timed out"))
    }
    pub async fn stop(&self) {
        let mut child = self.child.lock().await;
        if let Some(mut process) = child.take() {
            let _ = Command::new("fusermount")
                .arg("-u")
                .arg(&self.mount)
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .await;
            stop_child(&mut process).await;
        }
    }
}
