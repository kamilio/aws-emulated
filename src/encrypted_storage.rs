//! Native encrypted storage, including AOF rewrites and snapshot files.
use crate::Error;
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

pub(crate) struct Storage {
    pub executable: PathBuf,
    mount: PathBuf,
    cipher: PathBuf,
    password: PathBuf,
    child: Mutex<Option<Child>>,
}

impl Storage {
    pub fn new(root: &Path) -> Self {
        let service = root
            .extension()
            .and_then(|name| name.to_str())
            .unwrap_or("native");
        Self {
            executable: "gocryptfs".into(),
            mount: root.with_extension(format!("{service}-secure")),
            cipher: root.with_extension(format!("{service}-cipher")),
            password: root.with_extension(format!("{service}-key")),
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
            return Err(runtime_error("Encrypted native storage is not mounted"));
        }
        Ok(&self.mount)
    }
    pub fn exists(&self) -> bool {
        self.cipher.join("gocryptfs.conf").exists()
    }

    pub async fn ensure(&self) -> Result<(), Error> {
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
                    "Encrypted native key is missing; refusing to replace it",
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
                command(&self.executable)
                    .args(["-q", "-init", "-passfile"])
                    .arg(&self.password)
                    .arg(&self.cipher)
                    .output(),
            )
            .await
            .map_err(|_| runtime_error("Encrypted native initialization timed out"))?
            .map_err(|error| runtime_error(format!("Cannot run encrypted storage runtime: {error}; install gocryptfs and FUSE (for example, apt install gocryptfs fuse), then use --storage-cryptfs for a custom executable path")))?;
            // Initialization output may include a recovery key; never log it.
            if !output.status.success() {
                return Err(runtime_error(
                    "Encrypted native initialization failed; install gocryptfs and FUSE",
                ));
            }
        }
        let mut process = command(&self.executable)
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
                    "Cannot mount encrypted native storage; check gocryptfs, fusermount and /dev/fuse",
                ));
            }
            if self.mounted() {
                *child = Some(process);
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        stop_child(&mut process).await;
        Err(runtime_error("Encrypted native mount timed out"))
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

fn runtime_error(message: impl std::fmt::Display) -> Error {
    Error::internal(message.to_string())
}
fn private_directory(path: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    fs::create_dir_all(path)?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))
}
fn command(executable: &Path) -> Command {
    let mut command = Command::new(executable);
    command.kill_on_drop(true);
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::process::CommandExt;
        let parent = nix::unistd::getpid();
        unsafe {
            command.as_std_mut().pre_exec(move || {
                nix::sys::prctl::set_pdeathsig(nix::sys::signal::Signal::SIGTERM)
                    .map_err(std::io::Error::from)?;
                if nix::unistd::getppid() != parent {
                    return Err(std::io::Error::from(nix::errno::Errno::ECHILD));
                }
                Ok(())
            });
        }
    }
    command
}
async fn stop_child(child: &mut Child) {
    if child.try_wait().ok().flatten().is_some() {
        return;
    }
    if let Some(pid) = child.id() {
        let _ = nix::sys::signal::kill(
            nix::unistd::Pid::from_raw(pid as i32),
            nix::sys::signal::Signal::SIGTERM,
        );
    }
    if tokio::time::timeout(Duration::from_secs(5), child.wait())
        .await
        .is_err()
    {
        let _ = child.kill().await;
        let _ = child.wait().await;
    }
}
