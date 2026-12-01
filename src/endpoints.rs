//! Atomic endpoint publication for standalone processes and the local launcher.
use std::{
    fs::File,
    io::Write,
    net::SocketAddr,
    path::{Path, PathBuf},
};

pub(crate) struct Publication {
    path: PathBuf,
    // Keep the lock inode in place after shutdown: unlinking it permits two owners.
    _lock: File,
}

impl Publication {
    pub(crate) fn new(path: &Path) -> Result<Self, Box<dyn std::error::Error>> {
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent)?;
        }
        let lock = File::options()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path.with_added_extension("lock"))?;
        lock.try_lock().map_err(|error| {
            format!(
                "Endpoint file {} is already in use or cannot be locked: {error}",
                path.display()
            )
        })?;
        // Replace only our own announcement format, never an unrelated file or database.
        match File::open(path) {
            Ok(file) => {
                let previous: serde_json::Value = serde_json::from_reader(file).map_err(|_| {
                    format!(
                        "Refusing to replace a non-endpoint file: {}",
                        path.display()
                    )
                })?;
                if previous["pid"].as_u64().is_none()
                    || !previous["services"].as_object().is_some_and(|services| {
                        services.values().all(|endpoint| endpoint.is_string())
                    })
                {
                    return Err(format!(
                        "Refusing to replace a non-endpoint file: {}",
                        path.display()
                    )
                    .into());
                }
                // A previous process died before removing its announcement.
                std::fs::remove_file(path)?;
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        Ok(Self {
            path: path.into(),
            _lock: lock,
        })
    }

    pub(crate) fn clear(&self) {
        let _ = std::fs::remove_file(&self.path);
    }

    pub(crate) fn write(
        &self,
        value: &serde_json::Value,
    ) -> Result<(), Box<dyn std::error::Error>> {
        write(&self.path, value)
    }
}

/// Bind an automatically chosen port again when this database already has one.
/// The caller holds the database lock and saves the address before advertising readiness.
pub(crate) async fn bind(
    path: &Path,
    mut requested: SocketAddr,
) -> Result<tokio::net::TcpListener, Box<dyn std::error::Error>> {
    match std::fs::read(path) {
        Ok(bytes) => {
            let saved: SocketAddr = serde_json::from_slice(&bytes).map_err(|error| {
                format!(
                    "Invalid saved service address in {}: {error}",
                    path.display()
                )
            })?;
            if saved.port() == 0 {
                return Err(format!(
                    "Invalid zero port in saved service address: {}",
                    path.display()
                )
                .into());
            }
            if requested.port() == 0 {
                requested.set_port(saved.port());
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    tokio::net::TcpListener::bind(requested)
        .await
        .map_err(|error| {
            format!(
                "Cannot bind service address {requested} (saved in {}): {error}",
                path.display()
            )
            .into()
        })
}

pub(crate) fn write(
    path: &Path,
    value: &serde_json::Value,
) -> Result<(), Box<dyn std::error::Error>> {
    let temporary = path.with_added_extension(format!("{}.new", uuid::Uuid::new_v4()));
    let result = (|| {
        let mut file = File::options()
            .create_new(true)
            .write(true)
            .open(&temporary)?;
        serde_json::to_writer(&mut file, value)?;
        file.write_all(b"\n")?;
        file.sync_all()?;
        std::fs::rename(&temporary, path)?;
        #[cfg(unix)]
        File::open(
            path.parent()
                .filter(|path| !path.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new(".")),
        )?
        .sync_all()?;
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(temporary);
    }
    result
}

impl Drop for Publication {
    fn drop(&mut self) {
        self.clear();
    }
}
