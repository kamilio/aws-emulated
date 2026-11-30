//! Atomic endpoint publication for standalone processes and the local launcher.
use std::{
    fs::File,
    io::Write,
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
        // A previous process may have died before removing its announcement.
        match std::fs::remove_file(path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        Ok(Self {
            path: path.into(),
            _lock: lock,
        })
    }

    pub(crate) fn write(
        &self,
        value: &serde_json::Value,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let temporary = self
            .path
            .with_added_extension(format!("{}.new", uuid::Uuid::new_v4()));
        let result = (|| {
            let mut file = File::options()
                .create_new(true)
                .write(true)
                .open(&temporary)?;
            serde_json::to_writer(&mut file, value)?;
            file.write_all(b"\n")?;
            file.sync_all()?;
            std::fs::rename(&temporary, &self.path)?;
            Ok(())
        })();
        if result.is_err() {
            let _ = std::fs::remove_file(temporary);
        }
        result
    }
}

impl Drop for Publication {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}
