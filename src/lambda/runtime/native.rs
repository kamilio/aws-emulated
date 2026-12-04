use super::*;
use std::{
    fs,
    io::{Read, Seek, SeekFrom},
    os::unix::fs::DirBuilderExt,
};
use tokio::process::Child;

/// A trusted local handler. Process groups provide cleanup, not a security sandbox.
pub(super) struct Process {
    child: StdMutex<Option<Child>>,
    pid: std::sync::atomic::AtomicI32,
    pub directory: PathBuf,
    virtualized: bool,
    log_start: StdMutex<u64>,
    #[cfg(target_os = "linux")]
    reclaimed: StdMutex<u64>,
}
impl Process {
    pub async fn start(
        root: &Path,
        name: &str,
        config: &Value,
        code: &[u8],
        layers: Vec<Vec<u8>>,
        mut env: BTreeMap<String, String>,
    ) -> Result<Self, Error> {
        let runtime = config["Runtime"].as_str().expect("runtime");
        let python = runtime.starts_with("python");
        let executables = if python {
            vec![runtime.to_owned()]
        } else {
            vec![
                format!(
                    "node{}",
                    runtime.trim_start_matches("nodejs").trim_end_matches(".x")
                ),
                "node".into(),
            ]
        };
        let search = std::env::var_os("PATH").unwrap_or_default();
        let executable = executables
            .iter()
            .flat_map(|name| {
                std::env::split_paths(&search).map(move |directory| directory.join(name))
            })
            .find(|path| path.is_file())
            .ok_or_else(|| {
                Error::internal(format!("Install {runtime} on PATH to invoke this function"))
            })?;
        let executable = std::path::absolute(executable).map_err(io_error)?;
        let version = tokio::time::timeout(
            Duration::from_secs(5),
            Command::new(&executable)
                .arg("--version")
                .kill_on_drop(true)
                .output(),
        )
        .await
        .map_err(|_| Error::internal("Native Lambda version check timed out"))?
        .map_err(|e| {
            Error::internal(format!(
                "Install {runtime} on PATH to invoke this function: {e}"
            ))
        })?;
        let version_text = String::from_utf8_lossy(&version.stdout);
        let expected = if python {
            format!("Python {}.", runtime.trim_start_matches("python"))
        } else {
            format!(
                "v{}.",
                runtime.trim_start_matches("nodejs").trim_end_matches(".x")
            )
        };
        if !version.status.success() || !version_text.trim().starts_with(&expected) {
            return Err(Error::internal(format!(
                "Native Lambda needs {runtime}; {} reports {}",
                executable.display(),
                version_text.trim()
            )));
        }
        let directory = root.join(name);
        fs::DirBuilder::new()
            .mode(0o700)
            .create(&directory)
            .map_err(io_error)?;
        let result = (|| {
            let task = directory.join("task");
            let opt = directory.join("opt");
            let temp = directory.join("tmp");
            for path in [&task, &opt, &temp] {
                fs::create_dir(path).map_err(io_error)?;
            }
            code::extract(code, &task)?;
            for layer in layers {
                code::extract(&layer, &opt)?;
            }
            // Keep the host application's package.json from changing Node's module mode.
            fs::write(directory.join("package.json"), "{\"type\":\"commonjs\"}")
                .map_err(io_error)?;
            let bootstrap = directory.join(if python {
                "bootstrap.py"
            } else {
                "bootstrap.mjs"
            });
            fs::write(
                &bootstrap,
                if python {
                    include_str!("bootstrap.py")
                } else {
                    include_str!("bootstrap.mjs")
                },
            )
            .map_err(io_error)?;
            // Inherit only the search path. Host credentials, startup hooks and proxy
            // settings must not leak into a function's environment.
            let path =
                std::env::var("PATH").unwrap_or_else(|_| "/usr/local/bin:/usr/bin:/bin".into());
            env.entry("PATH".into())
                .or_insert_with(|| format!("{}:{path}", opt.join("bin").display()));
            env.insert("HOME".into(), temp.display().to_string());
            env.insert("TMPDIR".into(), temp.display().to_string());
            env.insert("TMP".into(), temp.display().to_string());
            env.insert("TEMP".into(), temp.display().to_string());
            env.insert("LAMBDA_TASK_ROOT".into(), task.display().to_string());
            env.insert("LAMBDA_RUNTIME_DIR".into(), directory.display().to_string());
            env.insert(
                "_HANDLER".into(),
                config["Handler"].as_str().expect("handler").into(),
            );
            let (key, paths) = if python {
                (
                    "PYTHONPATH",
                    format!(
                        "{}:{}",
                        opt.join("python").display(),
                        opt.join(format!("python/lib/{runtime}/site-packages"))
                            .display()
                    ),
                )
            } else {
                let major = runtime.trim_start_matches("nodejs").trim_end_matches(".x");
                (
                    "NODE_PATH",
                    format!(
                        "{}:{}",
                        opt.join(format!("nodejs/node{major}/node_modules"))
                            .display(),
                        opt.join("nodejs/node_modules").display()
                    ),
                )
            };
            let extra = env.get(key).map(|v| format!(":{v}")).unwrap_or_default();
            env.insert(key.into(), format!("{paths}{extra}"));
            let mut command = Command::new(&executable);
            command.env_clear().envs(env).current_dir(&task);
            if python {
                command.arg("-u");
            }
            command.arg(bootstrap);
            Self::spawn(&mut command, &directory, false)
        })();
        if result.is_err() {
            let _ = fs::remove_dir_all(&directory);
        }
        result
    }
    pub(super) fn spawn(
        command: &mut Command,
        directory: &Path,
        virtualized: bool,
    ) -> Result<Self, Error> {
        use std::os::unix::fs::OpenOptionsExt;
        let log = fs::OpenOptions::new()
            .create_new(true)
            .append(true)
            .mode(0o600)
            .open(directory.join("output.log"))
            .map_err(io_error)?;
        command
            .kill_on_drop(true)
            .stdin(Stdio::null())
            .stdout(log.try_clone().map_err(io_error)?)
            .stderr(log)
            .process_group(0);
        #[cfg(target_os = "linux")]
        {
            let parent = nix::unistd::getpid();
            unsafe {
                command.pre_exec(move || {
                    nix::sys::prctl::set_pdeathsig(nix::sys::signal::Signal::SIGTERM)
                        .map_err(std::io::Error::from)?;
                    if nix::unistd::getppid() != parent {
                        return Err(std::io::Error::from(nix::errno::Errno::ECHILD));
                    }
                    Ok(())
                });
            }
        }
        let child = command.spawn().map_err(io_error)?;
        let pid = child.id().expect("child pid") as i32;
        Ok(Self {
            child: StdMutex::new(Some(child)),
            pid: std::sync::atomic::AtomicI32::new(pid),
            directory: directory.to_owned(),
            virtualized,
            log_start: StdMutex::new(0),
            #[cfg(target_os = "linux")]
            reclaimed: StdMutex::new(0),
        })
    }
    pub fn alive(&self) -> Result<bool, Error> {
        let mut child = self.child.lock().expect("native child");
        let Some(child) = child.as_mut() else {
            return Ok(false);
        };
        Ok(child.try_wait().map_err(io_error)?.is_none())
    }
    fn kill_group(&self) {
        let pid = self.pid.swap(0, std::sync::atomic::Ordering::Relaxed);
        if pid != 0 {
            let _ = nix::sys::signal::killpg(
                nix::unistd::Pid::from_raw(pid),
                nix::sys::signal::Signal::SIGKILL,
            );
        }
    }
    pub async fn stop(&self) {
        self.kill_group();
        let child = self.child.lock().expect("native child").take();
        if let Some(mut child) = child {
            let _ = child.kill().await;
            let _ = child.wait().await;
        }
        if self.virtualized {
            // Retain only the log and measurements if delivery is awaiting recovery.
            let _ = fs::remove_dir_all(self.directory.join("image"));
            for file in ["tmp.ext4", "initramfs.cpio"] {
                let _ = fs::remove_file(self.directory.join(file));
            }
        }
    }
    pub fn begin_logs(&self) {
        *self.log_start.lock().expect("log offset") =
            fs::metadata(self.directory.join("output.log"))
                .map(|v| v.len())
                .unwrap_or(0);
    }
    pub fn logs(&self, cold: bool) -> Vec<u8> {
        let result = (|| -> std::io::Result<Vec<u8>> {
            let mut file = fs::File::open(self.directory.join("output.log"))?;
            let end = file.metadata()?.len();
            let begin = if cold {
                0
            } else {
                *self.log_start.lock().expect("log offset")
            };
            file.seek(SeekFrom::Start(begin.max(end.saturating_sub(4096))))?;
            let mut bytes = Vec::new();
            file.take(4096).read_to_end(&mut bytes)?;
            Ok(bytes)
        })();
        result.unwrap_or_default()
    }
    // Called only after capturing this invocation's tail. Keep logical offsets
    // stable for the append-only writer and the persisted delivery checkpoint.
    #[cfg(target_os = "linux")]
    pub fn reclaim_logs(&self, checkpoint: u64) -> Result<(), Error> {
        use nix::fcntl::{FallocateFlags, fallocate};
        let mut reclaimed = self.reclaimed.lock().expect("reclaimed log offset");
        let end = checkpoint.saturating_sub(4096) & !4095;
        if end.saturating_sub(*reclaimed) < 1024 * 1024 {
            return Ok(());
        }
        let file = fs::OpenOptions::new()
            .write(true)
            .open(self.directory.join("output.log"))
            .map_err(io_error)?;
        let end = end.min(
            file.metadata()
                .map_err(io_error)?
                .len()
                .saturating_sub(4096)
                & !4095,
        );
        if end.saturating_sub(*reclaimed) < 1024 * 1024 {
            return Ok(());
        }
        fallocate(
            &file,
            FallocateFlags::FALLOC_FL_PUNCH_HOLE | FallocateFlags::FALLOC_FL_KEEP_SIZE,
            *reclaimed as i64,
            (end - *reclaimed) as i64,
        )
        .map_err(|error| io_error(error.into()))?;
        *reclaimed = end;
        Ok(())
    }
    fn vm_metrics(&self) -> Option<(u64, u64, u64)> {
        if !self.virtualized {
            return None;
        }
        let mut file = fs::File::open(self.directory.join("metrics.log")).ok()?;
        let size = file.metadata().ok()?.len();
        file.seek(SeekFrom::Start(size.saturating_sub(4096))).ok()?;
        let mut text = String::new();
        file.take(4096).read_to_string(&mut text).ok()?;
        let mut end = size.saturating_sub(4096) + text.len() as u64;
        for line in text.split_inclusive('\n').rev() {
            end -= line.len() as u64;
            if !line.ends_with('\n') {
                continue;
            }
            let mut fields = line.split_whitespace();
            if let (Some(peak), Some(killed), None) = (fields.next(), fields.next(), fields.next())
                && let (Ok(peak), Ok(killed)) = (peak.parse(), killed.parse())
            {
                return Some((peak, killed, end));
            }
        }
        None
    }

    pub fn oom_killed(&self) -> bool {
        self.vm_metrics().is_some_and(|(_, killed, _)| killed > 0)
    }
    pub async fn memory_used(&self) -> Option<u64> {
        if self.virtualized {
            // Wait for a report sampled after this invocation. memory.peak retains
            // even short allocations; a prior report could otherwise undercount.
            let path = self.directory.join("metrics.log");
            let before = fs::metadata(&path).ok()?.len();
            let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
            loop {
                let alive = self.alive().ok()?;
                if let Some((bytes, _, position)) = self.vm_metrics()
                    && (!alive || position >= before)
                {
                    return Some(bytes.div_ceil(1024 * 1024));
                }
                if !alive || tokio::time::Instant::now() >= deadline {
                    return None;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
        let status = fs::read_to_string(format!(
            "/proc/{}/status",
            self.pid.load(std::sync::atomic::Ordering::Relaxed)
        ))
        .ok()?;
        let kb = status
            .lines()
            .find_map(|line| line.strip_prefix("VmHWM:"))?
            .split_whitespace()
            .next()?
            .parse::<u64>()
            .ok()?;
        Some(kb.div_ceil(1024))
    }
}
impl Drop for Process {
    fn drop(&mut self) {
        self.kill_group();
    }
}
fn io_error(error: std::io::Error) -> Error {
    Error::internal(format!("Native Lambda: {error}"))
}

pub(super) fn prepare(database: &Path) -> Result<PathBuf, Box<dyn std::error::Error>> {
    let root = database.with_extension("lambda");
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&root)?;
    Ok(fs::canonicalize(root)?)
}
