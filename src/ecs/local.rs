//! Trusted local development: image names select installed programs, not containers.
//! No filesystem, network or resource isolation is claimed by this runtime.
use super::*;
use nix::{
    sys::signal::{Signal, killpg},
    unistd::{Pid, getpgid, getsid},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    os::unix::{
        fs::{DirBuilderExt, OpenOptionsExt},
        process::ExitStatusExt,
    },
    path::{Path, PathBuf},
    process::Stdio,
    time::{Duration, Instant},
};
use tokio::{
    process::{Child, Command},
    sync::Mutex,
};

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Image {
    entry_point: Vec<String>,
    working_directory: PathBuf,
}
impl Image {
    fn entry_point<'a>(&self, container: &'a Value) -> Result<Option<&'a [Value]>, Error> {
        let Some(entry) = container.get("entryPoint").filter(|value| !value.is_null()) else {
            return Ok(None);
        };
        let entry = entry.as_array().ok_or_else(|| invalid("Local ECS entryPoint must be an array of strings"))?;
        if entry.is_empty() { return Ok(None); }
        if entry.iter().any(|value| !value.is_string()) {
            return Err(invalid("Local ECS entryPoint must be an array of strings"));
        }
        let executable = entry[0].as_str().unwrap();
        let installed = Path::new(&self.entry_point[0]);
        if executable != self.entry_point[0] && installed.file_name().and_then(|name| name.to_str()) != Some(executable) {
            return Err(Error::unsupported("Local ECS entryPoint must use the manifest's installed executable or its basename"));
        }
        Ok(Some(entry))
    }
}
pub(super) struct Local {
    images: BTreeMap<String, Image>,
    root: PathBuf,
    running: Mutex<BTreeMap<String, Process>>,
}
struct Process {
    child: Child,
    pid: u32,
    stopping: Option<Instant>,
}
impl Drop for Process {
    fn drop(&mut self) {
        kill_session(self.pid);
    }
}
fn kill_session(session: u32) {
    // Workers can create their own process groups (supervisors and browsers do).
    // Each task has a separate session, so these groups still belong to it even
    // after its entrypoint exits and the children are reparented.
    let mut groups = BTreeSet::from([session as i32]);
    if let Ok(entries) = fs::read_dir("/proc") {
        for entry in entries.flatten() {
            let Some(pid) = entry
                .file_name()
                .to_str()
                .and_then(|v| v.parse::<i32>().ok())
            else {
                continue;
            };
            let pid = Pid::from_raw(pid);
            if getsid(Some(pid)).ok() == Some(Pid::from_raw(session as i32)) {
                if let Ok(group) = getpgid(Some(pid)) {
                    groups.insert(group.as_raw());
                }
            }
        }
    }
    for group in groups {
        let _ = killpg(Pid::from_raw(group), Signal::SIGKILL);
    }
}
fn io(error: std::io::Error) -> Error {
    Error::internal(format!("Local ECS: {error}"))
}
fn start_time(pid: u32) -> Option<String> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    stat.rsplit_once(") ")?
        .1
        .split_whitespace()
        .nth(19)
        .map(str::to_owned)
}
impl Local {
    pub(super) fn new(database: &Path, manifest: &Path) -> Result<Self, Error> {
        if !cfg!(target_os = "linux") {
            return Err(Error::unsupported("Local ECS requires Linux"));
        }
        let images: BTreeMap<String, Image> =
            serde_json::from_slice(&fs::read(manifest).map_err(io)?)?;
        for image in images.values() {
            if image.entry_point.is_empty()
                || !Path::new(&image.entry_point[0]).is_absolute()
                || !image.working_directory.is_absolute()
                || !image.working_directory.is_dir()
            {
                return Err(invalid(
                    "Local ECS images require an absolute entryPoint executable and existing absolute workingDirectory",
                ));
            }
        }
        let root = fs::canonicalize(database)
            .map_err(io)?
            .with_added_extension("ecs-local");
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&root)
            .map_err(io)?;
        Ok(Self {
            images,
            root,
            running: Mutex::new(BTreeMap::new()),
        })
    }
    pub(super) fn validate(&self, definition: &Value) -> Result<(), Error> {
        let containers = definition["containerDefinitions"]
            .as_array()
            .expect("validated containers");
        if containers.len() != 1 || containers[0]["essential"] == false {
            return Err(Error::unsupported(
                "Local ECS requires one essential container",
            ));
        }
        let c = &containers[0];
        let image = self.images.get(required(c, "image")?).ok_or_else(|| invalid(
            "ECS image is not registered in the local runtime manifest",
        ))?;
        image.entry_point(c)?;
        if let Some(directory) = c.get("workingDirectory").filter(|v| !v.is_null()) {
            let directory = Path::new(directory.as_str().ok_or_else(|| {
                invalid("Local ECS workingDirectory must be an existing absolute directory")
            })?);
            if !directory.is_absolute() || !directory.is_dir() {
                return Err(invalid(
                    "Local ECS workingDirectory must be an existing absolute directory",
                ));
            }
        }
        for key in [
            "user",
            "healthCheck",
            "restartPolicy",
            "dependsOn",
            "secrets",
            "environmentFiles",
            "mountPoints",
            "volumesFrom",
            "portMappings",
        ] {
            if c.get(key)
                .is_some_and(|v| !v.is_null() && !v.as_array().is_some_and(Vec::is_empty))
            {
                return Err(Error::unsupported(&format!(
                    "Local ECS {key}; use the installed program and host paths"
                )));
            }
        }
        if c["readonlyRootFilesystem"] == true {
            return Err(Error::unsupported(
                "Local ECS filesystem isolation; use shared host paths",
            ));
        }
        Ok(())
    }
    pub(super) async fn tick(&self, tasks: &runtime::Tasks) -> Result<(), Error> {
        services::reconcile(tasks).await?;
        definitions::purge(&*tasks.store.lock()?)?;
        let mut running = self.running.lock().await;
        let rows = {
            let db = tasks.store.lock()?;
            let mut statement = db.prepare("SELECT document,internal FROM ecs_tasks WHERE json_extract(internal,'$.cleaned')=0 ORDER BY arn")?;
            statement
                .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
                .collect::<Result<Vec<_>, _>>()?
        };
        for (document, internal) in rows {
            let mut task: Value = serde_json::from_str(&document)?;
            let mut internal: Value = serde_json::from_str(&internal)?;
            let arn = required(&task, "taskArn")?.to_owned();
            let id = arn.rsplit('/').next().expect("task id");
            let directory = self.root.join(id);
            let container = internal["definition"]["containerDefinitions"][0].clone();
            let mut exit = internal["localExit"].as_i64().map(|v| v as i32);
            let mut failed = internal["localFailure"].as_str().map(str::to_owned);
            if exit.is_none() && failed.is_none() && !running.contains_key(&arn) {
                if internal["localStarted"] == true {
                    // Never replay accepted work after an emulator restart.
                    if let (Some(pid), Some(saved)) = (
                        internal["localPid"].as_u64(),
                        internal["localStartTime"].as_str(),
                    ) {
                        // A session retains its ID while children remain, even
                        // if the old entrypoint has already been reaped.
                        if start_time(pid as u32).as_deref() == Some(saved)
                            || !Path::new(&format!("/proc/{pid}")).exists()
                        {
                            kill_session(pid as u32);
                        }
                    }
                    failed = Some("Local ECS runtime restarted; task was interrupted".to_owned());
                } else if task["desiredStatus"] != "STOPPED" {
                    internal["localStarted"] = json!(true);
                    tasks.store.lock()?.execute(
                        "UPDATE ecs_tasks SET internal=json_set(internal,'$.localStarted',json('true')) WHERE arn=?1",
                        params![arn],
                    )?;
                    match self.spawn(&task, &internal, &directory) {
                        Ok(process) => {
                            internal["localPid"] = json!(process.pid);
                            internal["localStartTime"] = json!(start_time(process.pid));
                            tasks.store.lock()?.execute(
                                "UPDATE ecs_tasks SET internal=json_set(internal,'$.localPid',?1,'$.localStartTime',?2) WHERE arn=?3",
                                params![process.pid, internal["localStartTime"].as_str(), arn],
                            )?;
                            task["lastStatus"] = json!("RUNNING");
                            task["startedAt"] = json!(now());
                            task["containers"][0]["lastStatus"] = json!("RUNNING");
                            running.insert(arn.clone(), process);
                        }
                        Err(error) => failed = Some(error.message),
                    }
                }
            }
            if let Some(process) = running.get_mut(&arn) {
                if task["desiredStatus"] == "STOPPED" && process.stopping.is_none() {
                    let _ = killpg(Pid::from_raw(process.pid as i32), Signal::SIGTERM);
                    process.stopping = Some(Instant::now());
                }
                if process.stopping.is_some_and(|time| {
                    time.elapsed()
                        >= Duration::from_secs(container["stopTimeout"].as_u64().unwrap_or(30))
                }) {
                    kill_session(process.pid);
                }
                if let Some(status) = process.child.try_wait().map_err(io)? {
                    exit = Some(
                        status
                            .code()
                            .unwrap_or_else(|| 128 + status.signal().unwrap_or(9)),
                    );
                    running.remove(&arn);
                }
            } else if exit.is_none() && failed.is_none() && task["desiredStatus"] == "STOPPED" {
                exit = Some(137);
            }
            let stopped = exit.is_some() || failed.is_some();
            if stopped {
                internal["localExit"] = json!(exit);
                internal["localFailure"] = json!(failed);
                tasks.store.lock()?.execute(
                    "UPDATE ecs_tasks SET internal=json_set(internal,'$.localExit',json(?1),'$.localFailure',json(?2)) WHERE arn=?3",
                    params![internal["localExit"].to_string(), internal["localFailure"].to_string(), arn],
                )?;
                task["lastStatus"] = json!("STOPPED");
                task["desiredStatus"] = json!("STOPPED");
                task["stoppedAt"] = json!(now());
                task["containers"][0]["lastStatus"] = json!("STOPPED");
                if let Some(code) = exit {
                    task["containers"][0]["exitCode"] = json!(code);
                }
                if task.get("stopCode").is_none() {
                    task["stopCode"] = json!(if failed.is_some() {
                        "TaskFailedToStart"
                    } else {
                        "EssentialContainerExited"
                    });
                    task["stoppedReason"] = json!(
                        failed.unwrap_or_else(|| "Essential container in task exited".into())
                    );
                }
            }
            if let Err(error) = self.logs(tasks, &task, &container, &directory, &mut internal, stopped) {
                tracing::warn!(%arn, %error, "Local ECS log delivery will retry");
                continue;
            }
            if stopped && directory.exists() {
                fs::remove_dir_all(&directory).map_err(io)?;
            }
            #[cfg(feature = "discovery")]
            if stopped {
                network::release_discovered(tasks, &task, &internal["network"]).await?;
            }
            let mut db = tasks.store.lock()?;
            let tx = db.transaction()?;
            let latest: String =
                tx.query_row("SELECT document FROM ecs_tasks WHERE arn=?1", [&arn], |r| {
                    r.get(0)
                })?;
            let latest: Value = serde_json::from_str(&latest)?;
            // A concurrent StopTask must win, including its reason and tags.
            task["tags"] = latest["tags"].clone();
            if latest["desiredStatus"] == "STOPPED" {
                task["desiredStatus"] = json!("STOPPED");
                if !stopped {
                    task["lastStatus"] = json!("STOPPING");
                }
                for field in ["stopCode", "stoppedReason", "stoppingAt"] {
                    if let Some(value) = latest.get(field) {
                        task[field] = value.clone();
                    }
                }
            }
            if stopped {
                credentials::revoke(&tx, &arn)?;
                if internal["network"].is_object() {
                    network::release(&tx, &task, &internal["network"])?;
                }
                internal["cleaned"] = json!(true);
            }
            if latest != task {
                task["version"] = json!(latest["version"].as_u64().unwrap_or(0) + 1);
                runtime::save_task(&tx, &task)?;
            }
            // Credential refresh and task-protection requests own other fields.
            let saved: String =
                tx.query_row("SELECT internal FROM ecs_tasks WHERE arn=?1", [&arn], |r| {
                    r.get(0)
                })?;
            let mut saved: Value = serde_json::from_str(&saved)?;
            for key in [
                "localStarted",
                "localPid",
                "localStartTime",
                "localExit",
                "localFailure",
                "localLogOffset",
                "cleaned",
            ] {
                if let Some(value) = internal.get(key) {
                    saved[key] = value.clone();
                }
            }
            tx.execute(
                "UPDATE ecs_tasks SET internal=?1 WHERE arn=?2",
                params![saved.to_string(), arn],
            )?;
            tx.commit()?;
        }
        Ok(())
    }
    fn spawn(&self, task: &Value, internal: &Value, directory: &Path) -> Result<Process, Error> {
        let container = &internal["definition"]["containerDefinitions"][0];
        let image = self.images.get(required(container, "image")?).ok_or_else(|| {
            invalid("ECS image is not registered in the local runtime manifest")
        })?;
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(directory)
            .map_err(io)?;
        let output = fs::OpenOptions::new()
            .create_new(true)
            .append(true)
            .mode(0o600)
            .open(directory.join("output"))
            .map_err(io)?;
        let mut command = Command::new(&image.entry_point[0]);
        if let Some(entry) = image.entry_point(container)? {
            command.args(entry[1..].iter().map(|value| value.as_str().unwrap()));
        } else {
            command.args(&image.entry_point[1..]);
        }
        command
            .current_dir(
                container["workingDirectory"]
                    .as_str()
                    .map(Path::new)
                    .unwrap_or(&image.working_directory),
            )
            .env_clear()
            .env("PATH", "/usr/local/bin:/usr/bin:/bin")
            .env("HOME", directory)
            .env("TMPDIR", directory)
            .stdin(Stdio::null())
            .stdout(output.try_clone().map_err(io)?)
            .stderr(output)
            .kill_on_drop(true);
        let overrides = task["overrides"]["containerOverrides"]
            .as_array()
            .and_then(|items| items.iter().find(|v| v["name"] == container["name"]));
        if let Some(args) = overrides
            .and_then(|v| v.get("command"))
            .or_else(|| container.get("command"))
            .and_then(Value::as_array)
        {
            for arg in args {
                command.arg(
                    arg.as_str()
                        .ok_or_else(|| invalid("Invalid local command"))?,
                );
            }
        }
        for values in [
            container["environment"].as_array(),
            overrides.and_then(|v| v["environment"].as_array()),
        ]
        .into_iter()
        .flatten()
        {
            for item in values {
                command.env(
                    required(item, "name")?,
                    item["value"]
                        .as_str()
                        .ok_or_else(|| invalid("Invalid environment value"))?,
                );
            }
        }
        let arn = required(task, "taskArn")?;
        let region = arn.split(':').nth(3).expect("region");
        command
            .env("AWS_REGION", region)
            .env("AWS_DEFAULT_REGION", region)
            .env(
                "AWS_EXECUTION_ENV",
                if task["launchType"] == "FARGATE" {
                    "AWS_ECS_FARGATE"
                } else {
                    "AWS_ECS_EC2"
                },
            );
        if let Some(endpoint) = internal["endpoint"].as_str() {
            command.env("AWS_ENDPOINT_URL", endpoint);
            if let Some(token) = internal["agentToken"].as_str() {
                command.env("ECS_AGENT_URI", format!("{endpoint}/api/{token}"));
            }
            if internal["credentials"].is_object() {
                command.env(
                    "AWS_CONTAINER_CREDENTIALS_FULL_URI",
                    format!(
                        "{endpoint}/v2/credentials/{}-{}",
                        required(&internal["credentials"], "id")?,
                        required(&internal["credentials"], "token")?
                    ),
                );
            }
        }
        #[cfg(target_os = "linux")]
        {
            let parent = nix::unistd::getpid();
            // Only async-signal-safe operations run between fork and exec.
            unsafe {
                command.pre_exec(move || {
                    nix::unistd::setsid().map_err(std::io::Error::from)?;
                    nix::sys::prctl::set_pdeathsig(Signal::SIGKILL)
                        .map_err(std::io::Error::from)?;
                    if nix::unistd::getppid() != parent {
                        return Err(std::io::Error::from(nix::errno::Errno::ECHILD));
                    }
                    Ok(())
                });
            }
        }
        let child = command.spawn().map_err(io)?;
        let pid = child
            .id()
            .ok_or_else(|| Error::internal("Local task has no PID"))?;
        Ok(Process {
            child,
            pid,
            stopping: None,
        })
    }
    fn logs(
        &self,
        tasks: &runtime::Tasks,
        task: &Value,
        container: &Value,
        directory: &Path,
        internal: &mut Value,
        stopped: bool,
    ) -> Result<(), Error> {
        if !tasks.logging_enabled() || !directory.join("output").exists() {
            return Ok(());
        }
        let arn = required(task, "taskArn")?;
        let options = &container["logConfiguration"]["options"];
        let ctx = Context {
            account: arn.split(':').nth(4).expect("account").into(),
            region: options["awslogs-region"]
                .as_str()
                .unwrap_or(arn.split(':').nth(3).expect("region"))
                .into(),
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let family = required(task, "taskDefinitionArn")?
            .rsplit('/')
            .next()
            .expect("family")
            .split(':')
            .next()
            .expect("family");
        let group = options["awslogs-group"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| format!("/aws/ecs/{family}"));
        let stream = format!(
            "{}/{}/{}",
            options["awslogs-stream-prefix"].as_str().unwrap_or("ecs"),
            required(container, "name")?,
            arn.rsplit('/').next().expect("id")
        );
        let mut output = fs::File::open(directory.join("output")).map_err(io)?;
        loop {
            let offset = internal["localLogOffset"].as_u64().unwrap_or(0);
            let (consumed, events) = crate::native_logs::read_output(&mut output, offset, stopped)?;
            if consumed == 0 {
                break;
            }
            let mut db = tasks.store.lock()?;
            let tx = db.transaction()?;
            crate::native_logs::write(
                &tx,
                &ctx,
                &group,
                &stream,
                &events,
                tasks.discovery_enabled(),
            )?;
            internal["localLogOffset"] = json!(offset + consumed as u64);
            tx.execute("UPDATE ecs_tasks SET internal=json_set(internal,'$.localLogOffset',?1) WHERE arn=?2", params![i64::try_from(offset + consumed as u64).map_err(|_| Error::internal("Local log offset overflow"))?,arn])?;
            tx.commit()?;
            if !stopped {
                break;
            }
        }
        Ok(())
    }
}
