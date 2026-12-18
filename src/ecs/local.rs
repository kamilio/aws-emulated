//! Trusted local development: image names select installed programs, not containers.
//! No filesystem, network or resource isolation is claimed by this runtime.
//! Numeric user, readonlyRootFilesystem and readOnly mounts are best-effort
//! metadata only. Processes retain the emulator host UID/GID and permissions.
use super::*;
mod mounts;
mod checks;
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
fn order(definition: &Value) -> Result<Vec<usize>, Error> {
    let containers = definition["containerDefinitions"].as_array().expect("validated containers");
    let mut parents = Vec::new();
    for container in containers {
        let parent = match container.get("dependsOn").filter(|value| !value.is_null()) {
            None => None,
            Some(value) => {
                let dependencies = value.as_array().ok_or_else(|| invalid("Local ECS dependsOn must be a list"))?;
                match dependencies.as_slice() {
                    [] => None,
                    [dependency] if dependency["condition"] == "SUCCESS" => Some(required(dependency, "containerName")?),
                    _ => return Err(Error::unsupported("Local ECS requires a linear chain of SUCCESS dependencies")),
                }
            }
        };
        if parent.is_some_and(|name| !containers.iter().any(|c| c["name"] == name)) {
            return Err(invalid("Local ECS dependency names a missing container"));
        }
        parents.push(parent);
    }
    let roots = parents.iter().enumerate().filter(|(_,parent)| parent.is_none()).map(|(index,_)|index).collect::<Vec<_>>();
    let &[mut current] = roots.as_slice() else {
        return Err(Error::unsupported("Local ECS requires one sequential program chain"));
    };
    let mut order = Vec::new();
    loop {
        if order.contains(&current) { return Err(invalid("Local ECS dependency cycle")); }
        order.push(current);
        let next = parents.iter().enumerate().filter(|(_,parent)| **parent == containers[current]["name"].as_str()).map(|(index,_)|index).collect::<Vec<_>>();
        match next.as_slice() {
            [] => break,
            [index] => current = *index,
            _ => return Err(Error::unsupported("Local ECS parallel programs are unsupported")),
        }
    }
    if order.len() != containers.len() { return Err(invalid("Local ECS dependencies do not form one chain")); }
    for (position,index) in order.iter().enumerate() {
        if (containers[*index]["essential"] != false) != (position + 1 == order.len()) {
            return Err(Error::unsupported("Local ECS requires nonessential init programs followed by one essential runtime"));
        }
    }
    Ok(order)
}
pub(super) struct Local {
    images: BTreeMap<String, Image>,
    root: PathBuf,
    // Retain task ownership between init processes so restart never resumes a chain.
    running: Mutex<(BTreeMap<String, Process>, BTreeSet<String>)>,
}
struct Process {
    child: Child,
    pid: u32,
    stopping: Option<Instant>,
    health: Option<checks::Check>,
    express: Option<checks::Express>,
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
fn session(command: &mut Command) {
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
            running: Mutex::new((BTreeMap::new(), BTreeSet::new())),
        })
    }
    pub(super) fn validate_service(&self, store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<(), Error> {
        if !matches!(action, "CreateService" | "UpdateService") { return Ok(()); }
        let db = store.lock()?;
        if (discovery::configured(input) && discovery::source(&db, None)? != "local")
            || (balancers::configured(input) && (balancers::source(&db, None)? != "local"
                || input["loadBalancers"].as_array().into_iter().flatten().any(|v| v.get("advancedConfiguration").is_some()))) {
            return Err(Error::unsupported("Local ECS remote load balancers, advanced deployments and remote service discovery"));
        }
        let current = if action == "UpdateService" {
            let cluster = cluster(&db, ctx, input["cluster"].as_str().unwrap_or("default"))?;
            let (service, saved) = services::load(&db, ctx, required(&cluster,"clusterArn")?, required(input, "service")?)?;
            if discovery::configured(&service) && discovery::remote(&saved) {
                return Err(Error::unsupported("Local ECS remote service discovery"));
            }
            Some(service)
        } else { None };
        let selected = input.get("taskDefinition").or_else(|| current.as_ref().and_then(|v| v.get("taskDefinition")));
        let Some(selected) = selected.and_then(Value::as_str) else { return Ok(()) };
        let definition = definitions::load(&db, ctx, selected)?;
        let registries = input.get("serviceRegistries").or_else(|| current.as_ref().and_then(|v|v.get("serviceRegistries")));
        for registry in registries.and_then(Value::as_array).into_iter().flatten() {
            let port = registry.get("port").or_else(||registry.get("containerPort"));
            if !definition["containerDefinitions"].as_array().into_iter().flatten().any(|container|
                container["essential"] != false
                    && registry.get("containerName").is_none_or(|name| name == &container["name"])
                    && container["portMappings"].as_array().into_iter().flatten().any(|mapping|
                        mapping["protocol"] == "tcp" && mapping["hostPort"] == mapping["containerPort"]
                            && mapping["hostPort"].as_u64().is_some_and(|value| value > 0)
                            && port.is_none_or(|port| port == &mapping["containerPort"]))) {
                return Err(Error::unsupported("Local ECS service discovery requires a declared fixed TCP runtime port"));
            }
        }
        if !definition["containerDefinitions"].as_array().into_iter().flatten().any(|v| v["portMappings"].as_array().is_some_and(|ports| !ports.is_empty())) { return Ok(()); }
        if input.get("desiredCount").or_else(|| current.as_ref().and_then(|v|v.get("desiredCount"))).and_then(Value::as_u64).unwrap_or(0) > 1 {
            return Err(Error::unsupported("Local ECS fixed ports support one service task on this host"));
        }
        if current.as_ref().is_some_and(|v| input["forceNewDeployment"] == true || definition["taskDefinitionArn"] != v["taskDefinition"])
            && current.as_ref().is_some_and(|v| v["desiredCount"].as_u64().unwrap_or(0) > 0) {
            let configuration = input.get("deploymentConfiguration").or_else(|| current.as_ref().and_then(|v|v.get("deploymentConfiguration")));
            if configuration.is_none_or(|v| v["minimumHealthyPercent"] != 0 || v["maximumPercent"] != 100) {
                return Err(Error::unsupported("Local ECS fixed ports require stop-before-start deployment (minimumHealthyPercent=0, maximumPercent=100)"));
            }
        }
        Ok(())
    }
    pub(super) fn validate(&self, definition: &Value, db: &Connection, count: u64) -> Result<(), Error> {
        mounts::validate(definition)?;
        let containers = definition["containerDefinitions"]
            .as_array()
            .expect("validated containers");
        order(definition)?;
        for c in containers {
            let image = self.images.get(required(c, "image")?).ok_or_else(|| invalid(
                "ECS image is not registered in the local runtime manifest",
            ))?;
            image.entry_point(c)?;
            for port in c["portMappings"].as_array().into_iter().flatten() {
                if c["essential"] == false || port["protocol"] != "tcp" || port["hostPort"] != port["containerPort"]
                    || port["hostPort"].as_u64().is_none_or(|port| port == 0)
                    || port.get("containerPortRange").is_some() || port.get("hostPortRange").is_some() {
                    return Err(Error::unsupported("Local ECS supports fixed matching TCP ports on the essential runtime only"));
                }
                if count != 1 { return Err(Error::unsupported("Local ECS fixed ports require one task per host port")); }
                let occupied: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM ecs_tasks t,json_each(t.internal,'$.definition.containerDefinitions') c,json_each(c.value,'$.portMappings') p WHERE json_extract(t.internal,'$.local')=1 AND json_extract(t.internal,'$.external') IS NOT 1 AND json_extract(t.internal,'$.cleaned')=0 AND json_extract(p.value,'$.hostPort')=?1)", [port["hostPort"].as_i64()], |r|r.get(0))?;
                if occupied { return Err(invalid("Local ECS host port is already assigned to a task")); }
            }
            if let Some(directory) = c.get("workingDirectory").filter(|v| !v.is_null()) {
                let directory = Path::new(directory.as_str().ok_or_else(|| {
                    invalid("Local ECS workingDirectory must be an existing absolute directory")
                })?);
                if !directory.is_absolute() || (!directory.is_dir() && mounts::path(c, directory.to_str().unwrap(), &self.root)?.is_none()) {
                    return Err(invalid(
                        "Local ECS workingDirectory must be an existing absolute directory",
                    ));
                }
            }
            for key in [
                "restartPolicy",
                "environmentFiles",
                "volumesFrom",
            ] {
                if c.get(key)
                    .is_some_and(|v| !v.is_null() && !v.as_array().is_some_and(Vec::is_empty))
                {
                    return Err(Error::unsupported(&format!(
                        "Local ECS {key}; use the installed program and host paths"
                    )));
                }
            }
            if let Some(user)=c.get("user").filter(|v|!v.is_null()) {
                let user=user.as_str().ok_or_else(||invalid("Local ECS user must be numeric UID or UID:GID"))?;
                let parts=user.split(':').collect::<Vec<_>>();
                if !(1..=2).contains(&parts.len()) || parts.iter().any(|v|v.is_empty() || !v.bytes().all(|b|b.is_ascii_digit()) || v.parse::<u32>().is_err()) {
                    return Err(Error::unsupported("Local ECS user supports numeric UID or UID:GID metadata only"));
                }
            }
        }
        Ok(())
    }
    pub(super) async fn tick(&self, tasks: &runtime::Tasks) -> Result<(), Error> {
        daemons::reconcile(tasks)?;
        services::reconcile(tasks).await?;
        definitions::purge(&*tasks.store.lock()?)?;
        let mut state = self.running.lock().await;
        let (running, known) = &mut *state;
        let rows = {
            let db = tasks.store.lock()?;
            let mut statement = db.prepare("SELECT document,internal FROM ecs_tasks WHERE json_extract(internal,'$.cleaned')=0 AND json_extract(internal,'$.external') IS NOT 1 ORDER BY arn")?;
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
            let order = order(&internal["definition"])?;
            let position = internal["localContainer"].as_u64().unwrap_or(0) as usize;
            let index = *order.get(position).ok_or_else(|| Error::internal("Invalid local container checkpoint"))?;
            let container = internal["definition"]["containerDefinitions"][index].clone();
            let init = position + 1 < order.len();
            if internal["localTaskStarted"] == true && !known.contains(&arn) {
                if let (Some(pid),Some(saved))=(internal["localHealthPid"].as_u64(),internal["localHealthStartTime"].as_str()) {
                    if start_time(pid as u32).as_deref()==Some(saved) || !Path::new(&format!("/proc/{pid}")).exists() { kill_session(pid as u32); }
                }
            }
            let process_directory = if order.len() == 1 { directory.clone() } else { directory.join(format!("container-{index}")) };
            let draining = balancers::drain(tasks, &task, &internal)?;
            let mut exit = internal["localExit"].as_i64().map(|v| v as i32);
            let mut failed = internal["localFailure"].as_str().map(str::to_owned);
            if internal["localTaskStarted"] == true && !known.contains(&arn)
                && (internal["localStarted"] != true || (init && exit == Some(0))) && failed.is_none() {
                failed = Some("Local ECS runtime restarted; task was interrupted".to_owned());
            }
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
                    let values=match secrets::resolve(tasks,&task,&container,&mut BTreeMap::new()).await {
                        Ok(values)=>Some(values),
                        Err(error) if error.code=="TaskSecretModuleUnavailable"=>{
                            tracing::warn!(task=%arn,%error,"Local ECS task is waiting for its secret module");
                            continue;
                        }
                        Err(error) if error.code=="InternalError"=>return Err(error),
                        Err(error)=>{failed=Some(error.message);None},
                    };
                    if let Some(values)=values {
                        internal["localStarted"] = json!(true);
                        internal["localTaskStarted"] = json!(true);
                        known.insert(arn.clone());
                        tasks.store.lock()?.execute(
                            "UPDATE ecs_tasks SET internal=json_set(internal,'$.localStarted',json('true'),'$.localTaskStarted',json('true')) WHERE arn=?1",
                            params![arn],
                        )?;
                        match self.spawn(tasks, &task, &internal, &container, &process_directory, &values) {
                            Ok(process) => {
                                internal["localPid"] = json!(process.pid);
                                internal["localStartTime"] = json!(start_time(process.pid));
                                tasks.store.lock()?.execute(
                                    "UPDATE ecs_tasks SET internal=json_set(internal,'$.localPid',?1,'$.localStartTime',?2) WHERE arn=?3",
                                    params![process.pid, internal["localStartTime"].as_str(), arn],
                                )?;
                                if !init {
                                    task["lastStatus"] = json!("RUNNING");
                                    task["startedAt"] = json!(now());
                                }
                                task["containers"][index]["lastStatus"] = json!("RUNNING");
                                task["containers"][index]["networkBindings"] = json!(container["portMappings"].as_array().into_iter().flatten()
                                    .map(|port| json!({"bindIP":"127.0.0.1","hostPort":port["hostPort"],"containerPort":port["containerPort"],"protocol":"tcp"})).collect::<Vec<_>>());
                                running.insert(arn.clone(), process);
                            }
                            Err(error) => failed = Some(error.message),
                        }
                    }
                }
            }
            if let Some(process) = running.get_mut(&arn) {
                if task["desiredStatus"] == "STOPPED" { process.health=None; process.express=None; }
                if let Some(probe) = &mut process.express {
                    if let Some(status) = probe.tick() {
                        internal["balancerHealth"] = json!(status);
                    }
                }
                if let Some(check)=&mut process.health {
                    task["containers"][index]["healthStatus"]=json!(check.tick());
                    let pid=check.pid();
                    if internal["localHealthPid"] != json!(pid) {
                        internal["localHealthPid"]=json!(pid);
                        internal["localHealthStartTime"]=json!(check.start_time());
                        tasks.store.lock()?.execute("UPDATE ecs_tasks SET internal=json_set(internal,'$.localHealthPid',?1,'$.localHealthStartTime',?2) WHERE arn=?3",
                            params![pid,internal["localHealthStartTime"].as_str(),arn])?;
                    }
                }
                task["healthStatus"]=json!(health::task_status(internal["definition"]["containerDefinitions"].as_array().expect("containers"),task["containers"].as_array().expect("containers")));
                if task["desiredStatus"] == "STOPPED" && !draining && process.stopping.is_none() {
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
                failed = Some("Local ECS program stopped before startup".into());
            }
            let completed = exit.is_some() || failed.is_some();
            let advance = init && exit == Some(0) && failed.is_none() && task["desiredStatus"] != "STOPPED";
            if init && exit.is_some_and(|code| code != 0) && failed.is_none() {
                failed = Some(format!("Local ECS SUCCESS dependency {} failed", required(&container, "name")?));
            }
            let stopped = completed && !advance;
            if completed {
                internal["localExit"] = json!(exit);
                internal["localFailure"] = json!(failed);
                tasks.store.lock()?.execute(
                    "UPDATE ecs_tasks SET internal=json_set(internal,'$.localExit',json(?1),'$.localFailure',json(?2)) WHERE arn=?3",
                    params![internal["localExit"].to_string(), internal["localFailure"].to_string(), arn],
                )?;
                task["containers"][index]["lastStatus"] = json!("STOPPED");
                if let Some(code) = exit { task["containers"][index]["exitCode"] = json!(code); }
                if stopped {
                    task["lastStatus"] = json!("STOPPED");
                    task["desiredStatus"] = json!("STOPPED");
                    task["stoppedAt"] = json!(now());
                    for container in task["containers"].as_array_mut().expect("containers") {
                        container["lastStatus"] = json!("STOPPED");
                    }
                    if task.get("stopCode").is_none() {
                        task["stopCode"] = json!(if failed.is_some() { "TaskFailedToStart" } else { "EssentialContainerExited" });
                        task["stoppedReason"] = json!(failed.unwrap_or_else(|| "Essential container in task exited".into()));
                    }
                }
            }
            if let Err(error) = self.logs(tasks, &task, &container, &process_directory, &mut internal, completed) {
                tracing::warn!(%arn, %error, "Local ECS log delivery will retry");
                continue;
            }
            if advance {
                if process_directory.exists() { fs::remove_dir_all(&process_directory).map_err(io)?; }
                internal["localContainer"] = json!(position + 1);
                for key in ["localStarted", "localPid", "localStartTime", "localExit", "localFailure", "localLogOffset", "localHealthPid", "localHealthStartTime"] {
                    internal[key] = Value::Null;
                }
            }
            if stopped { balancers::drain(tasks, &task, &internal)?; }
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
                known.remove(&arn);
                credentials::revoke(&tx, &arn)?;
                discovery::remove(&tx, &task)?;
                if internal["network"].is_object() {
                    network::release(&tx, &task, &internal["network"])?;
                }
                internal["cleaned"] = json!(true);
            }
            balancers::register(&tx, &task, &internal)?;
            if discovery::configured(&internal) {
                tx.execute_batch("SAVEPOINT local_registry")?;
                if let Err(error) = discovery::sync(&tx, &task, &internal) {
                    tx.execute_batch("ROLLBACK TO local_registry")?;
                    tracing::warn!(%arn, %error, "Local ECS Cloud Map registration will retry");
                }
                tx.execute_batch("RELEASE local_registry")?;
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
            if internal["expressProbe"].is_string() {
                saved["balancerHealth"] = internal["balancerHealth"].clone();
            }
            for key in [
                "localTaskStarted",
                "localContainer",
                "localStarted",
                "localPid",
                "localStartTime",
                "localExit",
                "localFailure",
                "localLogOffset",
                "localHealthPid",
                "localHealthStartTime",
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
    fn spawn(&self, tasks: &runtime::Tasks, task: &Value, internal: &Value, container: &Value, directory: &Path, secret_values: &[(String,String)]) -> Result<Process, Error> {
        let image = self.images.get(required(container, "image")?).ok_or_else(|| {
            invalid("ECS image is not registered in the local runtime manifest")
        })?;
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(directory)
            .map_err(io)?;
        for port in container["portMappings"].as_array().into_iter().flatten() {
            // The installed program owns the listener. Detect an occupied host
            // port before launching instead of advertising another process.
            std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, port["hostPort"].as_u64().expect("validated port") as u16)).map_err(io)?;
        }
        let output = fs::OpenOptions::new()
            .create_new(true)
            .append(true)
            .mode(0o600)
            .open(directory.join("output"))
            .map_err(io)?;
        let id = required(task, "taskArn")?.rsplit('/').next().expect("task id");
        let task_directory = self.root.join(id);
        #[cfg(feature="efs")]
        mounts::efs(tasks,task,internal,container,&task_directory)?;
        #[cfg(not(feature="efs"))]
        let _=tasks;
        mounts::prepare(container, &task_directory)?;
        let mut command = Command::new(&image.entry_point[0]);
        if let Some(entry) = image.entry_point(container)? {
            for value in &entry[1..] {
                command.arg(mounts::value(container, value.as_str().unwrap(), &task_directory)?);
            }
        } else {
            for value in &image.entry_point[1..] {
                command.arg(mounts::value(container, value, &task_directory)?);
            }
        }
        command
            .current_dir(
                container["workingDirectory"]
                    .as_str()
                    .map(|value| mounts::value(container, value, &task_directory).map(PathBuf::from))
                    .transpose()?
                    .unwrap_or_else(|| image.working_directory.clone()),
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
                    mounts::value(container, arg.as_str()
                        .ok_or_else(|| invalid("Invalid local command"))?, &task_directory)?,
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
                    mounts::value(container, item["value"]
                        .as_str()
                        .ok_or_else(|| invalid("Invalid environment value"))?, &task_directory)?,
                );
            }
        }
        for (name,value) in secret_values {command.env(name,value);}
        if container.get("user").is_some() || container["readonlyRootFilesystem"]==true || container["mountPoints"].as_array().into_iter().flatten().any(|m|m["readOnly"]==true) {
            tracing::info!(container=%required(container,"name")?, "Local ECS uses host UID/GID and permissions; user and read-only settings are best-effort metadata, without isolation");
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
        let health = checks::Check::new(container, &command, &task_directory)?;
        let express = internal["expressProbe"].as_str()
            .filter(|_| container["name"] == "Main")
            .map(checks::Express::new).transpose()?;
        session(&mut command);
        let child = command.spawn().map_err(io)?;
        let pid = child
            .id()
            .ok_or_else(|| Error::internal("Local task has no PID"))?;
        Ok(Process {
            child,
            pid,
            stopping: None,
            health,
            express,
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
