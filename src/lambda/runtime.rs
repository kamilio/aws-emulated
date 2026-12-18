use super::*;
#[cfg(any(feature = "logs", feature = "discovery"))]
use crate::container_logs as logs;
use std::{
    collections::BTreeMap,
    net::{IpAddr, SocketAddr},
    path::{Path, PathBuf},
    process::Stdio,
    sync::{Arc, Mutex as StdMutex},
    time::Duration,
};
use tokio::{
    io::AsyncWriteExt,
    process::Command,
    sync::{Mutex, Notify, mpsc, oneshot, watch},
    task::JoinHandle,
};

pub(super) mod credentials;
mod idle;
mod native;
mod poller;
mod provisioned;
#[cfg(all(target_os = "linux", any(feature = "ecr", feature = "discovery")))]
mod vm;

/// Native ZIP processes, image VMs and optional Docker runtimes share a Runtime API.
pub struct Runtimes {
    docker: PathBuf,
    docker_zip: bool,
    image_vm: Option<(PathBuf, PathBuf)>,
    discovered_logs: bool,
    #[cfg(feature = "discovery")]
    pub(super) services: Option<crate::discovery::Discovery>,
    stopping: watch::Sender<bool>,
    provisioned: Mutex<BTreeMap<String, Arc<provisioned::Pool>>>,
    active: concurrency::Active,
    credential_leases: Arc<StdMutex<std::collections::BTreeSet<String>>>,
    pollers: StdMutex<BTreeMap<String, (std::time::Instant, Arc<poller::Credentials>)>>,
    native_root: PathBuf,
    native_recovered: tokio::sync::OnceCell<()>,
    store: Arc<Store>,
    host: String,
    bind: IpAddr,
    owner: String,
    recovered: tokio::sync::OnceCell<()>,
    images: Mutex<BTreeMap<String, String>>,
    functions: Mutex<BTreeMap<String, Vec<Arc<Mutex<Option<Running>>>>>>,
}

struct Running {
    container: bool,
    credentials: Option<credentials::Lease>,
    native: Option<native::Process>,
    name: String,
    revision: String,
    state: Arc<RuntimeState>,
    sender: mpsc::Sender<Invocation>,
    server: JoinHandle<()>,
    init_duration_ms: f64,
    last_used: std::time::Instant,
    #[cfg(any(feature = "logs", feature = "discovery"))]
    source: Option<Arc<logs::Source>>,
    #[cfg(any(feature = "logs", feature = "discovery"))]
    collector: Option<JoinHandle<()>>,
}
struct RuntimeState {
    queue: Mutex<mpsc::Receiver<Invocation>>,
    active: StdMutex<Option<(String, Reply)>>,
    failure: StdMutex<Option<Output>>,
    ready: Notify,
}
struct Invocation {
    id: String,
    arn: String,
    payload: Bytes,
    client_context: Option<String>,
    deadline: u128,
    reply: Reply,
}
struct Reply {
    result: oneshot::Sender<Output>,
    stream: Option<streaming::Sender>,
}
#[derive(Clone)]
pub(super) struct Output {
    pub body: Bytes,
    pub failed: bool,
    pub logs: Vec<u8>,
}

impl Runtimes {
    pub fn new(
        docker: PathBuf,
        database: &Path,
        bind: IpAddr,
        host: String,
        store: Arc<Store>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        if host.is_empty() || host.contains(['/', '\n', '\r']) {
            return Err("Invalid Lambda runtime host".into());
        }
        let path = std::fs::canonicalize(database)?;
        Ok(Self {
            docker,
            docker_zip: false,
            image_vm: None,
            discovered_logs: false,
            #[cfg(feature = "discovery")]
            services: None,
            stopping: watch::channel(false).0,
            provisioned: Mutex::new(BTreeMap::new()),
            active: Arc::new(StdMutex::new(BTreeMap::new())),
            credential_leases: Arc::new(StdMutex::new(std::collections::BTreeSet::new())),
            pollers: StdMutex::new(BTreeMap::new()),
            native_root: native::prepare(&path)?,
            native_recovered: tokio::sync::OnceCell::new(),
            store,
            host,
            bind,
            owner: format!("{:x}", Sha256::digest(path.as_os_str().as_encoded_bytes())),
            recovered: tokio::sync::OnceCell::new(),
            images: Mutex::new(BTreeMap::new()),
            functions: Mutex::new(BTreeMap::new()),
        })
    }
    /// Use Docker for ZIP functions and override native image execution when enabled.
    pub fn docker_for_zip(mut self, enabled: bool) -> Self {
        self.docker_zip = enabled;
        self
    }
    /// Execute image functions in QEMU using the installed kernel/init directory.
    pub fn native_images(mut self, qemu: PathBuf, runtime: PathBuf) -> Self {
        self.image_vm = Some((qemu, runtime));
        self
    }
    /// Queue runtime output for a separate Logs service through service discovery.
    #[cfg(feature = "discovery")]
    pub fn discovered_logs(mut self, enabled: bool) -> Self {
        self.discovered_logs = enabled;
        self
    }
    /// Resolve independent event sources and their credentials through local discovery.
    #[cfg(feature = "discovery")]
    pub fn discovery(mut self, services: Option<crate::discovery::Discovery>) -> Self {
        self.services = services;
        self
    }
    fn logging_enabled(&self) -> bool {
        cfg!(feature = "logs") || self.discovered_logs
    }
    async fn recover_native(&self) -> Result<(), Error> {
        self.native_recovered
            .get_or_try_init(|| self.cleanup_native())
            .await?;
        Ok(())
    }
    async fn cleanup_native(&self) -> Result<(), Error> {
        let retained = {
            let db = self.store.lock()?;
            let exists: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='lambda_native_log_sources')", [], |r|r.get(0))?;
            if exists {
                let mut query = db.prepare("SELECT container FROM lambda_native_log_sources")?;
                query.query_map([], |r| r.get::<_, String>(0))?.collect::<Result<Vec<_>, _>>()?
            } else {
                Vec::new()
            }
        };
        #[cfg(any(feature = "logs", feature = "discovery"))]
        if self.logging_enabled() {
            for path in &retained {
                let source = logs::Source::restore(
                    self.docker.clone(), self.store.clone(), path,
                    "lambda_native_log_sources", true, self.discovered_logs,
                )?.expect("native log source");
                source.sync(true).await?;
                source.forget()?;
            }
        }
        for entry in
            std::fs::read_dir(&self.native_root).map_err(|e| Error::internal(e.to_string()))?
        {
            let entry = entry.map_err(|e| Error::internal(e.to_string()))?;
            if !self.logging_enabled() && retained
                .iter()
                .any(|path| Path::new(path).parent() == Some(entry.path().as_path()))
            {
                continue;
            }
            if entry
                .file_name()
                .to_str()
                .is_some_and(|name| name.starts_with("aws-emulated-lambda-"))
            {
                std::fs::remove_dir_all(entry.path())
                    .map_err(|e| Error::internal(e.to_string()))?;
            }
        }
        Ok(())
    }
    async fn running_state(&self, running: &Running) -> Result<Value, Error> {
        if let Some(native) = &running.native {
            return Ok(json!({"Running":native.alive()?,"OOMKilled":native.oom_killed()}));
        }
        self.container_state(&running.name).await
    }
    async fn output_logs(&self, running: &Running, since: Option<&str>) -> Vec<u8> {
        if let Some(native) = &running.native {
            return native.logs(since.is_none());
        }
        self.logs(&running.name, since).await
    }
    async fn command(
        &self,
        args: &[String],
        input: Option<Vec<u8>>,
        seconds: u64,
    ) -> Result<std::process::Output, Error> {
        let result = tokio::time::timeout(Duration::from_secs(seconds), async {
            let mut child = Command::new(&self.docker)
                .args(args)
                .kill_on_drop(true)
                .stdin(if input.is_some() {
                    Stdio::piped()
                } else {
                    Stdio::null()
                })
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()?;
            if let Some(input) = input {
                let mut stdin = child.stdin.take().expect("piped Docker stdin");
                stdin.write_all(&input).await?;
                stdin.shutdown().await?;
            }
            child.wait_with_output().await
        })
        .await
        .map_err(|_| Error::internal("Docker operation timed out"))?
        .map_err(|error| Error::internal(format!("Unable to run Docker: {error}")))?;
        if !result.status.success() {
            let error = String::from_utf8_lossy(&result.stderr);
            return Err(Error::internal(format!(
                "Docker failed: {}",
                error.chars().take(2048).collect::<String>()
            )));
        }
        Ok(result)
    }
    async fn remove_owned(&self) -> Result<(), Error> {
        let output = self
            .command(
                &[
                    "ps".into(),
                    "--all".into(),
                    "--format".into(),
                    "{{.Names}}".into(),
                    "--filter".into(),
                    format!("label=aws-emulated.lambda.owner={}", self.owner),
                ],
                None,
                30,
            )
            .await?;
        let names = String::from_utf8_lossy(&output.stdout)
            .split_whitespace()
            .map(str::to_owned)
            .collect::<Vec<_>>();
        let retained = if !self.logging_enabled() {
            let db = self.store.lock()?;
            let exists: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='lambda_log_sources')", [], |r|r.get(0))?;
            if exists {
                let mut query = db.prepare("SELECT container FROM lambda_log_sources")?;
                query.query_map([], |r|r.get::<_,String>(0))?.collect::<Result<Vec<_>,_>>()?
            } else { Vec::new() }
        } else { Vec::new() };
        let mut pending_logs = false;
        for name in &names {
            if retained.contains(name) {
                self.command(&["stop".into(), "--time".into(), "0".into(), name.clone()], None, 30).await?;
                pending_logs = true;
                continue;
            }
            #[cfg(any(feature = "logs", feature = "discovery"))]
            let source = logs::Source::restore(
                self.docker.clone(),
                self.store.clone(),
                name,
                "lambda_log_sources",
                true,
                self.discovered_logs,
            )?;
            #[cfg(any(feature = "logs", feature = "discovery"))]
            if let Some(source) = &source
                && !self.flush_logs(name, source).await
            {
                pending_logs = true;
                continue;
            }
            self.command(&["rm".into(), "-f".into(), name.clone()], None, 30)
                .await?;
            #[cfg(any(feature = "logs", feature = "discovery"))]
            if let Some(source) = source {
                source.forget()?;
            }
        }
        #[cfg(any(feature = "logs", feature = "discovery"))]
        {
            let db = self.store.lock()?;
            let mut statement = db.prepare("SELECT container FROM lambda_log_sources")?;
            let rows = statement
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<Result<Vec<_>, _>>()?;
            for name in rows {
                if !names.contains(&name) {
                    db.execute("DELETE FROM lambda_log_sources WHERE container=?1", [name])?;
                }
            }
        }
        if pending_logs {
            if !self.logging_enabled() { return Ok(()); }
            return Err(Error::internal(
                "Lambda log recovery is incomplete; retained containers will be retried",
            ));
        }
        let output = self
            .command(
                &[
                    "image".into(),
                    "ls".into(),
                    "--format".into(),
                    "{{.Repository}}:{{.Tag}}".into(),
                    "--filter".into(),
                    format!("reference=aws-emulated-lambda-{}:*", self.owner),
                ],
                None,
                30,
            )
            .await?;
        for tag in String::from_utf8_lossy(&output.stdout).split_whitespace() {
            self.command(&["image".into(), "rm".into(), tag.into()], None, 30)
                .await?;
        }
        Ok(())
    }
    #[cfg(any(feature = "logs", feature = "discovery"))]
    pub async fn recover_logs(&self) -> Result<(), Error> {
        if !self.logging_enabled() { return Ok(()); }
        self.recover_native().await?;
        let pending: bool = self.store.lock()?.query_row(
            "SELECT EXISTS(SELECT 1 FROM lambda_log_sources)",
            [],
            |r| r.get(0),
        )?;
        if pending {
            self.recover().await?;
        }
        Ok(())
    }
    #[cfg(any(feature = "logs", feature = "discovery"))]
    async fn flush_logs(&self, name: &str, source: &logs::Source) -> bool {
        // Stop the writer before the final snapshot so deletion cannot lose its last records.
        if let Err(error) = self
            .command(
                &["stop".into(), "--time".into(), "0".into(), name.into()],
                None,
                30,
            )
            .await
        {
            tracing::warn!(%error,"Unable to stop Lambda before log recovery");
            return false;
        }
        if let Err(error) = source.sync(true).await {
            tracing::warn!(%error,container=name,"Keeping stopped Lambda container for log recovery");
            return false;
        }
        true
    }
    async fn recover(&self) -> Result<(), Error> {
        self.recovered
            .get_or_try_init(|| self.remove_owned())
            .await?;
        Ok(())
    }
    async fn container_state(&self, name: &str) -> Result<Value, Error> {
        let output = self
            .command(
                &[
                    "inspect".into(),
                    "--format".into(),
                    "{{json .State}}".into(),
                    name.into(),
                ],
                None,
                10,
            )
            .await?;
        serde_json::from_slice(&output.stdout)
            .map_err(|_| Error::internal("Invalid Docker container state"))
    }
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn invoke(
        &self,
        ctx: &Context,
        config: &Value,
        code: &[u8],
        payload: Bytes,
        client_context: Option<String>,
        logs: bool,
        request_id: &str,
        stream: Option<streaming::Sender>,
        on_admitted: impl FnOnce() -> Result<(), Error>,
    ) -> Result<Output, Error> {
        let mut stopping = self.stopping.subscribe();
        if *stopping.borrow() {
            return Err(conflict("Lambda executor is stopping"));
        }
        let selected = self.select_provisioned(ctx, config).await?;
        let _admission = concurrency::admit(
            &self.store,
            ctx,
            required(config, "FunctionName")?,
            selected.is_some(),
            &self.active,
        )?;
        on_admitted()?;
        self.recover_native().await?;
        if self.docker_zip || (config["PackageType"] == "Image" && self.image_vm.is_none()) {
            self.recover().await?;
        }
        let (mut slot, provisioned) = if let Some((guard, pooled)) = selected {
            (guard, Some(pooled))
        } else {
            let key = format!(
                "{}:{}:{}:{}",
                ctx.account,
                ctx.region,
                config["FunctionName"].as_str().expect("name"),
                config["Version"].as_str().expect("version")
            );
            let mut functions = self.functions.lock().await;
            let slots = functions.entry(key).or_default();
            let slot = if let Some(guard) = slots
                .iter()
                .find_map(|slot| slot.clone().try_lock_owned().ok())
            {
                guard
            } else {
                let slot = Arc::new(Mutex::new(None));
                slots.push(slot.clone());
                slot.try_lock_owned().expect("new runtime slot")
            };
            (slot, None)
        };
        let result = tokio::select! {
            biased;
            _ = stopping.wait_for(|stopping| *stopping) => Err(conflict("Lambda executor is stopping")),
            result = self.invoke_runtime(
                ctx,
                config,
                code,
                payload,
                client_context,
                logs,
                request_id,
                stream,
                &mut slot,
                provisioned.is_some(),
            ) => result,
        };
        if let Some(runtime) = slot.as_mut() {
            runtime.last_used = std::time::Instant::now();
        }
        let retired = {
            // Release the slot while holding the same database lock used by
            // configuration changes. An invalidator then either finds it idle,
            // or this invocation observes the changed/deleted revision itself.
            let db = self.store.lock()?;
            let current: bool = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM lambda_functions WHERE account=?1 AND region=?2 AND name=?3 AND version=?4 AND json_extract(configuration,'$.RevisionId')=?5)",
                params![ctx.account, ctx.region, config["FunctionName"].as_str(), config["Version"].as_str(), config["RevisionId"].as_str()],
                |row| row.get(0),
            )?;
            let retired = if current && !*stopping.borrow() {
                None
            } else {
                slot.take()
            };
            if let Some(provisioned) = provisioned {
                provisioned
                    .initialized
                    .store(slot.is_some(), std::sync::atomic::Ordering::Release);
            }
            if retired.is_none() {
                drop(slot);
            }
            retired
        };
        if let Some(runtime) = retired {
            self.stop(runtime).await;
        }
        result
    }
    #[allow(clippy::too_many_arguments)]
    async fn invoke_runtime(
        &self,
        ctx: &Context,
        config: &Value,
        code: &[u8],
        payload: Bytes,
        client_context: Option<String>,
        logs: bool,
        request_id: &str,
        stream: Option<streaming::Sender>,
        slot: &mut Option<Running>,
        provisioned: bool,
    ) -> Result<Output, Error> {
        if slot
            .as_ref()
            .is_some_and(|r| r.revision != config["RevisionId"].as_str().expect("revision") || r.credentials.as_ref().is_some_and(|c| c.expires <= chrono::Utc::now().timestamp()+config["Timeout"].as_i64().unwrap_or(900)+60))
        {
            self.stop(slot.take().expect("runtime")).await;
        }
        if let Some(runtime) = slot.as_ref() {
            match self.running_state(runtime).await {
                Ok(state) if state["Running"] == true => {}
                _ => self.stop(slot.take().expect("runtime")).await,
            }
        }
        let cold = slot.is_none();
        if cold {
            *slot = Some(self.start(ctx, config, code, provisioned).await?);
        }
        let runtime = slot.as_ref().expect("runtime");
        let failure = runtime
            .state
            .failure
            .lock()
            .expect("runtime failure")
            .clone();
        if let Some(mut output) = failure {
            let report = platform_log(
                runtime,
                config,
                chrono::Utc::now().timestamp_millis(),
                "platform.initReport",
                json!({"status":"error","phase":"init","metrics":{"durationMs":runtime.init_duration_ms}}),
                format!(
                    "INIT_REPORT Init Duration: {:.2} ms\tPhase: init\tStatus: error\n",
                    runtime.init_duration_ms
                ),
                true,
            );
            if logs {
                output.logs = self.output_logs(runtime, None).await;
                output.logs.extend(report.as_bytes());
                trim_tail(&mut output.logs);
            }
            self.stop(slot.take().expect("runtime")).await;
            return Ok(output);
        }
        // Docker may run on another machine. Use its clock for the Runtime API
        // deadline and log cursor; enforce duration independently with Tokio.
        let now: i64 = if let Some(native) = &runtime.native {
            native.begin_logs();
            chrono::Utc::now().timestamp_millis()
        } else {
            let clock = self
                .command(
                    &[
                        "exec".into(),
                        runtime.name.clone(),
                        "date".into(),
                        "+%s%3N".into(),
                    ],
                    None,
                    10,
                )
                .await?;
            String::from_utf8_lossy(&clock.stdout)
                .trim()
                .parse()
                .map_err(|_| Error::internal("Unable to read runtime clock"))?
        };
        let started = chrono::DateTime::from_timestamp_millis(now)
            .ok_or_else(|| Error::internal("Invalid runtime clock"))?
            .to_rfc3339();
        let timeout = config["Timeout"].as_u64().expect("timeout");
        let id = request_id.to_owned();
        let began = std::time::Instant::now();
        let start_log = platform_log(
            runtime,
            config,
            now,
            "platform.start",
            json!({"requestId":id,"version":config["Version"]}),
            format!(
                "START RequestId: {id} Version: {}\n",
                config["Version"].as_str().expect("version")
            ),
            false,
        );
        let (result, receiver) = oneshot::channel();
        runtime
            .sender
            .send(Invocation {
                id: id.clone(),
                arn: config["FunctionArn"].as_str().expect("ARN").into(),
                payload,
                client_context,
                deadline: now as u128 + u128::from(timeout) * 1000,
                reply: Reply { result, stream },
            })
            .await
            .map_err(|_| Error::internal("Runtime queue closed"))?;
        let mut receiver = receiver;
        let deadline = tokio::time::sleep(Duration::from_secs(timeout));
        tokio::pin!(deadline);
        let mut terminated = false;
        let mut output = loop {
            tokio::select! {
                result=&mut receiver => match result {
                    Ok(output)=>break output,
                    Err(_)=>{ terminated=true;break failure_output("Runtime.ExitError","Runtime exited without a response",&id); }
                },
                _=&mut deadline=>{ terminated=true;break failure_output("Sandbox.Timedout",&format!("Task timed out after {timeout:.2} seconds"),&id); },
                _=tokio::time::sleep(Duration::from_millis(250))=>{
                    let state=self.running_state(runtime).await;
                    match state {
                        Ok(state) if state["Running"]==true=>{},
                        Ok(state)=>{ terminated=true;break if state["OOMKilled"]==true { failure_output("Runtime.OutOfMemory","Runtime exceeded its memory limit",&id) } else { failure_output("Runtime.ExitError","Runtime exited without a response",&id) }; },
                        Err(error)=>{ self.stop(slot.take().expect("runtime")).await;return Err(error); }
                    }
                }
            }
        };
        let duration_ms = began.elapsed().as_secs_f64() * 1000.0;
        let finished = now + duration_ms as i64;
        let error: Value = serde_json::from_slice(&output.body).unwrap_or(Value::Null);
        let status = if output.failed && error["errorType"] == "Sandbox.Timedout" {
            "timeout"
        } else if output.failed {
            "error"
        } else {
            "success"
        };
        let mut finish_log = String::new();
        if terminated {
            let message = error["errorMessage"]
                .as_str()
                .unwrap_or("Runtime exited without a response");
            finish_log.push_str(&platform_log(
                runtime,
                config,
                finished,
                "platform.fault",
                json!({"requestId":id,"errorType":error["errorType"],"errorMessage":message}),
                format!("{id} {message}\n"),
                true,
            ));
        }
        finish_log.push_str(&platform_log(
            runtime,
            config,
            finished,
            "platform.runtimeDone",
            json!({"requestId":id,"status":status,"metrics":{"durationMs":duration_ms}}),
            format!("END RequestId: {id}\n"),
            false,
        ));
        let billed =
            (duration_ms + if cold { runtime.init_duration_ms } else { 0.0 }).ceil() as u64;
        let mut metrics = json!({"durationMs":duration_ms,"billedDurationMs":billed,"memorySizeMB":config["MemorySize"]});
        let mut report = format!(
            "REPORT RequestId: {id}\tDuration: {duration_ms:.2} ms\tBilled Duration: {billed} ms\tMemory Size: {} MB",
            config["MemorySize"]
        );
        if (logs || self.logging_enabled())
            && let Some(memory) = self.memory_used(runtime).await
        {
            metrics["maxMemoryUsedMB"] = json!(memory);
            report.push_str(&format!("\tMax Memory Used: {memory} MB"));
        }
        if cold {
            metrics["initDurationMs"] = json!(runtime.init_duration_ms);
            report.push_str(&format!(
                "\tInit Duration: {:.2} ms",
                runtime.init_duration_ms
            ));
        }
        if output.failed {
            report.push_str(&format!("\tStatus: {status}"));
        }
        report.push('\n');
        finish_log.push_str(&platform_log(
            runtime,
            config,
            finished,
            "platform.report",
            json!({"requestId":id,"status":status,"metrics":metrics}),
            report,
            false,
        ));
        if logs {
            let application = self
                .output_logs(runtime, if cold { None } else { Some(&started) })
                .await;
            output.logs = start_log.into_bytes();
            output.logs.extend(application);
            output.logs.extend(finish_log.as_bytes());
            trim_tail(&mut output.logs);
        }
        #[cfg(any(feature = "logs", feature = "discovery"))]
        if let Some(source) = &runtime.source
            && let Err(error) = source.sync(false).await
        {
            tracing::warn!(%error,"Lambda log delivery will retry");
        }
        #[cfg(target_os = "linux")]
        if let Some(native) = &runtime.native {
            #[cfg(any(feature = "logs", feature = "discovery"))]
            let checkpoint = runtime
                .source
                .as_ref()
                .and_then(|source| source.native_checkpoint().ok())
                .unwrap_or(if self.logging_enabled() { 0 } else { u64::MAX });
            #[cfg(not(any(feature = "logs", feature = "discovery")))]
            let checkpoint = u64::MAX;
            if let Err(error) = native.reclaim_logs(checkpoint) {
                tracing::warn!(%error, "Could not reclaim delivered native Lambda log bytes");
            }
        }
        // A timeout leaves the runtime busy; never send the next event to it.
        if terminated {
            self.stop(slot.take().expect("runtime")).await;
        }
        Ok(output)
    }
    async fn start(
        &self,
        ctx: &Context,
        config: &Value,
        code: &[u8],
        provisioned: bool,
    ) -> Result<Running, Error> {
        let listener = tokio::net::TcpListener::bind(SocketAddr::new(self.bind, 0))
            .await
            .map_err(|e| Error::internal(e.to_string()))?;
        let address = listener
            .local_addr()
            .map_err(|e| Error::internal(e.to_string()))?;
        let (sender, queue) = mpsc::channel(1);
        let state = Arc::new(RuntimeState {
            queue: Mutex::new(queue),
            active: StdMutex::new(None),
            failure: StdMutex::new(None),
            ready: Notify::new(),
        });
        let router = axum::Router::new()
            .fallback(runtime_api)
            .layer(axum::extract::DefaultBodyLimit::max(7 * 1024 * 1024))
            .with_state(state.clone());
        let server = tokio::spawn(async move {
            if let Err(error) = axum::serve(listener, router).await {
                tracing::error!(%error,"Lambda Runtime API failed");
            }
        });
        let execution_id = uuid::Uuid::new_v4().simple().to_string();
        let name = format!("aws-emulated-lambda-{execution_id}");
        let function = config["FunctionName"].as_str().expect("name");
        let default_group = format!("/aws/lambda/{function}");
        let log_group = config["LoggingConfig"]["LogGroup"]
            .as_str()
            .unwrap_or(&default_group)
            .to_owned();
        let log_stream = format!(
            "{}/{}[{}]{execution_id}",
            chrono::Utc::now().format("%Y/%m/%d"),
            if log_group == default_group {
                ""
            } else {
                function
            },
            config["Version"].as_str().expect("version")
        );
        let mut running = Running {
            container: false,
            credentials: None,
            native: None,
            name: name.clone(),
            revision: config["RevisionId"].as_str().expect("revision").into(),
            state,
            sender,
            server,
            init_duration_ms: 0.0,
            last_used: std::time::Instant::now(),
            #[cfg(any(feature = "logs", feature = "discovery"))]
            source: None,
            #[cfg(any(feature = "logs", feature = "discovery"))]
            collector: None,
        };
        let mut stopping = self.stopping.subscribe();
        let result = tokio::select! {
            biased;
            _ = stopping.wait_for(|stopping| *stopping) => Err(conflict("Lambda executor is stopping")),
            result = async {
            let image_package = config["PackageType"] == "Image";
            let runtime = config["Runtime"].as_str().unwrap_or_default();
            let native_image = image_package && !self.docker_zip && self.image_vm.is_some();
            let host = if native_image && (self.host == "localhost" || self.host.parse::<IpAddr>().is_ok_and(|ip|ip.is_loopback())) {"10.0.2.2"} else {&self.host};
            let deployment: Value = if image_package {serde_json::from_slice(code)?} else {Value::Null};
            let mut endpoint = url::Url::parse(&ctx.endpoint).map_err(|_| invalid("Invalid emulator endpoint"))?;
            if endpoint.host_str().is_some_and(|h| h=="localhost" || h.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())) { endpoint.set_host(Some(host)).map_err(|_| invalid("Invalid Lambda runtime host"))?; }
            let mut env = BTreeMap::from([
                ("AWS_LAMBDA_RUNTIME_API".to_string(),format!("{}:{}",host,address.port())),
                ("AWS_LAMBDA_INITIALIZATION_TYPE".into(),if provisioned {"provisioned-concurrency"}else{"on-demand"}.into()),
                ("AWS_LAMBDA_FUNCTION_NAME".into(),config["FunctionName"].as_str().expect("name").into()),
                ("AWS_LAMBDA_FUNCTION_VERSION".into(),config["Version"].as_str().expect("version").into()),
                ("AWS_LAMBDA_FUNCTION_MEMORY_SIZE".into(),config["MemorySize"].to_string()),
                ("AWS_LAMBDA_LOG_GROUP_NAME".into(),log_group.clone()),
                ("AWS_LAMBDA_LOG_STREAM_NAME".into(),log_stream.clone()),
                ("AWS_LAMBDA_LOG_FORMAT".into(),config["LoggingConfig"]["LogFormat"].as_str().unwrap_or("Text").into()),
                ("AWS_REGION".into(),ctx.region.clone()),("AWS_DEFAULT_REGION".into(),ctx.region.clone()),
                ("AWS_ACCESS_KEY_ID".into(),ctx.account.clone()),("AWS_SECRET_ACCESS_KEY".into(),"test".into()),
                ("AWS_ENDPOINT_URL".into(),endpoint.as_str().trim_end_matches('/').into()),
            ]);
            #[cfg(feature = "discovery")]
            if config["Environment"]["Variables"].get("AWS_ENDPOINT_URL").is_none()
                && let Some(services) = &self.services
            {
                env.extend(services.environment(endpoint.as_str())?);
            }
            if !image_package { env.insert("AWS_EXECUTION_ENV".into(),format!("AWS_Lambda_{runtime}")); }
            if let Some(level)=config["LoggingConfig"]["ApplicationLogLevel"].as_str() {env.insert("AWS_LAMBDA_LOG_LEVEL".into(),level.into());}
            if let Some(vars) = config["Environment"]["Variables"].as_object() { for (key,value) in vars { env.insert(key.clone(),value.as_str().expect("environment string").into()); } }
            running.credentials=self.execution_credentials(ctx,config,&execution_id,&mut env).await?;
            let initializing;
            if native_image || (!image_package && !self.docker_zip) {
                initializing=std::time::Instant::now();
                if native_image {
                    #[cfg(all(target_os="linux",any(feature="ecr",feature="discovery")))]
                    { running.native=Some(tokio::time::timeout(Duration::from_secs(300),vm::start(self,&name,config,&deployment,env)).await.map_err(|_|Error::internal("Native image preparation timed out"))??); }
                    #[cfg(not(all(target_os="linux",any(feature="ecr",feature="discovery"))))]
                    return Err(Error::unsupported("Native image execution requires Linux and local or discovered ECR"));
                } else {
                    let layer_codes = { let db=self.store.lock()?; layers::archives(&db,ctx,config)? };
                    running.native=Some(native::Process::start(&self.native_root,&name,config,code,layer_codes,env).await?);
                }
                #[cfg(any(feature="logs", feature="discovery"))]
                if self.logging_enabled() {running.source=Some(logs::Source::register(self.docker.clone(),self.store.clone(),running.native.as_ref().expect("native runtime").directory.join("output.log").display().to_string(),ctx.clone(),log_group.clone(),log_stream.clone(),"lambda_native_log_sources",self.discovered_logs)?);}
            } else {
            let image = if image_package { image::load(&self.docker,&self.store,&deployment,&self.owner,&self.images,
                #[cfg(feature="discovery")] self.services.as_ref(),
            ).await? }
                else if let Some(version) = runtime.strip_prefix("python") { format!("public.ecr.aws/lambda/python:{version}") } else { format!("public.ecr.aws/lambda/nodejs:{}",runtime.trim_start_matches("nodejs").trim_end_matches(".x")) };
            let mut args = vec!["create".into(),"--name".into(),name.clone(),"--label".into(),format!("aws-emulated.lambda.owner={}",self.owner),"--network".into(),"host".into(),"--user".into(),
                "1000:1000".into(),"--tmpfs".into(),format!("/tmp:rw,nosuid,size={}m",config["EphemeralStorage"]["Size"]),"--memory".into(),format!("{}m",config["MemorySize"]),"--memory-swap".into(),format!("{}m",config["MemorySize"]),"--log-driver".into(),"local".into(),"--log-opt".into(),"max-size=1m".into(),"--log-opt".into(),"max-file=2".into()];
            for (key,value) in env { args.extend(["--env".into(),format!("{key}={value}")]); }
            if image_package {
                let (entry,command)=image::command(&deployment,config)?;
                args.extend(["--read-only".into(),"--platform".into(),"linux/amd64".into(),"--entrypoint".into(),entry]);
                if let Some(directory)=config["ImageConfigResponse"]["ImageConfig"]["WorkingDirectory"].as_str().filter(|v|!v.is_empty()) {args.extend(["--workdir".into(),directory.into()]);}
                args.push(image);
                args.extend(command);
            } else {args.extend([image,config["Handler"].as_str().expect("handler").into()]);}
            running.container=true;
            self.command(&args,None,300).await?;
            #[cfg(any(feature="logs", feature="discovery"))]
            if self.logging_enabled() {running.source=Some(logs::Source::register(self.docker.clone(),self.store.clone(),name.clone(),ctx.clone(),log_group.clone(),log_stream.clone(),"lambda_log_sources",self.discovered_logs)?);}
            if !image_package {
            self.command(&["cp".into(),"-".into(),format!("{name}:/var/task")],Some(code::archive(code)?),60).await?;
            let layer_codes = { let db = self.store.lock()?; layers::archives(&db,ctx,config)? };
            for layer in layer_codes {
                self.command(&["cp".into(),"-".into(),format!("{name}:/opt")],Some(code::archive(&layer)?),60).await?;
            }
            }
            initializing=std::time::Instant::now();
            self.command(&["start".into(),name.clone()],None,30).await?;
            }
            #[cfg(any(feature="logs", feature="discovery"))]
            if let Some(source) = &running.source {running.collector=Some(source.follow());}
            let ready=running.state.ready.notified();
            tokio::pin!(ready);
            let deadline=tokio::time::sleep(Duration::from_secs(60));
            tokio::pin!(deadline);
            loop {
                tokio::select! {
                    _=&mut ready=>break,
                    _=&mut deadline=>return Err(Error::internal("Lambda runtime did not connect within 60 seconds; check --lambda-runtime-host")),
                    _=tokio::time::sleep(Duration::from_millis(250))=>{
                        if self.running_state(&running).await?["Running"]!=true {
                            if running.state.failure.lock().expect("runtime failure").is_some() { break; }
                            let logs=self.output_logs(&running,None).await;
                            return Err(Error::internal(format!("Lambda runtime failed to start: {}",String::from_utf8_lossy(&logs))));
                        }
                    }
                }
            }
            running.init_duration_ms=initializing.elapsed().as_secs_f64()*1000.0;
            Ok::<_,Error>(())
            } => result,
        };
        match result {
            Ok(()) => Ok(running),
            Err(error) => {
                self.stop(running).await;
                Err(error)
            }
        }
    }
    async fn memory_used(&self, running: &Running) -> Option<u64> {
        if let Some(native) = &running.native {
            return native.memory_used().await;
        }
        let name = &running.name;
        let result=self.command(&["exec".into(),name.clone(),"sh".into(),"-c".into(),"cat /sys/fs/cgroup/memory.peak 2>/dev/null || cat /sys/fs/cgroup/memory/memory.max_usage_in_bytes".into()],None,10).await.ok()?;
        let bytes = String::from_utf8_lossy(&result.stdout)
            .trim()
            .parse::<u64>()
            .ok()?;
        Some(bytes.div_ceil(1024 * 1024))
    }
    async fn logs(&self, name: &str, since: Option<&str>) -> Vec<u8> {
        let mut args = vec!["logs".into(), "--tail".into(), "1000".into()];
        if let Some(since) = since {
            args.extend(["--since".into(), since.into()]);
        }
        args.push(name.into());
        match self.command(&args, None, 10).await {
            Ok(mut result) => {
                result.stdout.extend(result.stderr);
                let start = result.stdout.len().saturating_sub(4096);
                result.stdout[start..].to_vec()
            }
            Err(error) => {
                tracing::warn!(%error,"Unable to read Lambda logs");
                Vec::new()
            }
        }
    }
    async fn stop(&self, mut running: Running) {
        if let Some(native) = &running.native {
            native.stop().await;
        }
        running.credentials.take();
        #[cfg(any(feature = "logs", feature = "discovery"))]
        {
            if let Some(task) = running.collector.take() {
                task.abort();
                let _ = task.await;
            }
            if let Some(source) = &running.source
                && if running.native.is_some() {
                    if let Err(error) = source.sync(true).await {
                        tracing::warn!(%error,"Keeping native Lambda files for log recovery");
                        true
                    } else {
                        false
                    }
                } else {
                    !self.flush_logs(&running.name, source).await
                }
            {
                running.server.abort();
                let _ = (&mut running.server).await;
                return;
            }
        }
        running.server.abort();
        let _ = (&mut running.server).await;
        #[cfg(any(feature = "logs", feature = "discovery"))]
        if running.native.is_some()
            && let Some(source) = &running.source
            && let Err(error) = source.forget()
        {
            tracing::warn!(%error,"Keeping native Lambda files until log checkpoint removal succeeds");
            return;
        }
        let removed = if let Some(native) = &running.native {
            std::fs::remove_dir_all(&native.directory).map_err(|e| Error::internal(e.to_string()))
        } else if running.container {
            self.command(&["rm".into(), "-f".into(), running.name.clone()], None, 30)
                .await
                .map(|_| ())
        } else { Ok(()) };
        if let Err(error) = &removed {
            tracing::warn!(%error,"Unable to remove Lambda runtime");
        }
        #[cfg(any(feature = "logs", feature = "discovery"))]
        if removed.is_ok()
            && running.native.is_none()
            && let Some(source) = &running.source
            && let Err(error) = source.forget()
        {
            tracing::warn!(%error,"Unable to remove Lambda log checkpoint");
        }
    }
    pub(super) async fn invalidate(&self, ctx: &Context, name: &str, version: Option<&str>) {
        self.invalidate_provisioned(ctx, name, version).await;
        let prefix = format!("{}:{}:{name}:", ctx.account, ctx.region);
        self.pollers.lock().expect("poller credentials").retain(|key, _| {
            !(key.starts_with(&prefix) && version.is_none_or(|v| key[prefix.len()..] == *v))
        });
        let slots = self
            .functions
            .lock()
            .await
            .iter()
            .filter(|(key, _)| {
                key.starts_with(&prefix) && version.is_none_or(|v| key[prefix.len()..] == *v)
            })
            .flat_map(|(_, slots)| slots.iter().cloned())
            .collect::<Vec<_>>();
        for slot in slots {
            if let Ok(mut guard) = slot.try_lock()
                && let Some(running) = guard.take()
            {
                self.stop(running).await;
            }
        }
    }
    pub async fn stop_all(&self) {
        self.stopping.send_replace(true);
        self.pollers.lock().expect("poller credentials").clear();
        self.stop_provisioned().await;
        let slots = self
            .functions
            .lock()
            .await
            .values()
            .flat_map(|slots| slots.iter().cloned())
            .collect::<Vec<_>>();
        for slot in slots {
            if let Some(running) = slot.lock().await.take() {
                self.stop(running).await;
            }
        }
        if let Err(error) = self.cleanup_native().await {
            tracing::warn!(%error,"Native Lambda files retained for log recovery");
        }
        if let Err(error)=self.release_runtime_credentials().await {
            tracing::warn!(%error,"Lambda credential release will retry after restart");
        }
        // Also catch containers whose startup task was cancelled before registration.
        if self.recovered.get().is_some()
            && let Err(error) = self.remove_owned().await
        {
            tracing::warn!(%error,"Unable to remove interrupted Lambda runtimes");
        }
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.server.abort();
        #[cfg(any(feature = "logs", feature = "discovery"))]
        if let Some(task) = &self.collector {
            task.abort();
        }
    }
}

fn trim_tail(logs: &mut Vec<u8>) {
    let count = logs.len().saturating_sub(4096);
    logs.drain(..count);
}
#[allow(clippy::too_many_arguments)]
fn platform_log(
    running: &Running,
    config: &Value,
    timestamp: i64,
    kind: &str,
    record: Value,
    text: String,
    error: bool,
) -> String {
    if config["LoggingConfig"]["SystemLogLevel"] == "WARN" && !error {
        return String::new();
    }
    let message = if config["LoggingConfig"]["LogFormat"] == "JSON" {
        format!(
            "{}\n",
            json!({"time":chrono::DateTime::from_timestamp_millis(timestamp).expect("timestamp").to_rfc3339_opts(chrono::SecondsFormat::Millis,true),"type":kind,"record":record})
        )
    } else {
        text
    };
    #[cfg(any(feature = "logs", feature = "discovery"))]
    if let Some(source) = &running.source
        && let Err(error) = source.event(timestamp, &message)
    {
        tracing::warn!(%error,"Unable to publish Lambda platform log");
    }
    #[cfg(not(any(feature = "logs", feature = "discovery")))]
    let _ = running;
    message
}

pub(super) fn failure_output(kind: &str, message: &str, id: &str) -> Output {
    Output {
        body: serde_json::to_vec(&json!({"errorType":kind,"errorMessage":message,"requestId":id}))
            .expect("error JSON")
            .into(),
        failed: true,
        logs: Vec::new(),
    }
}

async fn runtime_api(
    axum::extract::State(state): axum::extract::State<Arc<RuntimeState>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: axum::body::Body,
) -> Response {
    let path = uri.path();
    if method == Method::GET && path == "/2018-06-01/runtime/invocation/next" {
        state.ready.notify_one();
        let Some(invocation) = state.queue.lock().await.recv().await else {
            return StatusCode::GONE.into_response();
        };
        let id = invocation.id.clone();
        *state.active.lock().expect("active invocation") = Some((id.clone(), invocation.reply));
        let mut response =
            ([("content-type", "application/json")], invocation.payload).into_response();
        for (key, value) in [
            ("lambda-runtime-aws-request-id", id),
            (
                "lambda-runtime-deadline-ms",
                invocation.deadline.to_string(),
            ),
            ("lambda-runtime-invoked-function-arn", invocation.arn),
        ] {
            response
                .headers_mut()
                .insert(key, value.parse().expect("runtime header"));
        }
        if let Some(context) = invocation.client_context {
            response.headers_mut().insert(
                "lambda-runtime-client-context",
                context.parse().expect("validated client context"),
            );
        }
        return response;
    }
    if method == Method::POST && path == "/2018-06-01/runtime/init/error" {
        let Ok(body) = axum::body::to_bytes(body, 7 * 1024 * 1024).await else {
            return StatusCode::PAYLOAD_TOO_LARGE.into_response();
        };
        *state.failure.lock().expect("runtime failure") = Some(Output {
            body,
            failed: true,
            logs: Vec::new(),
        });
        state.ready.notify_one();
        return (StatusCode::ACCEPTED, axum::Json(json!({}))).into_response();
    }
    if method == Method::POST
        && let Some(suffix) = path.strip_prefix("/2018-06-01/runtime/invocation/")
        && let Some((id, action)) = suffix.split_once('/')
        && matches!(action, "response" | "error")
    {
        let reply = {
            let mut active = state.active.lock().expect("active invocation");
            if active.as_ref().is_none_or(|(expected, _)| expected != id) {
                return StatusCode::BAD_REQUEST.into_response();
            }
            active.take().expect("active invocation").1
        };
        let output = if action == "response"
            && headers
                .get("lambda-runtime-function-response-mode")
                .is_some_and(|v| v == "streaming")
        {
            streaming::receive(body, &headers, reply.stream, id).await
        } else {
            match axum::body::to_bytes(body, 6 * 1024 * 1024).await {
                Ok(body) => Output {
                    body,
                    failed: action == "error",
                    logs: Vec::new(),
                },
                Err(_) => failure_output(
                    "Runtime.InvalidResponse",
                    "Response exceeds the 6 MiB synchronous limit",
                    id,
                ),
            }
        };
        let _ = reply.result.send(output);
        return (StatusCode::ACCEPTED, axum::Json(json!({}))).into_response();
    }
    StatusCode::NOT_FOUND.into_response()
}
