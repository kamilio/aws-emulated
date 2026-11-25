use super::*;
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
    sync::{Mutex, Notify, mpsc, oneshot},
    task::JoinHandle,
};

/// Official Lambda runtime containers. Docker is contacted only for invocation.
/// Containers use the Linux daemon's host network and call a per-runtime Rust API.
pub struct Runtimes {
    docker: PathBuf,
    host: String,
    bind: IpAddr,
    owner: String,
    recovered: tokio::sync::OnceCell<()>,
    functions: Mutex<BTreeMap<String, Arc<Mutex<Option<Running>>>>>,
}

struct Running {
    name: String,
    revision: String,
    state: Arc<RuntimeState>,
    sender: mpsc::Sender<Invocation>,
    server: JoinHandle<()>,
}
struct RuntimeState {
    queue: Mutex<mpsc::Receiver<Invocation>>,
    active: StdMutex<Option<(String, oneshot::Sender<Output>)>>,
    failure: StdMutex<Option<Output>>,
    ready: Notify,
}
struct Invocation {
    id: String,
    arn: String,
    payload: Bytes,
    client_context: Option<String>,
    deadline: u128,
    result: oneshot::Sender<Output>,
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
    ) -> Result<Self, Box<dyn std::error::Error>> {
        if host.is_empty() || host.contains(['/', '\n', '\r']) {
            return Err("Invalid Lambda runtime host".into());
        }
        let path = std::fs::canonicalize(database)?;
        Ok(Self {
            docker,
            host,
            bind,
            owner: format!("{:x}", Sha256::digest(path.as_os_str().as_encoded_bytes())),
            recovered: tokio::sync::OnceCell::new(),
            functions: Mutex::new(BTreeMap::new()),
        })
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
                    "-aq".into(),
                    "--filter".into(),
                    format!("label=aws-emulated.lambda.owner={}", self.owner),
                ],
                None,
                30,
            )
            .await?;
        for id in String::from_utf8_lossy(&output.stdout).split_whitespace() {
            self.command(&["rm".into(), "-f".into(), id.into()], None, 30)
                .await?;
        }
        Ok(())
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
    ) -> Result<Output, Error> {
        self.recover().await?;
        let key = format!(
            "{}:{}:{}:{}",
            ctx.account,
            ctx.region,
            config["FunctionName"].as_str().expect("name"),
            config["Version"].as_str().expect("version")
        );
        let slot = self
            .functions
            .lock()
            .await
            .entry(key)
            .or_insert_with(|| Arc::new(Mutex::new(None)))
            .clone();
        let mut slot = slot.lock().await;
        if slot
            .as_ref()
            .is_some_and(|r| r.revision != config["RevisionId"].as_str().expect("revision"))
        {
            self.stop(slot.take().expect("runtime")).await;
        }
        if let Some(runtime) = slot.as_ref() {
            match self.container_state(&runtime.name).await {
                Ok(state) if state["Running"] == true => {}
                _ => self.stop(slot.take().expect("runtime")).await,
            }
        }
        if slot.is_none() {
            *slot = Some(self.start(ctx, config, code).await?);
        }
        let runtime = slot.as_ref().expect("runtime");
        let failure = runtime
            .state
            .failure
            .lock()
            .expect("runtime failure")
            .clone();
        if let Some(mut output) = failure {
            if logs {
                output.logs = self.logs(&runtime.name, None).await;
            }
            self.stop(slot.take().expect("runtime")).await;
            return Ok(output);
        }
        // Docker may run on another machine. Use its clock for the Runtime API
        // deadline and log cursor; enforce duration independently with Tokio.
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
        let now: i64 = String::from_utf8_lossy(&clock.stdout)
            .trim()
            .parse()
            .map_err(|_| Error::internal("Unable to read runtime clock"))?;
        let started = chrono::DateTime::from_timestamp_millis(now)
            .ok_or_else(|| Error::internal("Invalid runtime clock"))?
            .to_rfc3339();
        let timeout = config["Timeout"].as_u64().expect("timeout");
        let id = request_id.to_owned();
        let (result, receiver) = oneshot::channel();
        runtime
            .sender
            .send(Invocation {
                id: id.clone(),
                arn: config["FunctionArn"].as_str().expect("ARN").into(),
                payload,
                client_context,
                deadline: now as u128 + u128::from(timeout) * 1000,
                result,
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
                    let state=self.container_state(&runtime.name).await;
                    match state {
                        Ok(state) if state["Running"]==true=>{},
                        Ok(state)=>{ terminated=true;break if state["OOMKilled"]==true { failure_output("Runtime.OutOfMemory","Runtime exceeded its memory limit",&id) } else { failure_output("Runtime.ExitError","Runtime exited without a response",&id) }; },
                        Err(error)=>{ self.stop(slot.take().expect("runtime")).await;return Err(error); }
                    }
                }
            }
        };
        if logs {
            output.logs = self.logs(&runtime.name, Some(&started)).await;
        }
        // A timeout leaves the runtime busy; never send the next event to it.
        if terminated {
            self.stop(slot.take().expect("runtime")).await;
        }
        Ok(output)
    }
    async fn start(&self, ctx: &Context, config: &Value, code: &[u8]) -> Result<Running, Error> {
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
        let name = format!("aws-emulated-lambda-{}", uuid::Uuid::new_v4().simple());
        let running = Running {
            name: name.clone(),
            revision: config["RevisionId"].as_str().expect("revision").into(),
            state,
            sender,
            server,
        };
        let result = async {
            let runtime = config["Runtime"].as_str().expect("runtime");
            let image = if let Some(version) = runtime.strip_prefix("python") { format!("public.ecr.aws/lambda/python:{version}") } else { format!("public.ecr.aws/lambda/nodejs:{}",runtime.trim_start_matches("nodejs").trim_end_matches(".x")) };
            let mut endpoint = url::Url::parse(&ctx.endpoint).map_err(|_| invalid("Invalid emulator endpoint"))?;
            if endpoint.host_str().is_some_and(|h| h=="localhost" || h.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())) { endpoint.set_host(Some(&self.host)).map_err(|_| invalid("Invalid Lambda runtime host"))?; }
            let mut env = BTreeMap::from([
                ("AWS_LAMBDA_RUNTIME_API".to_string(),format!("{}:{}",self.host,address.port())),
                ("AWS_LAMBDA_FUNCTION_NAME".into(),config["FunctionName"].as_str().expect("name").into()),
                ("AWS_LAMBDA_FUNCTION_VERSION".into(),config["Version"].as_str().expect("version").into()),
                ("AWS_LAMBDA_FUNCTION_MEMORY_SIZE".into(),config["MemorySize"].to_string()),
                ("AWS_LAMBDA_LOG_GROUP_NAME".into(),format!("/aws/lambda/{}",config["FunctionName"].as_str().expect("name"))),
                ("AWS_LAMBDA_LOG_STREAM_NAME".into(),format!("{}-{}",chrono::Utc::now().format("%Y/%m/%d"),name)),
                ("AWS_EXECUTION_ENV".into(),format!("AWS_Lambda_{runtime}")),
                ("AWS_REGION".into(),ctx.region.clone()),("AWS_DEFAULT_REGION".into(),ctx.region.clone()),
                ("AWS_ACCESS_KEY_ID".into(),ctx.account.clone()),("AWS_SECRET_ACCESS_KEY".into(),"local".into()),
                ("AWS_ENDPOINT_URL".into(),endpoint.as_str().trim_end_matches('/').into()),
            ]);
            if let Some(vars) = config["Environment"]["Variables"].as_object() { for (key,value) in vars { env.insert(key.clone(),value.as_str().expect("environment string").into()); } }
            let mut args = vec!["create".into(),"--name".into(),name.clone(),"--label".into(),format!("aws-emulated.lambda.owner={}",self.owner),"--network".into(),"host".into(),"--user".into(),
                "1000:1000".into(),"--tmpfs".into(),"/tmp:rw,nosuid,size=512m".into(),"--memory".into(),format!("{}m",config["MemorySize"]),"--memory-swap".into(),format!("{}m",config["MemorySize"]),"--log-driver".into(),"local".into(),"--log-opt".into(),"max-size=1m".into(),"--log-opt".into(),"max-file=2".into()];
            for (key,value) in env { args.extend(["--env".into(),format!("{key}={value}")]); }
            args.extend([image,config["Handler"].as_str().expect("handler").into()]);
            self.command(&args,None,300).await?;
            self.command(&["cp".into(),"-".into(),format!("{name}:/var/task")],Some(code::archive(code)?),60).await?;
            self.command(&["start".into(),name.clone()],None,30).await?;
            let ready=running.state.ready.notified();
            tokio::pin!(ready);
            let deadline=tokio::time::sleep(Duration::from_secs(60));
            tokio::pin!(deadline);
            loop {
                tokio::select! {
                    _=&mut ready=>break,
                    _=&mut deadline=>return Err(Error::internal("Lambda runtime did not connect within 60 seconds; check --lambda-runtime-host")),
                    _=tokio::time::sleep(Duration::from_millis(250))=>{
                        if self.container_state(&name).await?["Running"]!=true {
                            if running.state.failure.lock().expect("runtime failure").is_some() { break; }
                            let logs=self.logs(&name,None).await;
                            return Err(Error::internal(format!("Lambda runtime failed to start: {}",String::from_utf8_lossy(&logs))));
                        }
                    }
                }
            }
            Ok::<_,Error>(())
        }.await;
        match result {
            Ok(()) => Ok(running),
            Err(error) => {
                self.stop(running).await;
                Err(error)
            }
        }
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
        running.server.abort();
        let _ = (&mut running.server).await;
        if let Err(error) = self
            .command(&["rm".into(), "-f".into(), running.name.clone()], None, 30)
            .await
        {
            tracing::warn!(%error,"Unable to remove Lambda container");
        }
    }
    pub(super) async fn invalidate(&self, ctx: &Context, name: &str, version: Option<&str>) {
        let prefix = format!("{}:{}:{name}:", ctx.account, ctx.region);
        let slots = self
            .functions
            .lock()
            .await
            .iter()
            .filter(|(key, _)| {
                key.starts_with(&prefix) && version.is_none_or(|v| key[prefix.len()..] == *v)
            })
            .map(|(_, slot)| slot.clone())
            .collect::<Vec<_>>();
        for slot in slots {
            if let Some(running) = slot.lock().await.take() {
                self.stop(running).await;
            }
        }
    }
    pub async fn stop_all(&self) {
        let slots = self
            .functions
            .lock()
            .await
            .values()
            .cloned()
            .collect::<Vec<_>>();
        for slot in slots {
            if let Some(running) = slot.lock().await.take() {
                self.stop(running).await;
            }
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
    }
}

fn failure_output(kind: &str, message: &str, id: &str) -> Output {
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
    body: Bytes,
) -> Response {
    let path = uri.path();
    if method == Method::GET && path == "/2018-06-01/runtime/invocation/next" {
        state.ready.notify_one();
        let Some(invocation) = state.queue.lock().await.recv().await else {
            return StatusCode::GONE.into_response();
        };
        let id = invocation.id.clone();
        *state.active.lock().expect("active invocation") = Some((id.clone(), invocation.result));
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
        let mut active = state.active.lock().expect("active invocation");
        if active.as_ref().is_none_or(|(expected, _)| expected != id) {
            return StatusCode::BAD_REQUEST.into_response();
        }
        let (_, sender) = active.take().expect("active invocation");
        let output = if body.len() > 6 * 1024 * 1024 {
            failure_output(
                "Runtime.InvalidResponse",
                "Response exceeds the 6 MiB synchronous limit",
                id,
            )
        } else {
            Output {
                body,
                failed: action == "error",
                logs: Vec::new(),
            }
        };
        let _ = sender.send(output);
        return (StatusCode::ACCEPTED, axum::Json(json!({}))).into_response();
    }
    StatusCode::NOT_FOUND.into_response()
}
