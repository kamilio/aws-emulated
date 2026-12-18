//! Nonblocking health probes for installed programs, with task-owned lifetimes.
use super::*;

pub(super) struct Check {
    command: Command,
    probe: Option<Probe>,
    started: Instant,
    next: Instant,
    interval: Duration,
    timeout: Duration,
    start_period: Duration,
    retries: u64,
    failures: u64,
    grace_complete: bool,
    status: &'static str,
}
struct Probe { worker: tokio::task::JoinHandle<()>, result: tokio::sync::oneshot::Receiver<(bool,Instant)>, pid: u32, start_time: Option<String>, started: Instant }
impl Drop for Probe {
    fn drop(&mut self) { if !self.worker.is_finished() { self.worker.abort(); kill_session(self.pid); } }
}
impl Check {
    pub(super) fn new(container: &Value, runtime: &Command, root: &Path) -> Result<Option<Self>, Error> {
        let Some(check) = container.get("healthCheck") else { return Ok(None); };
        let args = check["command"].as_array().expect("validated health command");
        let mut command = if args[0] == "CMD-SHELL" {
            let mut command = Command::new("/bin/sh");
            command.arg("-c").arg(mounts::value(container, &args[1..].iter().map(|arg|arg.as_str().unwrap()).collect::<Vec<_>>().join(" "), root)?);
            command
        } else {
            let mut command = Command::new(mounts::value(container,args[1].as_str().unwrap(),root)?);
            for arg in &args[2..] { command.arg(mounts::value(container,arg.as_str().unwrap(),root)?); }
            command
        };
        command.env_clear();
        for (key,value) in runtime.as_std().get_envs() {
            if let Some(value) = value { command.env(key,value); }
        }
        if let Some(directory) = runtime.as_std().get_current_dir() { command.current_dir(directory); }
        command.stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null()).kill_on_drop(true);
        session(&mut command);
        let started = Instant::now();
        let interval = Duration::from_secs(check["interval"].as_u64().unwrap_or(30));
        Ok(Some(Self { command, probe: None, started, next: started+interval, interval,
            timeout:Duration::from_secs(check["timeout"].as_u64().unwrap_or(5)),
            start_period:Duration::from_secs(check["startPeriod"].as_u64().unwrap_or(0)),
            retries:check["retries"].as_u64().unwrap_or(3), failures:0, grace_complete:false, status:"UNKNOWN" }))
    }
    fn result(&mut self, success: bool, started: Instant, finished: Instant) {
        if success { self.failures=0; self.status="HEALTHY"; self.grace_complete=true; }
        else if self.grace_complete || started.duration_since(self.started) >= self.start_period {
            self.failures+=1;
            if self.failures >= self.retries { self.status="UNHEALTHY"; }
        }
        self.next=finished+self.interval;
    }
    pub(super) fn tick(&mut self) -> &'static str {
        if let Some(probe)=&mut self.probe {
            let result = match probe.result.try_recv() {
                Ok(result)=>Some(result),
                Err(tokio::sync::oneshot::error::TryRecvError::Empty)=>None,
                Err(tokio::sync::oneshot::error::TryRecvError::Closed)=>Some((false,Instant::now())),
            };
            if let Some((success,finished))=result {
                let started=probe.started;
                self.probe=None;
                self.result(success,started,finished);
            }
        }
        if self.probe.is_none() && Instant::now()>=self.next {
            let started=Instant::now();
            match self.command.spawn() {
                Ok(mut child)=> {
                    let pid=child.id().expect("spawned health probe PID");
                    let start_time=start_time(pid);
                    let timeout=self.timeout;
                    let (sender,result)=tokio::sync::oneshot::channel();
                    let worker=tokio::spawn(async move {
                        let success=matches!(tokio::time::timeout(timeout,child.wait()).await,Ok(Ok(status)) if status.success());
                        kill_session(pid);
                        let _=sender.send((success,Instant::now()));
                    });
                    self.probe=Some(Probe {worker,result,pid,start_time,started});
                }
                Err(_)=>self.result(false,started,Instant::now()),
            }
        }
        self.status
    }
    pub(super) fn pid(&self) -> Option<u32> { self.probe.as_ref().map(|probe|probe.pid) }
    pub(super) fn start_time(&self) -> Option<&str> { self.probe.as_ref().and_then(|probe|probe.start_time.as_deref()) }
}

// Local Express services use a direct HTTP target instead of a managed ALB.
// Dropping the process cancels any outstanding request.
pub(super) struct Express {
    client: reqwest::Client,
    url: String,
    pending: tokio::task::JoinSet<bool>,
    next: Instant,
    failures: u8,
}

impl Express {
    pub(super) fn new(url: &str) -> Result<Self, Error> {
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(2))
            .build()
            .map_err(|e| Error::internal(e.to_string()))?;
        Ok(Self {
            client,
            url: url.to_owned(),
            pending: tokio::task::JoinSet::new(),
            next: Instant::now() + Duration::from_secs(1),
            failures: 0,
        })
    }

    pub(super) fn tick(&mut self) -> Option<&'static str> {
        if let Some(result) = self.pending.try_join_next() {
            self.next = Instant::now() + Duration::from_secs(1);
            if matches!(result, Ok(true)) {
                self.failures = 0;
                return Some("HEALTHY");
            }
            self.failures = self.failures.saturating_add(1);
            return (self.failures >= 2).then_some("UNHEALTHY");
        }
        if self.pending.is_empty() && Instant::now() >= self.next {
            let request = self.client.get(&self.url);
            self.pending.spawn(async move {
                request
                    .send()
                    .await
                    .is_ok_and(|r| r.status() == reqwest::StatusCode::OK)
            });
        }
        None
    }
}
