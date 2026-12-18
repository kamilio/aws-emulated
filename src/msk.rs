#[cfg(feature = "ec2")]
use crate::ec2::msk_network::validate_network;
use crate::{
    App,
    protocol::{Context, Error},
};
use axum::http::StatusCode;
use base64::Engine;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    fs::{self, File},
    net::{IpAddr, TcpListener},
    path::PathBuf,
    process::Stdio,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use tokio::process::{Child, Command};

pub(super) mod logging;
mod network;
mod role;
pub(super) mod metrics;
mod operations;
mod policy;
pub mod scram;
mod security;
mod serverless;
mod topics;
mod wire;

#[derive(Clone, Serialize, Deserialize)]
struct Broker {
    kafka: Option<u16>,
    backend: Option<u16>,
    kafka_tls: Option<u16>,
    backend_tls: Option<u16>,
    kafka_scram: Option<u16>,
    backend_scram: Option<u16>,
    kafka_iam: Option<u16>,
    backend_iam: Option<u16>,
    rpc: u16,
    admin: u16,
    #[serde(default, alias = "monitor")]
    control: Option<u16>,
}

struct BrokerProxies {
    count: Arc<AtomicUsize>,
    tasks: tokio::task::JoinSet<()>,
}

pub struct Brokers {
    executable: PathBuf,
    root: PathBuf,
    bind: IpAddr,
    host: String,
    children: Mutex<HashMap<String, Vec<Child>>>,
    tasks: Mutex<HashMap<String, tokio::task::JoinHandle<()>>>,
    proxies: Mutex<HashMap<String, BrokerProxies>>,
    http: reqwest::Client,
    stopping: tokio::sync::Mutex<()>,
    scram_changes: tokio::sync::Mutex<()>,
    services: Option<aws_mock::discovery::Discovery>,
}

impl Brokers {
    pub fn new(
        executable: PathBuf,
        root: PathBuf,
        bind: IpAddr,
        host: String,
        services: Option<aws_mock::discovery::Discovery>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        fs::create_dir_all(&root)?;
        Ok(Self {
            executable,
            services,
            bind,
            host,
            root: fs::canonicalize(root)?,
            children: Mutex::new(HashMap::new()),
            tasks: Mutex::new(HashMap::new()),
            proxies: Mutex::new(HashMap::new()),
            stopping: tokio::sync::Mutex::new(()),
            scram_changes: tokio::sync::Mutex::new(()),
            http: reqwest::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(3))
                .build()?,
        })
    }

    fn directory(&self, arn: &str) -> PathBuf {
        self.root
            .join(format!("{:x}", Sha256::digest(arn.as_bytes())))
    }

    async fn start(
        &self,
        store: &Arc<aws_mock::Store>,
        arn: &str,
        brokers: &[Broker],
        properties: &Value,
        info: &Value,
        existing: usize,
    ) -> Result<(), Error> {
        let properties = if info["clusterType"] == "SERVERLESS" {
            serverless::properties()
        } else {
            properties.clone()
        };
        let count = if existing == 0 {
            Arc::new(AtomicUsize::new(brokers.len()))
        } else {
            self.proxies
                .lock()
                .map_err(|_| runtime_error("Broker state lock poisoned"))?
                .get(arn)
                .map(|entry| Arc::clone(&entry.count))
                .ok_or_else(|| runtime_error("Existing broker listeners are unavailable"))?
        };
        let root = self.directory(arn);
        fs::create_dir_all(&root).map_err(runtime_error)?;
        let cluster_tls = info["encryptionInfo"]["encryptionInTransit"]["inCluster"]
            .as_bool()
            .unwrap_or(true);
        let tls = if cluster_tls
            || brokers
                .iter()
                .any(|b| b.kafka_tls.is_some() || b.kafka_scram.is_some() || b.kafka_iam.is_some())
        {
            aws_mock::tls::ensure_certificate(&self.root, &root, &self.host).await?;
            Some(tls_acceptor(&root)?)
        } else {
            None
        };
        let mut children = vec![];
        let mut proxies = tokio::task::JoinSet::new();
        for broker in brokers.iter().skip(existing) {
            for (port, backend, encrypted, iam) in [
                (broker.kafka, broker.backend, false, false),
                (broker.kafka_tls, broker.backend_tls, true, false),
                (broker.kafka_scram, broker.backend_scram, true, false),
                (broker.kafka_iam, broker.backend_iam, true, true),
            ] {
                let (port, backend) = match (port, backend) {
                    (Some(port), Some(backend)) => (port, backend),
                    (None, None) => continue,
                    _ => return Err(runtime_error("Incomplete Kafka listener state")),
                };
                let listener = tokio::net::TcpListener::bind((self.bind, port))
                    .await
                    .map_err(runtime_error)?;
                let count = Arc::clone(&count);
                let acceptor = if encrypted { tls.clone() } else { None };
                let iam = iam.then(|| {
                    crate::kafka::iam::Iam::new(Arc::clone(store), arn, &self.host, self.services.clone())
                });
                proxies.spawn(async move {
                    crate::kafka::serve(listener, backend, count, acceptor, iam).await;
                });
            }
        }
        for (index, broker) in brokers.iter().enumerate().skip(existing) {
            let directory = root.join(index.to_string());
            fs::create_dir_all(&directory).map_err(runtime_error)?;
            wait_for_broker_shutdown(&directory).await?;
            let configuration = directory.join("redpanda.yaml");
            let seeds = if index == 0 {
                json!([])
            } else {
                json!([{"host":{"address":"127.0.0.1","port":brokers[0].rpc}}])
            };
            let mut config = json!({"redpanda":{
                "data_directory":directory.join("data"),"node_id":index,"seed_servers":seeds,
                "rpc_server":{"address":"127.0.0.1","port":broker.rpc},
                "kafka_api":[],
                "advertised_kafka_api":[],
                "admin":[{"address":"127.0.0.1","port":broker.admin}],
                "developer_mode":true,"enable_metrics_reporter":false
            }});
            for (name, backend, port) in [
                ("plaintext", broker.backend, broker.kafka),
                ("tls", broker.backend_tls, broker.kafka_tls),
                ("scram", broker.backend_scram, broker.kafka_scram),
                ("iam", broker.backend_iam, broker.kafka_iam),
            ] {
                if let (Some(backend), Some(port)) = (backend, port) {
                    config["redpanda"]["kafka_api"]
                        .as_array_mut()
                        .expect("listeners")
                        .push(json!({"name":name,"address":"127.0.0.1","port":backend,"authentication_method":if name=="scram" {"sasl"} else {"none"}}));
                    config["redpanda"]["advertised_kafka_api"].as_array_mut().expect("listeners").push(json!({"name":name,"address":self.host.trim_matches(['[',']']),"port":port}));
                }
            }
            // This control listener is loopback-only and is never returned to AWS clients.
            if let Some(port) = broker.control {
                config["redpanda"]["kafka_api"].as_array_mut().expect("listeners").push(json!({"name":"control","address":"127.0.0.1","port":port,"authentication_method":"none"}));
                config["redpanda"]["advertised_kafka_api"]
                    .as_array_mut()
                    .expect("listeners")
                    .push(json!({"name":"control","address":"127.0.0.1","port":port}));
            }
            if cluster_tls {
                config["redpanda"]["rpc_server_tls"] = json!({"enabled":true,"require_client_auth":true,"key_file":root.join("server.key"),"cert_file":root.join("server.crt"),"truststore_file":self.root.join("ca.crt")});
            }
            fs::write(&configuration, serde_json::to_vec_pretty(&config)?)
                .map_err(runtime_error)?;
            match self.spawn_broker(&directory) {
                Ok(child) => children.push(child),
                Err(error) => {
                    stop_children(&mut children).await;
                    return Err(runtime_error(format!(
                        "Cannot start Redpanda at {}: {error}",
                        self.executable.display()
                    )));
                }
            }
        }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        let ready = loop {
            let failed = children
                .iter_mut()
                .any(|child| child.try_wait().ok().flatten().is_some());
            if failed {
                break Err(runtime_error(format!(
                    "Redpanda exited during startup; see {}",
                    root.display()
                )));
            }
            let mut ready = true;
            for ((index, broker), child) in brokers.iter().enumerate().skip(existing).zip(&children)
            {
                let pid = fs::read_to_string(root.join(index.to_string()).join("data/pid.lock"))
                    .ok()
                    .and_then(|value| value.trim().parse::<u32>().ok());
                if pid.is_none() || pid != child.id() {
                    ready = false;
                    break;
                }
                let response = self
                    .http
                    .get(format!("http://127.0.0.1:{}/v1/status/ready", broker.admin))
                    .send()
                    .await;
                if !response.is_ok_and(|r| r.status().is_success()) {
                    ready = false;
                    break;
                }
                // Process readiness precedes controller election after a restart.
                // Every listener must know the controller before clients use ACTIVE.
                let controller = self
                    .http
                    .get(format!(
                        "http://127.0.0.1:{}/v1/partitions/redpanda/controller/0",
                        broker.admin
                    ))
                    .send()
                    .await;
                let controller = match controller {
                    Ok(response) if response.status().is_success() => {
                        response.json::<Value>().await.ok()
                    }
                    _ => None,
                };
                if !controller.is_some_and(|value| {
                    value["leader_id"].as_i64().is_some_and(|id| id >= 0)
                        && value["replicas"]
                            .as_array()
                            .is_some_and(|nodes| nodes.len() == brokers.len())
                }) {
                    ready = false;
                    break;
                }
            }
            if ready {
                let response = self
                    .http
                    .get(format!("http://127.0.0.1:{}/v1/brokers", brokers[0].admin))
                    .send()
                    .await;
                if let Ok(response) = response
                    && let Ok(nodes) = response.json::<Vec<Value>>().await
                    && nodes.len() == brokers.len()
                {
                    break Ok(());
                }
            }
            if tokio::time::Instant::now() >= deadline {
                break Err(runtime_error("Timed out waiting for Kafka brokers"));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        if let Err(error) = ready {
            stop_children(&mut children).await;
            return Err(error);
        }
        if let Err(error) = self.configure(brokers, &properties).await {
            stop_children(&mut children).await;
            return Err(error);
        }
        if existing == 0 {
            self.proxies
                .lock()
                .map_err(|_| runtime_error("Broker state lock poisoned"))?
                .insert(
                    arn.into(),
                    BrokerProxies {
                        count,
                        tasks: proxies,
                    },
                );
            self.children
                .lock()
                .map_err(|_| runtime_error("Broker state lock poisoned"))?
                .insert(arn.into(), children);
        } else {
            self.proxies
                .lock()
                .map_err(|_| runtime_error("Broker state lock poisoned"))?
                .get_mut(arn)
                .ok_or_else(|| runtime_error("Existing broker listeners are unavailable"))?
                .tasks
                .spawn(async move { while proxies.join_next().await.is_some() {} });
            self.children
                .lock()
                .map_err(|_| runtime_error("Broker state lock poisoned"))?
                .get_mut(arn)
                .ok_or_else(|| runtime_error("Existing brokers are unavailable"))?
                .extend(children);
            count.store(brokers.len(), Ordering::Relaxed);
        }
        Ok(())
    }

    fn spawn_broker(&self, directory: &std::path::Path) -> Result<Child, Error> {
        let configuration = directory.join("redpanda.yaml");
        let log = File::options()
            .create(true)
            .append(true)
            .open(directory.join("broker.log"))
            .map_err(runtime_error)?;
        let mut command = Command::new(&self.executable);
        command.kill_on_drop(true);
        command
            .args([
                "--redpanda-cfg",
                configuration
                    .to_str()
                    .ok_or_else(|| runtime_error("Invalid data directory"))?,
                "--overprovisioned",
                // Avoid reserving 10,000 Linux AIO slots per local broker
                // for networking. Disk I/O remains asynchronous and durable.
                "--reactor-backend",
                "epoll",
                "--smp",
                "1",
                "--memory",
                "512M",
                "--reserve-memory",
                "0M",
                "--lock-memory",
                "false",
            ])
            .stdin(Stdio::null())
            .stdout(log.try_clone().map_err(runtime_error)?)
            .stderr(log);
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::process::CommandExt;
            let parent = nix::unistd::getpid();
            // Only async-signal-safe prctl/getppid calls run between fork and exec.
            // Brokers must stop even when the emulator is killed without running Drop.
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
        command.spawn().map_err(runtime_error)
    }

    async fn reboot(&self, arn: &str, brokers: &[Broker], index: usize) -> Result<(), Error> {
        let mut old = {
            let mut children = self
                .children
                .lock()
                .map_err(|_| runtime_error("Broker state lock poisoned"))?;
            let children = children
                .get_mut(arn)
                .ok_or_else(|| runtime_error("Native brokers are unavailable"))?;
            if children.len() != brokers.len() {
                return Err(runtime_error("Native broker process count changed"));
            }
            children.remove(index)
        };
        stop_children(std::slice::from_mut(&mut old)).await;
        let directory = self.directory(arn).join(index.to_string());
        wait_for_broker_shutdown(&directory).await?;
        let mut child = self.spawn_broker(&directory)?;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        let result = loop {
            if child.try_wait().map_err(runtime_error)?.is_some() {
                break Err(runtime_error(
                    "Native broker exited during reboot; inspect broker.log",
                ));
            }
            let pid = fs::read_to_string(directory.join("data/pid.lock"))
                .ok()
                .and_then(|v| v.trim().parse::<u32>().ok());
            if pid == child.id()
                && self
                    .http
                    .get(format!(
                        "http://127.0.0.1:{}/v1/status/ready",
                        brokers[index].admin
                    ))
                    .send()
                    .await
                    .is_ok_and(|r| r.status().is_success())
            {
                let metadata = wire::request(
                    brokers,
                    index,
                    12,
                    kafka_protocol::messages::MetadataRequest::default()
                        .with_topics(None)
                        .with_allow_auto_topic_creation(false),
                )
                .await;
                if metadata.is_ok_and(|m| {
                    m.controller_id.0 >= 0
                        && m.topics.iter().all(|t| {
                            t.error_code == 0
                                && t.partitions.iter().all(|p| {
                                    p.error_code == 0
                                        && p.leader_id.0 >= 0
                                        && p.isr_nodes.len() == p.replica_nodes.len()
                                })
                        })
                }) {
                    break Ok(());
                }
            }
            if tokio::time::Instant::now() >= deadline {
                break Err(runtime_error(
                    "Timed out waiting for native broker reboot and partition recovery",
                ));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        if let Err(error) = result {
            stop_children(std::slice::from_mut(&mut child)).await;
            return Err(error);
        }
        self.children
            .lock()
            .map_err(|_| runtime_error("Broker state lock poisoned"))?
            .get_mut(arn)
            .ok_or_else(|| runtime_error("Native cluster disappeared during reboot"))?
            .insert(index, child);
        Ok(())
    }

    async fn configure(&self, brokers: &[Broker], properties: &Value) -> Result<(), Error> {
        let mut properties = properties.clone();
        properties["enable_sasl"] = json!(brokers.iter().any(|b| b.kafka_scram.is_some()));
        properties["kafka_enable_authorization"] = json!(false);
        let remove = [
            "auto_create_topics_enabled",
            "default_topic_replications",
            "default_topic_partitions",
            "log_retention_ms",
            "retention_bytes",
            "kafka_batch_max_bytes",
            "log_cleanup_policy",
            "log_segment_size",
            "compacted_log_segment_size",
            "tombstone_retention_ms",
            "min_cleanable_dirty_ratio",
        ]
        .into_iter()
        .filter(|name| properties.get(*name).is_none())
        .collect::<Vec<_>>();
        let response = self
            .http
            .put(format!(
                "http://127.0.0.1:{}/v1/cluster_config",
                brokers[0].admin
            ))
            .json(&json!({"upsert":properties,"remove":remove}))
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(runtime_error)?;
        let response: Value = response.json().await.map_err(runtime_error)?;
        let version = response["config_version"]
            .as_i64()
            .ok_or_else(|| runtime_error("Missing Kafka configuration version"))?;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            let status = self
                .http
                .get(format!(
                    "http://127.0.0.1:{}/v1/cluster_config/status",
                    brokers[0].admin
                ))
                .send()
                .await
                .and_then(reqwest::Response::error_for_status)
                .map_err(runtime_error)?;
            let nodes: Vec<Value> = status.json().await.map_err(runtime_error)?;
            if nodes.len() == brokers.len()
                && nodes.iter().all(|node| {
                    node["config_version"]
                        .as_i64()
                        .is_some_and(|value| value >= version)
                        && node["restart"] == false
                        && node["invalid"].as_array().is_some_and(Vec::is_empty)
                        && node["unknown"].as_array().is_some_and(Vec::is_empty)
                })
            {
                return Ok(());
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(runtime_error(
                    "Timed out waiting for all Kafka brokers to apply configuration",
                ));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn stop(&self, arn: &str) {
        let _stopping = self.stopping.lock().await;
        let task = self
            .tasks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(arn);
        if let Some(task) = task {
            task.abort();
            let _ = task.await;
        }
        self.stop_runtime(arn).await;
    }

    async fn stop_runtime(&self, arn: &str) {
        self.proxies
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(arn);
        let children = self
            .children
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(arn);
        if let Some(mut children) = children {
            stop_children(&mut children).await;
        }
    }

    pub async fn stop_all(&self) {
        let tasks = std::mem::take(
            &mut *self
                .tasks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        for task in tasks.values() {
            task.abort();
        }
        for (_, task) in tasks {
            let _ = task.await;
        }
        self.proxies
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
        let children = std::mem::take(
            &mut *self
                .children
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        for (_, mut children) in children {
            stop_children(&mut children).await;
        }
    }
}

async fn wait_for_broker_shutdown(directory: &std::path::Path) -> Result<(), Error> {
    use nix::fcntl::{FcntlArg, fcntl};
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let file = match File::open(directory.join("data/pid.lock")) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(runtime_error(error)),
        };
        // Redpanda uses a POSIX record lock, not flock. Query it without acquiring
        // or removing the lock owned by a broker still shutting down after a crash.
        let mut lock = nix::libc::flock {
            l_type: nix::libc::F_WRLCK as _,
            l_whence: nix::libc::SEEK_SET as _,
            l_start: 0,
            l_len: 0,
            l_pid: 0,
        };
        fcntl(&file, FcntlArg::F_GETLK(&mut lock)).map_err(runtime_error)?;
        if lock.l_type == nix::libc::F_UNLCK as i16 {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(runtime_error(
                "Previous Kafka broker still owns its data directory",
            ));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn stop_children(children: &mut [Child]) {
    for child in children.iter_mut() {
        if child.try_wait().ok().flatten().is_none()
            && let Some(pid) = child.id()
        {
            let _ = nix::sys::signal::kill(
                nix::unistd::Pid::from_raw(pid as i32),
                nix::sys::signal::Signal::SIGTERM,
            );
        }
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        if children
            .iter_mut()
            .all(|c| c.try_wait().ok().flatten().is_some())
        {
            return;
        }
        if tokio::time::Instant::now() >= deadline {
            for child in children {
                let _ = child.start_kill();
                let _ = child.wait().await;
            }
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn runtime_error(error: impl std::fmt::Display) -> Error {
    Error {
        code: "ServiceUnavailableException".into(),
        message: error.to_string(),
        status: StatusCode::SERVICE_UNAVAILABLE,
        details: serde_json::Map::new(),
    }
}
fn bad(message: impl Into<String>) -> Error {
    Error::new("BadRequestException", message)
}
fn missing() -> Error {
    Error {
        code: "NotFoundException".into(),
        message: "The specified resource does not exist".into(),
        status: StatusCode::NOT_FOUND,
        details: serde_json::Map::new(),
    }
}
fn required<'a>(input: &'a Value, key: &str) -> Result<&'a str, Error> {
    input
        .get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| bad(format!("{key} is required")))
}
fn timestamp() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

pub async fn handle(
    app: &Arc<App>,
    ctx: &Context,
    action: &str,
    input: Value,
) -> Result<Value, Error> {
    match action {
        "CreateCluster" => {
            if input.get("serverless").is_some() {
                return Err(bad("Use CreateClusterV2 for serverless clusters"));
            }
            create_cluster(app, ctx, &input).await
        }
        "CreateClusterV2" => {
            let input = serverless::create_input(&input)?;
            let mut result = create_cluster(app, ctx, &input).await?;
            result["clusterType"] = json!(if input.get("serverless").is_some() {
                "SERVERLESS"
            } else {
                "PROVISIONED"
            });
            Ok(result)
        }
        "BatchAssociateScramSecret" | "BatchDisassociateScramSecret" => {
            scram::batch(app, ctx, action, &input).await
        }
        "ListScramSecrets" => scram::list(app, ctx, &input),
        "UpdateClusterConfiguration" | "UpdateClusterKafkaVersion" | "UpdateBrokerType" | "RebootBroker" => operations::update(app, ctx, action, &input),
        "UpdateBrokerCount" => operations::scale(app, ctx, &input),
        "UpdateMonitoring" => logging::update(app, ctx, &input).await,
        "UpdateSecurity" => security::update(app, ctx, &input),
        "CreateTopic" | "DescribeTopic" | "DescribeTopicPartitions" | "ListTopics" | "UpdateTopic" | "DeleteTopic" => {
            topics::handle(app, ctx, action, &input).await
        }
        "DeleteCluster" => {
            let arn = required(&input, "clusterArn")?;
            {
                let db = app.store.lock()?;
                let mut info = cluster(&db, ctx, arn)?;
                if input
                    .get("currentVersion")
                    .is_some_and(|version| version != &info["currentVersion"])
                {
                    return Err(bad(
                        "The supplied currentVersion does not match the cluster",
                    ));
                }
                info["state"] = json!("DELETING");
                save_cluster(&db, arn, &info)?;
            }
            remove_cluster(app, arn).await?;
            Ok(json!({"clusterArn":arn,"state":"DELETING"}))
        }
        _ => control(app, ctx, action, &input),
    }
}

async fn remove_cluster(app: &App, arn: &str) -> Result<(), Error> {
    let _scram = app.brokers.scram_changes.lock().await;
    if !app.store.lock()?.query_row(
        "SELECT EXISTS(SELECT 1 FROM msk_clusters WHERE arn=?1)",
        [arn],
        |r| r.get::<_, bool>(0),
    )? {
        return Ok(());
    }
    app.brokers.stop(arn).await;
    logging::flush(app, arn).await?;
    network::release(app, arn).await?;
    let directory = app.brokers.directory(arn);
    if directory.exists() {
        fs::remove_dir_all(directory).map_err(runtime_error)?;
    }
    app.store
        .lock()?
        .execute("DELETE FROM msk_clusters WHERE arn=?1", [arn])?;
    if let Err(error) = role::release(app, arn).await {
        tracing::warn!(%arn,%error,"Deleted MSK cluster retains role cleanup intent");
    }
    Ok(())
}

async fn create_cluster(app: &Arc<App>, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let name = required(input, "clusterName")?;
    if name.len() > 64
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
    {
        return Err(bad("Invalid clusterName"));
    }
    let serverless = input.get("serverless").is_some();
    let count = if serverless {
        3
    } else {
        input["numberOfBrokerNodes"]
            .as_u64()
            .filter(|n| *n > 0 && *n <= 30)
            .ok_or_else(|| bad("numberOfBrokerNodes must be between 1 and 30"))? as usize
    };
    let encryption = if serverless {
        json!({"clientBroker":"TLS","inCluster":true})
    } else {
        transport(input)?
    };
    let arn = format!(
        "arn:{}:kafka:{}:{}:cluster/{}/{}-{}",
        ctx.partition(),
        ctx.region,
        ctx.account,
        name,
        uuid::Uuid::new_v4(),
        if serverless { "s2" } else { "1" }
    );
    let remote_logs = logging::validate_discovered(app, ctx, input, None).await?;
    let _network = app.brokers.scram_changes.lock().await;
    let exists: bool = app.store.lock()?.query_row(
        "SELECT EXISTS(SELECT 1 FROM msk_clusters WHERE account=?1 AND region=?2 AND name=?3)",
        params![ctx.account, ctx.region, name],
        |r| r.get(0),
    )?;
    if exists {
        return Err(Error {
            code: "ConflictException".into(),
            message: "A cluster with this name already exists".into(),
            status: StatusCode::CONFLICT,
            details: serde_json::Map::new(),
        });
    }
    let mut prepared = input.clone();
    let result = async {
        network::prepare(app, ctx, &arn, &mut prepared).await?;
        validate_admission(
            app,
            &*app.store.lock()?,
            ctx,
            &mut prepared,
            count,
            &remote_logs,
        )?;
        role::prepare(app, ctx, &arn).await?;
        create_registered(app, ctx, &prepared, &arn, count, encryption, &remote_logs)
    }
    .await;
    if result.is_err() {
        if let Err(error) = network::release(app, &arn).await {
            tracing::warn!(%arn,%error,"Failed MSK creation retains network cleanup intent");
        }
        if let Err(error) = role::release(app, &arn).await {
            tracing::warn!(%arn,%error,"Failed MSK creation retains role cleanup intent");
        }
    }
    result
}

fn validate_admission(
    app: &App,
    db: &Connection,
    ctx: &Context,
    info: &mut Value,
    count: usize,
    remote_logs: &[&str],
) -> Result<Value, Error> {
    let serverless = info.get("serverless").is_some();
    #[cfg(not(feature = "ec2"))]
    let _ = count;
    if !serverless {
        required(info, "kafkaVersion")?;
    }
    logging::validate(db, ctx, info, app.services.is_some(), remote_logs)?;
    if cfg!(feature = "ec2") || app.services.is_none() {
        #[cfg(feature = "ec2")]
        if serverless {
            info["vpcId"] = json!(serverless::validate(db, ctx, &mut info["serverless"])?);
        } else {
            let subnets = info["brokerNodeGroupInfo"]["clientSubnets"]
                .as_array()
                .filter(|v| !v.is_empty())
                .ok_or_else(|| bad("clientSubnets is required"))?;
            if !count.is_multiple_of(subnets.len()) {
                return Err(bad("Broker count must be a multiple of the subnet count"));
            }
            let groups = info["brokerNodeGroupInfo"]["securityGroups"]
                .as_array()
                .map(Vec::as_slice)
                .unwrap_or_default();
            info["vpcId"] = json!(validate_network(db, ctx, subnets, groups)?);
        }
        #[cfg(not(feature = "ec2"))]
        return Err(Error::new(
            "ServiceDisabled",
            "MSK requires an EC2 endpoint in service discovery",
        ));
    }
    if !serverless {
        aws_mock::msk_storage::initialize(info)?;
    }
    configuration_properties(db, ctx, info.get("configurationInfo"))
}

#[allow(clippy::too_many_arguments)]
fn create_registered(
    app: &Arc<App>,
    ctx: &Context,
    input: &Value,
    arn: &str,
    count: usize,
    encryption: Value,
    remote_logs: &[&str],
) -> Result<Value, Error> {
    let name = required(input, "clusterName")?;
    let serverless = input.get("serverless").is_some();
    let arn = arn.to_owned();
    let mut tasks = app
        .brokers
        .tasks
        .lock()
        .map_err(|_| runtime_error("Broker task lock poisoned"))?;
    let (brokers, properties, info) = {
        let mut db = app.store.lock()?;
        let tx = db.transaction()?;
        let mut info = input.clone();
        let properties = validate_admission(app, &tx, ctx, &mut info, count, remote_logs)?;
        let mut listeners = Vec::new();
        let mut allocate = |bind| -> Result<u16, Error> {
            let listener = TcpListener::bind((bind, 0)).map_err(runtime_error)?;
            let port = listener.local_addr().map_err(runtime_error)?.port();
            listeners.push(listener);
            Ok(port)
        };
        let loopback = IpAddr::V4(std::net::Ipv4Addr::LOCALHOST);
        let scram = input["clientAuthentication"]["sasl"]["scram"]["enabled"] == true;
        let iam = serverless || input["clientAuthentication"]["sasl"]["iam"]["enabled"] == true;
        let unauthenticated = input["clientAuthentication"]["unauthenticated"]["enabled"]
            .as_bool()
            .unwrap_or(!scram && !iam);
        let plaintext = unauthenticated && encryption["clientBroker"] != "TLS";
        let tls = unauthenticated && encryption["clientBroker"] != "PLAINTEXT";
        let mut brokers = Vec::new();
        for _ in 0..count {
            brokers.push(Broker {
                kafka: plaintext.then(|| allocate(app.brokers.bind)).transpose()?,
                backend: plaintext.then(|| allocate(loopback)).transpose()?,
                kafka_tls: tls.then(|| allocate(app.brokers.bind)).transpose()?,
                backend_tls: tls.then(|| allocate(loopback)).transpose()?,
                kafka_scram: scram.then(|| allocate(app.brokers.bind)).transpose()?,
                backend_scram: scram.then(|| allocate(loopback)).transpose()?,
                kafka_iam: iam.then(|| allocate(app.brokers.bind)).transpose()?,
                backend_iam: iam.then(|| allocate(loopback)).transpose()?,
                rpc: allocate(loopback)?,
                admin: allocate(loopback)?,
                control: (!serverless).then(|| allocate(loopback)).transpose()?,
            });
        }
        info["clusterArn"] = json!(arn);
        info["clusterType"] = json!(if serverless {
            "SERVERLESS"
        } else {
            "PROVISIONED"
        });
        info["state"] = json!("CREATING");
        info["currentVersion"] = json!("1");
        info["creationTime"] = json!(timestamp());
        if !serverless {
            if !info["encryptionInfo"].is_object() {
                info["encryptionInfo"] = json!({});
            }
            info["encryptionInfo"]["encryptionInTransit"] = encryption;
            info["currentBrokerSoftwareInfo"] =
                json!({"kafkaVersion":required(input,"kafkaVersion")?});
            if let Some(configuration) = input.get("configurationInfo") {
                info["currentBrokerSoftwareInfo"]["configurationArn"] =
                    configuration["arn"].clone();
                info["currentBrokerSoftwareInfo"]["configurationRevision"] =
                    configuration["revision"].clone();
            }
            if info.get("enhancedMonitoring").is_none() {
                info["enhancedMonitoring"] = json!("DEFAULT");
            }
            if info.get("storageMode").is_none() {
                info["storageMode"] = json!("LOCAL");
            }
        }
        if info.get("tags").is_none() {
            info["tags"] = json!({});
        }
        #[cfg(feature = "iam")]
        if !tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM msk_roles WHERE arn=?1)",
            [&arn],
            |r| r.get::<_, bool>(0),
        )? {
            aws_mock::iam::ensure_service_linked_role(&tx, ctx, "kafka.amazonaws.com", None)?;
        }
        tx.execute("INSERT INTO msk_clusters(account,region,arn,name,info,brokers) VALUES (?1,?2,?3,?4,?5,?6)",params![ctx.account,ctx.region,arn,name,info.to_string(),serde_json::to_string(&brokers)?])?;
        logging::bind(&tx, &arn, remote_logs)?;
        if !serverless {
            aws_mock::msk_storage::bind_metric_owner(&tx, &arn, app.services.is_some())?;
        }
        tx.commit()?;
        (brokers, properties, info)
    };
    let task_app = Arc::clone(app);
    let task_arn = arn.clone();
    let context = Context {
        identity: None,
        access_key: String::new(),
        account: ctx.account.clone(),
        region: ctx.region.clone(),
        endpoint: ctx.endpoint.clone(),
    };
    let task = tokio::spawn(async move {
        let result = task_app
            .brokers
            .start(&task_app.store, &task_arn, &brokers, &properties, &info, 0)
            .await;
        let update = (|| -> Result<(), Error> {
            let db = task_app.store.lock()?;
            let mut info = cluster(&db, &context, &task_arn)?;
            if info["state"] != "CREATING" {
                return Ok(());
            }
            info["state"] = json!(if result.is_ok() { "ACTIVE" } else { "FAILED" });
            if let Err(error) = result {
                info["stateInfo"] = json!({"code":"BROKER_START_FAILED","message":error.message});
            }
            save_cluster(&db, &task_arn, &info)
        })();
        if let Err(error) = update {
            tracing::error!(%error,arn=%task_arn,"Cannot record MSK startup result");
        }
    });
    tasks.insert(arn.clone(), task);
    Ok(json!({"clusterArn":arn,"clusterName":name,"state":"CREATING"}))
}

fn cluster(db: &Connection, ctx: &Context, arn: &str) -> Result<Value, Error> {
    let value: String = db
        .query_row(
            "SELECT info FROM msk_clusters WHERE account=?1 AND region=?2 AND arn=?3",
            params![ctx.account, ctx.region, arn],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(missing)?;
    Ok(serde_json::from_str(&value)?)
}
fn save_cluster(db: &Connection, arn: &str, info: &Value) -> Result<(), Error> {
    db.execute(
        "UPDATE msk_clusters SET info=?1 WHERE arn=?2",
        params![info.to_string(), arn],
    )?;
    Ok(())
}
fn configuration(db: &Connection, ctx: &Context, arn: &str) -> Result<Value, Error> {
    let value: String = db
        .query_row(
            "SELECT info FROM msk_configurations WHERE account=?1 AND region=?2 AND arn=?3",
            params![ctx.account, ctx.region, arn],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(|| bad("Configuration ARN does not exist"))?;
    Ok(serde_json::from_str(&value)?)
}
fn revision(db: &Connection, arn: &str, revision: i64) -> Result<Value, Error> {
    let value: String = db
        .query_row(
            "SELECT info FROM msk_configuration_revisions WHERE arn=?1 AND revision=?2",
            params![arn, revision],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(missing)?;
    Ok(serde_json::from_str(&value)?)
}
// The local catalog models Kafka API compatibility, not Redpanda binary releases.
// Existing clusters may carry older version metadata accepted by CreateCluster.
fn compatible_kafka_versions(source: &str) -> Vec<&'static str> {
    let parts: Vec<_> = source.split('.').collect();
    if parts.len() != 3 || !(parts[2] == "x" || parts[2].parse::<u32>().is_ok()) {
        return Vec::new();
    }
    match (parts[0].parse::<u32>(), parts[1].parse::<u32>()) {
        (Ok(major), Ok(minor)) if major > 0 && (major, minor) < (3, 9) => vec!["3.9.x"],
        _ => Vec::new(),
    }
}

fn configuration_properties(
    db: &Connection,
    ctx: &Context,
    config: Option<&Value>,
) -> Result<Value, Error> {
    // Kafka defaults tombstone retention to one day. Redpanda's null default
    // permanently disables retention on topics created while it is null, so
    // initialize this before admitting topics rather than materializing overrides.
    // Local brokers share the development disk. Keep a 1 GiB reserve before rejecting writes.
    let mut properties = json!({
        "enable_metrics_reporter": false,
        "group_initial_rebalance_delay": 0,
        "tombstone_retention_ms": 86400000,
        "storage_min_free_bytes": 1_073_741_824_u64
    });
    if let Some(config) = config {
        let arn = required(config, "arn")?;
        configuration(db, ctx, arn)?;
        let rev = config["revision"]
            .as_i64()
            .ok_or_else(|| bad("Invalid configuration revision"))?;
        let revision = revision(db, arn, rev)?;
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(required(&revision, "serverProperties")?)
            .map_err(|_| bad("Invalid server properties"))?;
        let text =
            std::str::from_utf8(&bytes).map_err(|_| bad("Server properties must be UTF-8"))?;
        // Kafka chooses milliseconds before minutes before hours, regardless of line order.
        let mut retention = [None; 3];
        for line in text
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty() && !line.starts_with('#'))
        {
            let (key, value) = line
                .split_once('=')
                .ok_or_else(|| bad("Invalid server property"))?;
            match key.trim() {
                "auto.create.topics.enable" => {
                    properties["auto_create_topics_enabled"] = json!(
                        value
                            .trim()
                            .parse::<bool>()
                            .map_err(|_| bad("Invalid auto.create.topics.enable"))?
                    );
                }
                "default.replication.factor" => {
                    properties["default_topic_replications"] = json!(
                        value
                            .trim()
                            .parse::<u16>()
                            .map_err(|_| bad("Invalid default.replication.factor"))?
                    );
                }
                "num.partitions" | "message.max.bytes" => {
                    let number = value
                        .trim()
                        .parse::<i32>()
                        .ok()
                        .filter(|number| {
                            *number >= if key.trim() == "num.partitions" { 1 } else { 0 }
                        })
                        .ok_or_else(|| bad(format!("Invalid {}", key.trim())))?;
                    let property = if key.trim() == "num.partitions" {
                        "default_topic_partitions"
                    } else {
                        "kafka_batch_max_bytes"
                    };
                    properties[property] = json!(number);
                }
                "log.cleanup.policy" => {
                    let policies: Vec<_> = value.split(',').map(str::trim).collect();
                    if policies
                        .iter()
                        .any(|policy| !matches!(*policy, "compact" | "delete"))
                    {
                        return Err(bad("Invalid log.cleanup.policy"));
                    }
                    properties["log_cleanup_policy"] = json!(if policies.contains(&"compact") {
                        if policies.contains(&"delete") {
                            "compact,delete"
                        } else {
                            "compact"
                        }
                    } else {
                        "delete"
                    });
                }
                "log.segment.bytes" => {
                    let size = value
                        .trim()
                        .parse::<i32>()
                        .ok()
                        .filter(|size| *size >= 14)
                        .ok_or_else(|| bad("Invalid log.segment.bytes"))?;
                    if size < 1_048_576 {
                        return Err(Error::unsupported(
                            "log.segment.bytes below 1048576 with the native broker",
                        ));
                    }
                    // Kafka has one default for compacted and delete-only logs.
                    properties["log_segment_size"] = json!(size);
                    properties["compacted_log_segment_size"] = json!(size);
                }
                "log.cleaner.delete.retention.ms" => {
                    let millis = value
                        .trim()
                        .parse::<i64>()
                        .ok()
                        .filter(|millis| *millis >= 0)
                        .ok_or_else(|| bad("Invalid log.cleaner.delete.retention.ms"))?;
                    if !(1..=9_223_372_036_854).contains(&millis) {
                        return Err(Error::unsupported(
                            "log.cleaner.delete.retention.ms outside 1..9223372036854 with the native broker",
                        ));
                    }
                    properties["tombstone_retention_ms"] = json!(millis);
                }
                "log.cleaner.min.cleanable.ratio" => {
                    let ratio = value
                        .trim()
                        .parse::<f64>()
                        .ok()
                        .filter(|ratio| (0.0..=1.0).contains(ratio))
                        .ok_or_else(|| bad("Invalid log.cleaner.min.cleanable.ratio"))?;
                    properties["min_cleanable_dirty_ratio"] = json!(ratio);
                }
                "log.retention.bytes" => {
                    let number = value
                        .trim()
                        .parse::<i64>()
                        .ok()
                        .filter(|number| *number >= -1)
                        .ok_or_else(|| bad("Invalid log.retention.bytes"))?;
                    properties["retention_bytes"] = if number == -1 {
                        Value::Null
                    } else {
                        json!(number)
                    };
                }
                "log.retention.hours" | "log.retention.minutes" | "log.retention.ms" => {
                    let (index, multiplier) = match key.trim() {
                        "log.retention.hours" => (0, 3_600_000),
                        "log.retention.minutes" => (1, 60_000),
                        _ => (2, 1),
                    };
                    let number = value
                        .trim()
                        .parse::<i64>()
                        .ok()
                        .filter(|number| {
                            *number >= -1 && (index == 2 || *number <= i32::MAX as i64)
                        })
                        .ok_or_else(|| bad(format!("Invalid {}", key.trim())))?;
                    retention[index] = Some(if number == -1 {
                        -1
                    } else {
                        number
                            .checked_mul(multiplier)
                            .ok_or_else(|| bad(format!("Invalid {}", key.trim())))?
                    });
                }
                _ => {
                    return Err(Error::unsupported(&format!(
                        "Kafka server property {}",
                        key.trim()
                    )));
                }
            }
        }
        if let Some(value) = retention.into_iter().rev().flatten().next() {
            properties["log_retention_ms"] = json!(value);
        }
    }
    Ok(properties)
}


fn cluster_v2(mut info: Value) -> Value {
    if info["clusterType"] == "SERVERLESS" {
        info["serverless"]["connectivityInfo"] = json!({"networkType":"IPV4"});
        return info;
    }
    let mut result = json!({});
    for key in [
        "activeOperationArn",
        "clusterType",
        "clusterArn",
        "clusterName",
        "creationTime",
        "currentVersion",
        "state",
        "stateInfo",
        "tags",
    ] {
        if let Some(value) = info.as_object_mut().expect("cluster object").remove(key) {
            result[key] = value;
        }
    }
    info.as_object_mut()
        .expect("cluster object")
        .remove("configurationInfo");
    info.as_object_mut()
        .expect("cluster object")
        .remove("kafkaVersion");
    result["provisioned"] = info;
    result
}

fn control(app: &App, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    let result = match action {
        "GetClusterPolicy" | "PutClusterPolicy" | "DeleteClusterPolicy" => {
            policy::control(&tx, ctx, action, input)
        }
        "DescribeCluster" | "DescribeClusterV2" => {
            let info = cluster(&tx, ctx, required(input, "clusterArn")?)?;
            if action == "DescribeCluster" {
                serverless::provisioned(&info)?;
            }
            Ok(
                json!({"clusterInfo": if action == "DescribeClusterV2" { cluster_v2(info) } else { info }}),
            )
        }
        "GetBootstrapBrokers" => {
            let arn = required(input, "clusterArn")?;
            let info = cluster(&tx, ctx, arn)?;
            if !matches!(info["state"].as_str(), Some("ACTIVE" | "UPDATING")) {
                return Err(bad("The cluster has no active brokers"));
            }
            let value: String = tx.query_row(
                "SELECT brokers FROM msk_clusters WHERE arn=?1",
                [arn],
                |r| r.get(0),
            )?;
            let brokers: Vec<Broker> = serde_json::from_str(&value)?;
            let mut result = json!({});
            for field in [
                "bootstrapBrokerString",
                "bootstrapBrokerStringTls",
                "bootstrapBrokerStringSaslScram",
                "bootstrapBrokerStringSaslIam",
            ] {
                let endpoints = brokers
                    .iter()
                    // A bootstrap list need not contain every broker. Keep one
                    // seed per subnet stable as membership grows; Kafka metadata
                    // and ListNodes expose the complete broker set.
                    .take(if info["clusterType"] == "SERVERLESS" {
                        1
                    } else {
                        info["brokerNodeGroupInfo"]["clientSubnets"]
                            .as_array()
                            .map_or(brokers.len(), Vec::len)
                    })
                    .filter_map(|broker| match field {
                        "bootstrapBrokerStringTls" => broker.kafka_tls,
                        "bootstrapBrokerStringSaslScram" => broker.kafka_scram,
                        "bootstrapBrokerStringSaslIam" => broker.kafka_iam,
                        _ => broker.kafka,
                    })
                    .map(|port| format!("{}:{port}", app.brokers.host))
                    .collect::<Vec<_>>();
                if !endpoints.is_empty() {
                    result[field] = json!(endpoints.join(","));
                }
            }
            Ok(result)
        }
        "ListClusters" | "ListClustersV2" => {
            let mut statement = tx.prepare(
                "SELECT info FROM msk_clusters WHERE account=?1 AND region=?2 ORDER BY name",
            )?;
            let rows = statement
                .query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))?
                .collect::<Result<Vec<_>, _>>()?;
            let mut clusters = rows
                .into_iter()
                .map(|r| serde_json::from_str::<Value>(&r))
                .collect::<Result<Vec<_>, _>>()?;
            if let Some(prefix) = input["clusterNameFilter"].as_str() {
                clusters.retain(|c| {
                    c["clusterName"]
                        .as_str()
                        .is_some_and(|n| n.starts_with(prefix))
                });
            }
            if action == "ListClustersV2" {
                if let Some(kind) = input.get("clusterTypeFilter") {
                    let kind = kind
                        .as_str()
                        .filter(|kind| matches!(*kind, "PROVISIONED" | "SERVERLESS"))
                        .ok_or_else(|| bad("Invalid clusterTypeFilter"))?;
                    clusters.retain(|cluster| cluster["clusterType"] == kind);
                }
                clusters = clusters.into_iter().map(cluster_v2).collect();
            } else {
                clusters.retain(|cluster| cluster["clusterType"] != "SERVERLESS");
            }
            let limit = match input.get("maxResults") {
                None => 100,
                Some(value) => value
                    .as_u64()
                    .or_else(|| value.as_str()?.parse().ok())
                    .filter(|n| (1..=100).contains(n))
                    .ok_or_else(|| bad("maxResults must be between 1 and 100"))?
                    as usize,
            };
            let scope = json!([
                ctx.account,
                ctx.region,
                action,
                input["clusterNameFilter"],
                input["clusterTypeFilter"]
            ]);
            if let Some(token) = input.get("nextToken") {
                let invalid = || bad("Invalid nextToken for this cluster list");
                let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
                    .decode(token.as_str().ok_or_else(invalid)?)
                    .map_err(|_| invalid())?;
                let cursor: Value = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
                if cursor["scope"] != scope {
                    return Err(invalid());
                }
                let after = cursor["after"].as_str().ok_or_else(invalid)?;
                clusters.retain(|info| {
                    info["clusterName"]
                        .as_str()
                        .is_some_and(|name| name > after)
                });
            }
            let mut result = json!({});
            if clusters.len() > limit {
                clusters.truncate(limit);
                result["nextToken"] = json!(base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(
                    serde_json::to_vec(&json!({"scope":scope,"after":clusters.last().expect("nonempty page")["clusterName"]}))?));
            }
            result["clusterInfoList"] = json!(clusters);
            Ok(result)
        }
        "ListNodes" => {
            let arn = required(input, "clusterArn")?;
            let info = cluster(&tx, ctx, arn)?;
            serverless::provisioned(&info)?;
            let limit = match input.get("maxResults") {
                None => 100,
                Some(value) => value
                    .as_u64()
                    .or_else(|| value.as_str()?.parse().ok())
                    .filter(|n| (1..=100).contains(n))
                    .ok_or_else(|| bad("maxResults must be between 1 and 100"))?
                    as usize,
            };
            let scope = json!([ctx.account, ctx.region, action, arn]);
            let after = if let Some(token) = input.get("nextToken") {
                let invalid = || bad("Invalid nextToken for this node list");
                let token = token
                    .as_str()
                    .filter(|s| s.len() <= 4096)
                    .ok_or_else(invalid)?;
                let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
                    .decode(token)
                    .map_err(|_| invalid())?;
                let cursor: Value = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
                if cursor["scope"] != scope {
                    return Err(invalid());
                }
                Some(cursor["after"].as_u64().ok_or_else(invalid)?)
            } else {
                None
            };
            let value: String = tx.query_row(
                "SELECT brokers FROM msk_clusters WHERE arn=?1",
                [arn],
                |r| r.get(0),
            )?;
            let brokers: Vec<Broker> = serde_json::from_str(&value)?;
            let count = info["numberOfBrokerNodes"]
                .as_u64()
                .unwrap_or(brokers.len() as u64) as usize;
            let subnets = &info["brokerNodeGroupInfo"]["clientSubnets"];
            let mut nodes = brokers.iter().take(count).enumerate()
                .filter(|(i, _)| after.is_none_or(|after| *i as u64 > after))
                .take(limit + 1)
                .map(|(i, broker)| json!({
                    "nodeType":"BROKER",
                    "brokerNodeInfo":{
                        "brokerId":i,
                        "endpoints":([broker.kafka, broker.kafka_tls, broker.kafka_scram, broker.kafka_iam]
                            .into_iter().flatten().map(|port| format!("{}:{port}", app.brokers.host)).collect::<Vec<_>>()),
                        "clientSubnet":subnets[i % subnets.as_array().map(Vec::len).unwrap_or(1)]
                    }
                })).collect::<Vec<_>>();
            let mut result = json!({});
            if nodes.len() > limit {
                nodes.truncate(limit);
                result["nextToken"] = json!(base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(
                    json!({"scope":scope,"after":nodes.last().expect("nonempty page")["brokerNodeInfo"]["brokerId"]}).to_string()
                ));
            }
            result["nodeInfoList"] = json!(nodes);
            Ok(result)
        }
        "DescribeClusterOperation"
        | "DescribeClusterOperationV2"
        | "ListClusterOperations"
        | "ListClusterOperationsV2" => operations::control(&tx, ctx, action, input),
        "CreateConfiguration" => {
            let name = required(input, "name")?;
            let properties = required(input, "serverProperties")?;
            base64::engine::general_purpose::STANDARD
                .decode(properties)
                .map_err(|_| bad("Invalid serverProperties encoding"))?;
            let arn = format!(
                "arn:{}:kafka:{}:{}:configuration/{}/{}-1",
                ctx.partition(),
                ctx.region,
                ctx.account,
                name,
                uuid::Uuid::new_v4()
            );
            let latest = json!({"revision":1,"creationTime":timestamp(),"description":input["description"].as_str().unwrap_or_default()});
            let info = json!({"arn":arn,"name":name,"description":input["description"].as_str().unwrap_or_default(),"kafkaVersions":input["kafkaVersions"].as_array().cloned().unwrap_or_default(),"creationTime":timestamp(),"latestRevision":latest,"state":"ACTIVE"});
            let exists: bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM msk_configurations WHERE account=?1 AND region=?2 AND name=?3)",params![ctx.account,ctx.region,name],|r| r.get(0))?;
            if exists {
                return Err(bad("Configuration name already exists"));
            }
            tx.execute("INSERT INTO msk_configurations(account,region,arn,name,info) VALUES (?1,?2,?3,?4,?5)",params![ctx.account,ctx.region,arn,name,info.to_string()])?;
            let mut revision = latest;
            revision["arn"] = json!(arn);
            revision["serverProperties"] = json!(properties);
            tx.execute(
                "INSERT INTO msk_configuration_revisions(arn,revision,info) VALUES (?1,1,?2)",
                params![arn, revision.to_string()],
            )?;
            Ok(info)
        }
        "DescribeConfiguration" => configuration(&tx, ctx, required(input, "arn")?),
        "DescribeConfigurationRevision" => {
            let arn = required(input, "arn")?;
            configuration(&tx, ctx, arn)?;
            revision(
                &tx,
                arn,
                required(input, "revision")?
                    .parse()
                    .map_err(|_| bad("Invalid revision"))?,
            )
        }
        "UpdateConfiguration" => {
            let arn = required(input, "arn")?;
            let mut info = configuration(&tx, ctx, arn)?;
            let properties = required(input, "serverProperties")?;
            base64::engine::general_purpose::STANDARD
                .decode(properties)
                .map_err(|_| bad("Invalid serverProperties encoding"))?;
            let number = info["latestRevision"]["revision"].as_i64().unwrap_or(0) + 1;
            let latest = json!({"revision":number,"creationTime":timestamp(),"description":input["description"].as_str().unwrap_or_default()});
            info["latestRevision"] = latest.clone();
            tx.execute(
                "UPDATE msk_configurations SET info=?1 WHERE arn=?2",
                params![info.to_string(), arn],
            )?;
            let mut revision = latest.clone();
            revision["arn"] = json!(arn);
            revision["serverProperties"] = json!(properties);
            tx.execute(
                "INSERT INTO msk_configuration_revisions(arn,revision,info) VALUES (?1,?2,?3)",
                params![arn, number, revision.to_string()],
            )?;
            Ok(json!({"arn":arn,"latestRevision":latest}))
        }
        "DeleteConfiguration" => {
            let arn = required(input, "arn")?;
            configuration(&tx, ctx, arn)?;
            let mut statement =
                tx.prepare("SELECT info FROM msk_clusters WHERE account=?1 AND region=?2")?;
            let rows = statement
                .query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))?
                .collect::<Result<Vec<_>, _>>()?;
            for row in rows {
                let info: Value = serde_json::from_str(&row)?;
                if info["currentBrokerSoftwareInfo"]["configurationArn"] == arn {
                    return Err(bad("Configuration is in use by a cluster"));
                }
                if let Some(active) = info["activeOperationArn"].as_str() {
                    let operation = operations::load(&tx, ctx, active)?;
                    if operation["targetClusterInfo"]["configurationInfo"]["arn"] == arn {
                        return Err(bad("Configuration is in use by a pending cluster update"));
                    }
                }
            }
            tx.execute("DELETE FROM msk_configurations WHERE arn=?1", [arn])?;
            Ok(json!({"arn":arn,"state":"DELETING"}))
        }
        "ListConfigurations" | "ListConfigurationRevisions" => {
            let arn = if action == "ListConfigurationRevisions" {
                let arn = required(input, "arn")?;
                configuration(&tx, ctx, arn)?;
                Some(arn)
            } else {
                None
            };
            let limit = match input.get("maxResults") {
                None => 100,
                Some(value) => value
                    .as_i64()
                    .or_else(|| value.as_str()?.parse().ok())
                    .filter(|n| (1..=100).contains(n))
                    .ok_or_else(|| bad("maxResults must be between 1 and 100"))?,
            };
            let scope = json!([ctx.account, ctx.region, action, arn]);
            let invalid = || bad("Invalid nextToken for this configuration list");
            let cursor = if let Some(token) = input.get("nextToken") {
                let token = token
                    .as_str()
                    .filter(|s| s.len() <= 4096)
                    .ok_or_else(invalid)?;
                let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
                    .decode(token)
                    .map_err(|_| invalid())?;
                let decoded: Value = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
                if decoded["scope"] != scope {
                    return Err(invalid());
                }
                Some(decoded["after"].clone())
            } else {
                None
            };
            let (field, mut rows) = if let Some(arn) = arn {
                let before = match cursor {
                    None => i64::MAX,
                    Some(value) => value.as_i64().filter(|n| *n > 0).ok_or_else(invalid)?,
                };
                let mut statement = tx.prepare(
                    "SELECT revision,info FROM msk_configuration_revisions WHERE arn=?1 AND revision<?2 ORDER BY revision DESC LIMIT ?3",
                )?;
                let rows = statement
                    .query_map(params![arn, before, limit + 1], |r| {
                        Ok((json!(r.get::<_, i64>(0)?), r.get::<_, String>(1)?))
                    })?
                    .collect::<Result<Vec<_>, _>>()?;
                ("revisions", rows)
            } else {
                let after = match &cursor {
                    None => "",
                    Some(value) => value
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .ok_or_else(invalid)?,
                };
                let mut statement = tx.prepare(
                    "SELECT name,info FROM msk_configurations WHERE account=?1 AND region=?2 AND name>?3 ORDER BY name LIMIT ?4",
                )?;
                let rows = statement
                    .query_map(params![ctx.account, ctx.region, after, limit + 1], |r| {
                        Ok((json!(r.get::<_, String>(0)?), r.get::<_, String>(1)?))
                    })?
                    .collect::<Result<Vec<_>, _>>()?;
                ("configurations", rows)
            };
            let more = rows.len() > limit as usize;
            rows.truncate(limit as usize);
            let mut result = json!({});
            if more {
                result["nextToken"] = json!(
                    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(
                        json!({"scope":scope,"after":rows.last().expect("nonempty page").0})
                            .to_string()
                    )
                );
            }
            result[field] = json!(
                rows.into_iter()
                    .map(|(_, info)| serde_json::from_str::<Value>(&info))
                    .collect::<Result<Vec<_>, _>>()?
            );
            Ok(result)
        }
        "ListTagsForResource" | "TagResource" | "UntagResource" => {
            aws_mock::msk_storage::tags(&tx, ctx, action, input)
        }
        "UpdateBrokerStorage" | "UpdateStorage" => {
            aws_mock::msk_storage::update(&tx, ctx, action, input)
        }
        "GetCompatibleKafkaVersions" => {
            let source = if let Some(arn) = input.get("clusterArn") {
                let info = cluster(&tx, ctx, arn.as_str().filter(|v| !v.is_empty()).ok_or_else(|| bad("Invalid clusterArn"))?)?;
                serverless::provisioned(&info)?;
                required(&info["currentBrokerSoftwareInfo"], "kafkaVersion")?.to_owned()
            } else {
                "3.9.x".to_owned()
            };
            Ok(json!({"compatibleKafkaVersions":[{"sourceVersion":source,"targetVersions":compatible_kafka_versions(&source)}]}))
        }
        "ListKafkaVersions" => {
            if let Some(value) = input.get("maxResults") {
                value
                    .as_u64()
                    .or_else(|| value.as_str()?.parse().ok())
                    .filter(|n| (1..=100).contains(n))
                    .ok_or_else(|| bad("maxResults must be between 1 and 100"))?;
            }
            // The local catalog has one entry, so it never issues a continuation token.
            if input.get("nextToken").is_some() {
                return Err(bad("Invalid nextToken for this Kafka version list"));
            }
            Ok(json!({"kafkaVersions":[{"version":"3.9.x","status":"ACTIVE"}]}))
        }
        _ => Err(Error::unsupported(action)),
    }?;
    tx.commit()?;
    Ok(result)
}

pub async fn restore(app: &App) -> Result<(), Error> {
    network::cleanup(app).await?;
    let rows = {
        let db = app.store.lock()?;
        let mut statement =
            db.prepare("SELECT account,region,arn,info,brokers FROM msk_clusters")?;
        statement
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    for (account, region, arn, info, brokers) in rows {
        let mut info: Value = serde_json::from_str(&info)?;
        if info["state"] == "DELETING" {
            let directory = app.brokers.directory(&arn);
            let brokers: Vec<Broker> = serde_json::from_str(&brokers)?;
            for index in 0..brokers.len() {
                wait_for_broker_shutdown(&directory.join(index.to_string())).await?;
            }
            if let Err(error) = remove_cluster(app, &arn).await {
                tracing::warn!(%arn,%error,"MSK deletion retains pending broker logs and will retry");
            }
            continue;
        }
        if info["state"] == "FAILED" {
            continue;
        }
        let context = Context {
            identity: None,
            access_key: String::new(),
            account,
            region,
            endpoint: app.endpoint.clone(),
        };
        let (properties, pending) = {
            let db = app.store.lock()?;
            let pending = if info["state"] == "UPDATING" {
                Some(operations::load(
                    &db,
                    &context,
                    required(&info, "activeOperationArn")?,
                )?)
            } else {
                None
            };
            let configuration = pending
                .as_ref()
                .and_then(|operation| operation["targetClusterInfo"].get("configurationInfo"))
                .or_else(|| info.get("configurationInfo"));
            (
                configuration_properties(&db, &context, configuration)?,
                pending,
            )
        };
        let legacy_listener = brokers.contains("\"monitor\"");
        let mut brokers: Vec<Broker> = serde_json::from_str(&brokers)?;
        if info["clusterType"] != "SERVERLESS"
            && (legacy_listener || brokers.iter().any(|broker| broker.control.is_none()))
        {
            let mut reservations = Vec::new();
            for broker in &mut brokers {
                if broker.control.is_none() {
                    let listener = TcpListener::bind(("127.0.0.1", 0)).map_err(runtime_error)?;
                    broker.control = Some(listener.local_addr().map_err(runtime_error)?.port());
                    reservations.push(listener);
                }
            }
            app.store.lock()?.execute(
                "UPDATE msk_clusters SET brokers=?1 WHERE arn=?2",
                params![serde_json::to_string(&brokers)?, arn],
            )?;
        }
        let mut runtime_info = info.clone();
        if let Some(operation) = &pending
            && operation["operationType"] == "UPDATE_SECURITY"
        {
            for field in ["clientAuthentication", "encryptionInfo"] {
                if let Some(value) = operation["targetClusterInfo"].get(field) {
                    runtime_info[field] = value.clone();
                }
            }
        }
        let result = app
            .brokers
            .start(&app.store, &arn, &brokers, &properties, &runtime_info, 0)
            .await;
        // Keep durable runtime intent if recovery fails. New replicas may hold
        // data, and security updates must not restart with old authentication
        // metadata paired with the target listener identities.
        if pending.as_ref().is_some_and(|op| {
            matches!(
                op["operationType"].as_str(),
                Some("UPDATE_BROKER_COUNT" | "UPDATE_SECURITY" | "REBOOT_BROKER")
            )
        }) && result.is_err()
        {
            return result;
        }
        let mut db = app.store.lock()?;
        let tx = db.transaction()?;
        if let Some(pending) = pending {
            operations::finish(
                &tx,
                &context,
                &arn,
                required(&pending, "operationArn")?,
                result.as_ref().map(|_| ()),
                false,
            )?;
        } else {
            match result {
                Ok(()) => info["state"] = json!("ACTIVE"),
                Err(error) => {
                    tracing::error!(%arn,message=%error.message,"Could not restore MSK cluster");
                    info["state"] = json!("FAILED");
                    info["stateInfo"] =
                        json!({"code":"BROKER_START_FAILED","message":error.message});
                }
            }
            save_cluster(&tx, &arn, &info)?;
        }
        tx.commit()?;
    }
    Ok(())
}

// Keep control-plane status truthful when a broker exits after startup.
pub async fn monitor(app: std::sync::Weak<App>) {
    let mut interval = tokio::time::interval(Duration::from_secs(1));
    loop {
        interval.tick().await;
        let Some(app) = app.upgrade() else {
            return;
        };
        let failed = {
            let mut children = app
                .brokers
                .children
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            children
                .iter_mut()
                .map(|(arn, children)| {
                    (
                        arn.clone(),
                        children
                            .iter_mut()
                            .any(|child| child.try_wait().ok().flatten().is_some()),
                    )
                })
                .collect::<Vec<_>>()
        };
        for (arn, exited) in failed {
            let recorded = (|| -> Result<bool, Error> {
                let mut db = app.store.lock()?;
                let tx = db.transaction()?;
                let value: Option<(String, String, String)> = tx
                    .query_row(
                        "SELECT account,region,info FROM msk_clusters WHERE arn=?1",
                        [&arn],
                        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                    )
                    .optional()?;
                let Some((account, region, value)) = value else {
                    return Ok(false);
                };
                let mut info: Value = serde_json::from_str(&value)?;
                if info["state"] == "FAILED" {
                    return Ok(true);
                }
                if !exited {
                    return Ok(false);
                }
                let error = runtime_error(
                    "A local Kafka broker exited; inspect its broker.log in the data directory",
                );
                if info["state"] == "UPDATING" {
                    let context = Context {
                        identity: None,
                        access_key: String::new(),
                        account,
                        region,
                        endpoint: app.endpoint.clone(),
                    };
                    operations::finish(
                        &tx,
                        &context,
                        &arn,
                        required(&info, "activeOperationArn")?,
                        Err(&error),
                        false,
                    )?;
                } else if info["state"] == "ACTIVE" {
                    info["state"] = json!("FAILED");
                    info["stateInfo"] = json!({"code":"BROKER_EXITED", "message":error.message});
                    save_cluster(&tx, &arn, &info)?;
                } else {
                    return Ok(false);
                }
                tx.commit()?;
                Ok(true)
            })();
            match recorded {
                Ok(true) => app.brokers.stop(&arn).await,
                Ok(false) => {}
                Err(error) => tracing::error!(%arn, %error, "Cannot record Kafka broker failure"),
            }
        }
        if let Err(error) = network::cleanup(&app).await {
            tracing::warn!(%error,"Cannot reconcile MSK network ownership");
        }
        if let Err(error) = role::reconcile(&app).await {
            tracing::warn!(%error,"Cannot reconcile MSK service-linked role ownership");
        }
        let deleting = (|| {
            let db = app.store.lock()?;
            let mut statement = db.prepare(
                "SELECT arn FROM msk_clusters WHERE json_extract(info,'$.state')='DELETING'",
            )?;
            Ok::<_, Error>(
                statement
                    .query_map([], |r| r.get::<_, String>(0))?
                    .collect::<Result<Vec<_>, _>>()?,
            )
        })();
        match deleting {
            Ok(arns) => {
                for arn in arns {
                    if let Err(error) = remove_cluster(&app, &arn).await {
                        tracing::warn!(%arn,%error,"MSK deletion retains pending broker logs and will retry");
                    }
                }
            }
            Err(error) => tracing::warn!(%error,"Cannot read pending MSK deletions"),
        }
        if let Err(error) = logging::tick(&app).await {
            tracing::warn!(%error,"Cannot collect MSK broker logs");
        }
    }
}

fn transport(input: &Value) -> Result<Value, Error> {
    let settings = &input["encryptionInfo"]["encryptionInTransit"];
    let mode = match settings.get("clientBroker") {
        None => "TLS",
        Some(value) => value
            .as_str()
            .filter(|v| matches!(*v, "TLS" | "TLS_PLAINTEXT" | "PLAINTEXT"))
            .ok_or_else(|| bad("Invalid clientBroker encryption setting"))?,
    };
    let encrypted = match settings.get("inCluster") {
        None => true,
        Some(value) => value
            .as_bool()
            .ok_or_else(|| bad("inCluster must be a boolean"))?,
    };
    let auth = &input["clientAuthentication"];
    let iam = auth["sasl"]["iam"]["enabled"] == true;
    let scram = auth["sasl"]["scram"]["enabled"] == true;
    if (scram || iam) && mode == "PLAINTEXT" {
        return Err(bad("SASL requires TLS client encryption"));
    }
    for setting in [
        auth,
        &auth["sasl"],
        &auth["sasl"]["scram"],
        &auth["sasl"]["iam"],
        &auth["tls"],
        &auth["unauthenticated"],
    ] {
        if !setting.is_null() && !setting.is_object() {
            return Err(bad("Authentication settings must be objects"));
        }
        if setting
            .get("enabled")
            .is_some_and(|value| !value.is_boolean())
        {
            return Err(bad("Authentication enabled settings must be booleans"));
        }
    }
    if auth["tls"]
        .get("certificateAuthorityArnList")
        .is_some_and(|value| !value.is_array())
    {
        return Err(bad("certificateAuthorityArnList must be an array"));
    }
    if auth["tls"]["enabled"] == true
        || auth["tls"]["certificateAuthorityArnList"]
            .as_array()
            .is_some_and(|v| !v.is_empty())
    {
        return Err(Error::unsupported("MSK client certificate authentication"));
    }
    if !scram && !iam && auth["unauthenticated"]["enabled"] == false {
        return Err(bad("An authentication method must be enabled"));
    }
    Ok(json!({"clientBroker":mode,"inCluster":encrypted}))
}
fn tls_acceptor(directory: &std::path::Path) -> Result<tokio_rustls::TlsAcceptor, Error> {
    use tokio_rustls::rustls::{
        self,
        pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
    };
    let certificates = CertificateDer::pem_file_iter(directory.join("server.crt"))
        .map_err(runtime_error)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(runtime_error)?;
    let key = PrivateKeyDer::from_pem_file(directory.join("server.key")).map_err(runtime_error)?;
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(runtime_error)?
    .with_no_client_auth()
    .with_single_cert(certificates, key)
    .map_err(runtime_error)?;
    Ok(tokio_rustls::TlsAcceptor::from(Arc::new(config)))
}
