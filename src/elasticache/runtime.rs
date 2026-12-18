use super::*;
use std::{
    collections::HashMap,
    fs::{self, OpenOptions},
    net::{Ipv4Addr, TcpListener},
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::UnixStream,
    process::{Child, Command},
    sync::Mutex,
};

mod logging;

/// Native Redis children and their persistent data directories.
pub struct Caches {
    executables: Vec<PathBuf>,
    pub(super) identity: Option<super::iam::Identity>,
    runtimes: tokio::sync::OnceCell<Vec<super::engine::Runtime>>,
    pub(super) root: PathBuf,
    memory_unit_mib: u64,
    pub(super) serverless_limits:
        std::sync::Mutex<HashMap<String, std::sync::Arc<super::serverless::Rate>>>,
    pub(super) encrypted: crate::encrypted_storage::Storage,
    pub(super) children: Mutex<HashMap<String, Child>>,
    pub(super) transports: Mutex<HashMap<String, super::transport::Listener>>,
    pub(super) migration_proxies: Mutex<HashMap<String, super::serverless_migration::Proxy>>,
    pub(super) endpoints: Mutex<HashMap<String, super::endpoints::Endpoints>>,
}
impl Caches {
    /// Public CA for clients of this runtime; never includes private key material.
    pub fn certificate_authority(&self) -> Result<Option<String>, Error> {
        crate::tls::certificate_authority(&self.root.join("tls"))
    }

    pub fn new(executable: PathBuf, data: &Path) -> Result<Self, Box<dyn std::error::Error>> {
        let root = data.with_extension("elasticache");
        private_directory(&root)?;
        let executable = if executable.components().count() > 1 {
            fs::canonicalize(executable)?
        } else {
            executable
        };
        Ok(Self {
            executables: vec![executable],
            identity: None,
            runtimes: tokio::sync::OnceCell::new(),
            encrypted: crate::encrypted_storage::Storage::new(&fs::canonicalize(&root)?),
            root: fs::canonicalize(root)?,
            memory_unit_mib: 128,
            serverless_limits: std::sync::Mutex::new(HashMap::new()),
            children: Mutex::new(HashMap::new()),
            migration_proxies: Mutex::new(HashMap::new()),
            endpoints: Mutex::new(HashMap::new()),
            transports: Mutex::new(HashMap::new()),
        })
    }
    /// Bind IAM token verification to this runtime's credential store and discovery.
    pub fn with_identity(
        mut self,
        store: std::sync::Arc<Store>,
        #[cfg(feature = "discovery")] services: Option<crate::discovery::Discovery>,
    ) -> Self {
        self.identity = Some(super::iam::Identity {
            store,
            #[cfg(feature = "discovery")]
            services,
        });
        self
    }
    /// Select the native gocryptfs executable for encrypted caches and backups.
    pub fn with_encryption_runtime(mut self, executable: PathBuf) -> Self {
        self.encrypted.executable = executable;
        self
    }
    /// Local memory budget for a micro node; larger node sizes scale this unit.
    pub fn with_memory_unit_mib(mut self, mib: u64) -> Result<Self, Error> {
        if !(1..=1048576).contains(&mib) {
            return Err(invalid("Cache memory unit must be 1 to 1048576 MiB"));
        }
        self.memory_unit_mib = mib;
        Ok(self)
    }
    fn maxmemory(&self, doc: &Value) -> Result<u64, Error> {
        if let Some(bytes) = doc["Local"]["MaxMemory"].as_u64() {
            return Ok(bytes);
        }
        Ok(
            super::engine::memory_units(required(doc, "CacheNodeType")?)?
                * self.memory_unit_mib
                * 1024
                * 1024,
        )
    }
    pub(super) fn directory(&self, doc: &Value) -> Result<PathBuf, Error> {
        let id = required(&doc["Local"], "Id")?;
        uuid::Uuid::parse_str(id)
            .map_err(|_| Error::internal("Invalid cache directory identifier"))?;
        let root = if doc["AtRestEncryptionEnabled"] == true {
            self.encrypted.path().map_err(runtime_error)?
        } else {
            &self.root
        };
        Ok(root.join(id))
    }
    /// Add another installed Redis or Valkey version without changing existing caches.
    pub fn with_runtimes(
        mut self,
        paths: Vec<PathBuf>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        for path in paths {
            self.executables.push(if path.components().count() > 1 {
                fs::canonicalize(path)?
            } else {
                path
            });
        }
        Ok(self)
    }
    pub(super) async fn catalog(&self) -> Result<&Vec<super::engine::Runtime>, Error> {
        self.runtimes
            .get_or_try_init(|| async {
                let mut runtimes = vec![];
                for (index, path) in self.executables.iter().enumerate() {
                    match super::engine::Runtime::inspect(path).await {
                        Ok(runtime) => runtimes.push(runtime),
                        // The legacy default need not be installed for a Valkey-only host.
                        Err(_)
                            if index == 0
                                && path == Path::new("redis-server")
                                && self.executables.len() > 1 => {}
                        Err(error) => return Err(error),
                    }
                }
                runtimes.sort_by_key(|r| super::engine::version(&r.version).unwrap_or_default());
                Ok(runtimes)
            })
            .await
    }
    pub(super) async fn engine(&self, input: &Value) -> Result<&super::engine::Runtime, Error> {
        let engine = text(input, "Engine").unwrap_or("redis");
        let requested = text(input, "EngineVersion");
        if let Some(version) = requested {
            super::engine::version(version)?;
        }
        self.catalog()
            .await?
            .iter()
            .rev()
            .find(|r| {
                r.engine == engine
                    && requested
                        .is_none_or(|v| r.version == v || r.version.starts_with(&format!("{v}.")))
            })
            .ok_or_else(|| {
                invalid(format!(
                    "No installed native {engine} runtime matches {}",
                    requested.unwrap_or("the requested engine")
                ))
            })
    }
    pub(super) fn child_command(&self, executable: &Path) -> Command {
        let mut cmd = Command::new(executable);
        cmd.kill_on_drop(true);
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::process::CommandExt;
            let parent = nix::unistd::getpid();
            unsafe {
                cmd.as_std_mut().pre_exec(move || {
                    nix::sys::prctl::set_pdeathsig(nix::sys::signal::Signal::SIGTERM)
                        .map_err(std::io::Error::from)?;
                    if nix::unistd::getppid() != parent {
                        return Err(std::io::Error::from(nix::errno::Errno::ECHILD));
                    }
                    Ok(())
                });
            }
        }
        cmd
    }
    pub(super) async fn validate_acl(&self, user: &Value) -> Result<(), Error> {
        let engine = self.engine(user).await?;
        let doc = json!({"Local":{"Id":uuid::Uuid::new_v4().to_string()}});
        let directory = self.directory(&doc)?;
        private_directory(&directory).map_err(runtime_error)?;
        let result=async {
            let rules=super::rbac::rules(user)?.into_iter().map(|v|json!(v).to_string()).collect::<Vec<_>>().join(" ");
            // Use the pinned native engine's ACL parser, including command and
            // selector validation. This process has no network listener or data.
            fs::write(directory.join("redis.conf"),format!("port 0\nunixsocket admin.sock\nunixsocketperm 700\nsave \"\"\nappendonly no\nuser validation {rules}\n")).map_err(runtime_error)?;
            let log=OpenOptions::new().create(true).append(true).open(directory.join("redis.log")).map_err(runtime_error)?;
            let mut child=self.child_command(&engine.executable).arg(directory.join("redis.conf")).current_dir(&directory).stdin(Stdio::null()).stdout(log.try_clone().map_err(runtime_error)?).stderr(log).spawn().map_err(runtime_error)?;
            let result=async {
                for _ in 0..100 {
                    if child.try_wait().map_err(runtime_error)?.is_some() {
                        let log=fs::read_to_string(directory.join("redis.log")).map_err(runtime_error)?;
                        return Err(if log.contains("Error in user declaration") || log.contains("Error loading ACL rule") {invalid("Redis rejected AccessString: invalid ACL rule, command, category or selector")}else{runtime_error("Redis ACL validation failed to start")});
                    }
                    if command(self,&doc,&["PING".into()]).await.is_ok(){return Ok(());}
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Err(runtime_error("Redis ACL validation timed out"))
            }.await;
            stop_child(&mut child).await;
            result
        }.await;
        fs::remove_dir_all(directory).map_err(runtime_error)?;
        result
    }
    pub(super) async fn start(
        &self,
        store: &Store,
        live: &mut HashMap<String, Child>,
        doc: &Value,
    ) -> Result<bool, Error> {
        let id = required(&doc["Local"], "Id")?;
        if doc["AtRestEncryptionEnabled"] == true {
            self.encrypted.ensure().await.map_err(runtime_error)?;
        }
        let directory = self.directory(doc)?;
        if let Some(child) = live.get_mut(id) {
            if child.try_wait().map_err(runtime_error)?.is_none() {
                return Ok(false);
            }
            live.remove(id);
        }
        let manifest = directory.join("appendonlydir/appendonly.aof.manifest");
        if doc["Local"]["Initialized"] == true && !manifest.exists() {
            return Err(runtime_error(
                "Saved cache data is missing; refusing to replace it with an empty cache",
            ));
        }
        wait_previous(&directory).await?;
        super::snapshots::seed(self, doc)?;
        private_directory(&directory).map_err(runtime_error)?;
        let ctx = context(doc)?;
        let group = load(
            &*store.lock()?,
            &ctx,
            "parametergroup",
            required(&doc["CacheParameterGroup"], "CacheParameterGroupName")?,
        )?;
        let node = &doc["CacheNodes"][0];
        let mut config = format!(
            "daemonize no\nsupervised no\nbind {}\nport {}\nprotected-mode yes\ndir {}\npidfile {}\nlogfile \"\"\nappendonly yes\nappendfsync always\nsave \"\"\nmaxmemory {}\n",
            required(&node["Endpoint"], "Address")?,
            super::transport::ports(doc)?.0,
            json!(directory.to_string_lossy()),
            json!(directory.join("redis.pid").to_string_lossy()),
            self.maxmemory(doc)?
        );
        config.push_str("repl-diskless-sync-delay 0\nshutdown-on-sigterm force now\nunixsocket admin.sock\nunixsocketperm 700\n");
        if doc["TransitEncryptionEnabled"] == true {
            for (key, value) in self.tls_settings(store, doc).await? {
                config.push_str(&format!("{key} {}\n", json!(value)));
            }
        }
        if doc["Local"].get("Rbac").is_some() {
            config.push_str(&super::rbac::config(store, doc)?);
        } else if let Some(token) = text(&doc["Local"], "AuthToken") {
            config.push_str("user default on ~* &* +@all");
            for accepted in super::auth::tokens(doc) {
                config.push_str(&format!(" >{accepted}"));
            }
            config.push_str(&format!("\nmasterauth {}\n", json!(token)));
        }
        config.push_str(&super::cluster::configuration(doc)?);
        if doc["Local"].get("Shard").is_none()
            && let Some(replication) = text(doc, "ReplicationGroupId")
        {
            let topology = load(&*store.lock()?, &ctx, "replicationgroup", replication)?;
            let primary = required(&topology["Local"], "Primary")?;
            let source = if doc["CacheClusterId"] != primary {
                Some(load(&*store.lock()?, &ctx, "cluster", primary)?)
            } else { super::migration::upstream(&*store.lock()?, &ctx, &topology)? };
            if let Some(source) = source {
                config.push_str(&format!(
                    "replicaof {} {}\n",
                    required(&source["CacheNodes"][0]["Endpoint"], "Address")?,
                    source["CacheNodes"][0]["Endpoint"]["Port"]
                ));
            }
        }
        for (key, value) in settings(&group) {
            config.push_str(&format!("{key} {}\n", json!(value)));
        }
        fs::write(directory.join("redis.conf"), config).map_err(runtime_error)?;
        let log = OpenOptions::new()
            .create(true)
            .append(true)
            .open(directory.join("redis.log"))
            .map_err(runtime_error)?;
        let mut cmd = self.child_command(&self.engine(doc).await?.executable);
        cmd.arg(directory.join("redis.conf"))
            .current_dir(&directory)
            .stdin(Stdio::null())
            .stdout(log.try_clone().map_err(runtime_error)?)
            .stderr(log);
        let mut child = cmd.spawn().map_err(runtime_error)?;
        let pid = child
            .id()
            .ok_or_else(|| runtime_error("Redis has no process ID"))?;
        for _ in 0..100 {
            if child.try_wait().map_err(runtime_error)?.is_some() {
                return Err(runtime_error(
                    "Redis exited during startup; inspect redis.log",
                ));
            }
            if let Ok(info) = command(self, doc, &["INFO".into(), "server".into()]).await
                && String::from_utf8_lossy(&info)
                    .lines()
                    .any(|line| line == format!("process_id:{pid}"))
                && manifest.exists()
            {
                super::transport::bind(self, doc).await?;
                live.insert(id.into(), child);
                return Ok(true);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        stop_child(&mut child).await;
        Err(runtime_error("Redis did not become ready"))
    }
    pub(super) async fn tls_settings(
        &self,
        store: &Store,
        doc: &Value,
    ) -> Result<Vec<(String, String)>, Error> {
        let directory = self.directory(doc)?;
        let mut hosts = vec![required(&doc["CacheNodes"][0]["Endpoint"], "Address")?.to_owned()];
        if let Some(replication) = text(doc, "ReplicationGroupId") {
            let topology = load(
                &*store.lock()?,
                &context(doc)?,
                "replicationgroup",
                replication,
            )?;
            for endpoint in [&topology["ConfigurationEndpoint"], &topology["Local"]["ConfigurationReaderEndpoint"]] {
                if let Some(address) = text(endpoint,"Address") { hosts.push(address.to_owned()); }
            }
            for shard in topology["NodeGroups"].as_array().expect("shards") {
                for key in ["PrimaryEndpoint", "ReaderEndpoint"] {
                    hosts.push(required(&shard[key], "Address")?.to_owned());
                }
            }
        }
        let authority = self.root.join("tls");
        private_directory(&authority).map_err(runtime_error)?;
        crate::tls::ensure_certificate_for_hosts(
            &authority,
            &directory,
            &hosts.iter().map(String::as_str).collect::<Vec<_>>(),
        )
        .await
        .map_err(runtime_error)?;
        Ok(vec![
            (
                "tls-cert-file".into(),
                directory.join("server.crt").to_string_lossy().into_owned(),
            ),
            (
                "tls-key-file".into(),
                directory.join("server.key").to_string_lossy().into_owned(),
            ),
            (
                "tls-ca-cert-file".into(),
                authority.join("ca.crt").to_string_lossy().into_owned(),
            ),
            ("tls-auth-clients".into(), "no".into()),
            ("tls-replication".into(), "yes".into()),
            (
                "tls-port".into(),
                super::transport::ports(doc)?.1.to_string(),
            ),
        ])
    }
    pub async fn recover(&self, store: &Store) -> Result<(), Error> {
        if self.encrypted.exists() {
            self.encrypted.ensure().await.map_err(runtime_error)?;
        }
        let mut live = self.children.lock().await;
        super::global::parameters::recover(store)?;
        let clusters = all_clusters(store)?;
        for mut doc in clusters {
            let ctx = context(&doc)?;
            if doc["CacheClusterStatus"] == "deleting" {
                // Group reconciliation owns group members, including its final
                // snapshot barrier. Never remove those files ahead of it.
                if doc.get("ReplicationGroupId").is_none() {
                    if let Err(error) = self.delete_cluster(store, &mut live, &doc).await {
                        if error.code != "CacheRuntimeError" {
                            return Err(error);
                        }
                        tracing::warn!(%error,"Cache deletion remains pending");
                    }
                }
                continue;
            }
            if let Some(name) = text(&doc, "ReplicationGroupId")
                && load(&*store.lock()?, &ctx, "replicationgroup", name)?["Status"]
                    == "create-failed"
            {
                continue;
            }
            if doc["CacheClusterStatus"] == "failed" && doc["Local"]["Initialized"] != true {
                continue;
            }
            if let Err(error) = self.start(store, &mut live, &doc).await {
                if error.code == "CacheRuntimeError"
                    && doc.get("ReplicationGroupId").is_some()
                    && (doc["CacheClusterStatus"] == "creating"
                        || load(
                            &*store.lock()?,
                            &ctx,
                            "replicationgroup",
                            required(&doc, "ReplicationGroupId")?,
                        )?["Local"]["TransportUpdating"]
                            == true)
                {
                    tracing::warn!(%error,cluster=%doc["CacheClusterId"],"Pending cache startup will retry");
                    continue;
                }
                for (_, mut child) in live.drain() {
                    stop_child(&mut child).await;
                }
                return Err(error);
            }
            available(&mut doc);
            save_cluster(store, &doc)?;
        }
        super::replication::reconcile(store, self, &mut live).await?;
        super::snapshots::reconcile(store, self).await
    }
    pub(super) async fn delete_cluster(
        &self,
        store: &Store,
        live: &mut HashMap<String, Child>,
        doc: &Value,
    ) -> Result<(), Error> {
        super::snapshots::finish_final(store, self, live, doc).await?;
        let id = required(&doc["Local"], "Id")?;
        self.transports.lock().await.remove(id);
        if let Some(mut child) = live.remove(id) {
            stop_child(&mut child).await;
        }
        let directory = self.directory(doc)?;
        wait_previous(&directory).await?;
        logging::archive(self, store, &context(doc)?, doc)?;
        if directory.exists() {
            fs::remove_dir_all(directory).map_err(runtime_error)?;
        }
        remove(
            &*store.lock()?,
            &context(doc)?,
            "cluster",
            required(doc, "CacheClusterId")?,
        )?;
        Ok(())
    }
    /// Detect exited children and apply durable parameter updates.
    pub async fn tick(&self, store: &Store) -> Result<(), Error> {
        if self.encrypted.exists() {
            self.encrypted.ensure().await.map_err(runtime_error)?;
        }
        let mut live = self.children.lock().await;
        STALLED
            .scope(Default::default(), async {
                self.refresh(store, &mut live, all_clusters(store)?).await?;
                super::replication::reconcile(store, self, &mut live).await?;
                super::snapshots::reconcile(store, self).await?;
                super::updates::tick(store)
            })
            .await
    }
    pub(super) async fn refresh(
        &self,
        store: &Store,
        live: &mut HashMap<String, Child>,
        clusters: Vec<Value>,
    ) -> Result<(), Error> {
        for mut doc in clusters {
            if doc["CacheClusterStatus"] == "deleting" && doc.get("ReplicationGroupId").is_none() {
                if let Err(error) = self.delete_cluster(store, live, &doc).await {
                    if error.code != "CacheRuntimeError" {
                        return Err(error);
                    }
                    tracing::warn!(%error,"Cache deletion remains pending");
                }
                continue;
            }
            if doc["CacheClusterStatus"] == "deleting" {
                continue;
            }
            if doc["Local"]["RestartRequired"] == true {
                if doc["Local"].get("Shard").is_some()
                    && doc["Local"]["LegacyPlaintext"] == true
                    && let Err(error) = self.tls_settings(store, &doc).await
                {
                    tracing::warn!(%error,cluster=%doc["CacheClusterId"],"Cache TLS preparation will retry before native restart");
                    continue;
                }
                if let Some(mut child) = live.remove(required(&doc["Local"], "Id")?) {
                    stop_child(&mut child).await;
                }
                if let Err(error) = self.start(store, live, &doc).await {
                    tracing::warn!(%error,cluster=%doc["CacheClusterId"],"Cache upgrade will retry");
                    continue;
                }
                available(&mut doc);
                save_cluster(store, &doc)?;
            }
            if doc["Local"]["MemoryUpdating"] == true {
                if let Err(error) = command(
                    self,
                    &doc,
                    &[
                        "CONFIG".into(),
                        "SET".into(),
                        "maxmemory".into(),
                        self.maxmemory(&doc)?.to_string(),
                    ],
                )
                .await
                {
                    tracing::warn!(%error,cluster=%doc["CacheClusterId"],"Cache resize will retry");
                    continue;
                }
                super::transport::bind(self, &doc).await?;
                doc["Local"]
                    .as_object_mut()
                    .expect("local")
                    .remove("MemoryUpdating");
                doc["CacheClusterStatus"] = json!("available");
                save_cluster(store, &doc)?;
            }
            if doc["CacheClusterStatus"] != "available" {
                continue;
            }
            let id = required(&doc["Local"], "Id")?;
            let running = if let Some(child) = live.get_mut(id) {
                child.try_wait().map_err(runtime_error)?.is_none()
            } else {
                false
            };
            if !running {
                live.remove(id);
                doc["CacheClusterStatus"] = json!("failed");
                doc["CacheNodes"][0]["CacheNodeStatus"] = json!("failed");
                save_cluster(store, &doc)?;
                continue;
            }
            if doc["CacheParameterGroup"]["ParameterApplyStatus"] == "applying" {
                let group = load(
                    &*store.lock()?,
                    &context(&doc)?,
                    "parametergroup",
                    required(&doc["CacheParameterGroup"], "CacheParameterGroupName")?,
                )?;
                let mut args = vec!["CONFIG".into(), "SET".into()];
                for (k, v) in settings(&group) {
                    args.extend([k, v]);
                }
                if let Err(error) = command(self, &doc, &args).await {
                    tracing::warn!(%error,cluster=%doc["CacheClusterId"],"Cache parameter application remains pending");
                    continue;
                }
                doc["CacheParameterGroup"]["ParameterApplyStatus"] = json!("in-sync");
                save_cluster(store, &doc)?;
            }
        }
        Ok(())
    }
    pub async fn stop_all(&self) {
        self.endpoints.lock().await.clear();
        self.transports.lock().await.clear();
        for (_, mut child) in self.children.lock().await.drain() {
            stop_child(&mut child).await;
        }
        self.encrypted.stop().await;
    }
}
pub(super) async fn stop_child(child: &mut Child) {
    if let Some(pid) = child.id() {
        let _ = nix::sys::signal::kill(
            nix::unistd::Pid::from_raw(pid as i32),
            nix::sys::signal::Signal::SIGTERM,
        );
    }
    if tokio::time::timeout(Duration::from_secs(10), child.wait())
        .await
        .is_err()
    {
        let _ = child.kill().await;
    }
}
pub(super) async fn wait_previous(directory: &Path) -> Result<(), Error> {
    for _ in 0..200 {
        let alive = fs::read_to_string(directory.join("redis.pid"))
            .ok()
            .and_then(|v| v.trim().parse::<i32>().ok())
            .is_some_and(|pid| {
                pid > 0 && nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), None).is_ok()
            });
        if !alive {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Err(runtime_error(
        "Previous Redis process still owns this cache directory",
    ))
}
pub(super) fn private_directory(path: &Path) -> std::io::Result<()> {
    fs::create_dir_all(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}
pub(super) fn runtime_error(error: impl std::fmt::Display) -> Error {
    let mut result = Error::new("CacheRuntimeError", error.to_string());
    result.status = StatusCode::SERVICE_UNAVAILABLE;
    result
}
pub(super) fn context(doc: &Value) -> Result<Context, Error> {
    let parts: Vec<_> = required(doc, "ARN")?.split(':').collect();
    Ok(Context {
        account: parts[4].into(),
        region: parts[3].into(),
        endpoint: String::new(),
        identity: None,
        access_key: String::new(),
    })
}
fn all_clusters(store: &Store) -> Result<Vec<Value>, Error> {
    let db = store.lock()?;
    let mut stmt=db.prepare("SELECT document FROM elasticache_resources WHERE kind='cluster' ORDER BY account,region,name")?;
    stmt.query_map([], |r| r.get::<_, String>(0))?
        .map(|r| Ok(serde_json::from_str(&r?)?))
        .collect()
}
pub(super) fn save_cluster(store: &Store, doc: &Value) -> Result<(), Error> {
    save(
        &*store.lock()?,
        &context(doc)?,
        "cluster",
        required(doc, "CacheClusterId")?,
        doc,
    )
}
pub(super) fn available(doc: &mut Value) {
    doc["CacheClusterStatus"] = json!("available");
    doc["Local"]["Initialized"] = json!(true);
    doc["Local"]
        .as_object_mut()
        .expect("local")
        .remove("RestartRequired");
    doc["Local"]
        .as_object_mut()
        .expect("local")
        .remove("MemoryUpdating");
    doc["Local"]
        .as_object_mut()
        .expect("local")
        .remove("RestoreSnapshotId");
    doc["CacheParameterGroup"]["ParameterApplyStatus"] = json!("in-sync");
    doc["CacheNodes"][0]["CacheNodeStatus"] = json!("available");
}
// A tick holds the process lock across all groups. Probe before issuing
// mutations and skip further waits on a stalled node until the next tick.
tokio::task_local! {
    static STALLED: std::cell::RefCell<std::collections::HashSet<String>>;
}

async fn connection(caches: &Caches, doc: &Value) -> Result<BufReader<UnixStream>, Error> {
    let id = required(&doc["Local"], "Id")?;
    match STALLED.try_with(|nodes| nodes.borrow().contains(id)) {
        Err(_) => return connect(caches, doc).await,
        Ok(true) => return Err(runtime_error("Redis control probe timed out")),
        Ok(false) => {}
    }
    let probe = async {
        let mut native = Native(connect(caches, doc).await?);
        if native.send(&["PING"]).await?.is_empty() {
            return Err(runtime_error("Redis control connection closed"));
        }
        Ok(native.0)
    };
    tokio::time::timeout(Duration::from_millis(100), probe)
        .await
        .map_err(|_| {
            STALLED.with(|nodes| nodes.borrow_mut().insert(id.to_owned()));
            runtime_error("Redis control probe timed out")
        })?
}

async fn connect(caches: &Caches, doc: &Value) -> Result<BufReader<UnixStream>, Error> {
    use std::os::fd::AsRawFd;
    // /proc keeps the Unix socket address short even for long data paths.
    let directory = fs::File::open(caches.directory(doc)?).map_err(runtime_error)?;
    let socket = UnixStream::connect(format!(
        "/proc/self/fd/{}/admin.sock",
        directory.as_raw_fd()
    ))
    .await
    .map_err(runtime_error)?;
    let mut reader = BufReader::new(socket);
    let mut credentials = vec![];
    if let Some(password) = text(&doc["Local"]["Rbac"], "ControlPassword") {
        credentials.push(vec![
            "AUTH".into(),
            super::rbac::CONTROL.into(),
            password.into(),
        ]);
    }
    let tokens = super::auth::control_tokens(doc);
    let required_auth = !tokens.is_empty()
        && doc["Local"]["PreviousAuthTokens"]
            .as_array()
            .is_none_or(|v| !v.is_empty());
    credentials.extend(tokens.into_iter().map(|token| vec!["AUTH".into(), token]));
    if !credentials.is_empty() {
        let mut authenticated = false;
        for request_args in credentials {
            reader
                .get_mut()
                .write_all(&request(&request_args))
                .await
                .map_err(runtime_error)?;
            let mut response = String::new();
            reader
                .read_line(&mut response)
                .await
                .map_err(runtime_error)?;
            if response == "+OK\r\n" {
                authenticated = true;
                break;
            }
        }
        if !authenticated && required_auth {
            return Err(runtime_error("Redis control authentication failed"));
        }
    }
    Ok(reader)
}
pub(super) async fn acl_users(caches: &Caches, doc: &Value) -> Result<Vec<String>, Error> {
    tokio::time::timeout(Duration::from_secs(2), async {
        let mut reader = connection(caches, doc).await?;
        reader
            .get_mut()
            .write_all(&request(&["ACL".into(), "USERS".into()]))
            .await
            .map_err(runtime_error)?;
        let mut line = String::new();
        reader.read_line(&mut line).await.map_err(runtime_error)?;
        let count = line
            .strip_prefix('*')
            .and_then(|s| s.trim().parse::<usize>().ok())
            .filter(|n| *n <= 100_000)
            .ok_or_else(|| runtime_error("Invalid Redis user list"))?;
        let mut users = Vec::with_capacity(count);
        for _ in 0..count {
            line.clear();
            reader.read_line(&mut line).await.map_err(runtime_error)?;
            let length = line
                .strip_prefix('$')
                .and_then(|s| s.trim().parse::<usize>().ok())
                .filter(|n| *n < 65536)
                .ok_or_else(|| runtime_error("Invalid Redis username length"))?;
            let mut bytes = vec![0; length + 2];
            reader.read_exact(&mut bytes).await.map_err(runtime_error)?;
            bytes.truncate(length);
            users.push(String::from_utf8(bytes).map_err(runtime_error)?);
        }
        Ok(users)
    })
    .await
    .map_err(|_| runtime_error("Redis user list timed out"))?
}
// Reuse authenticated Unix connections for bulk topology operations.
pub(super) struct Native(BufReader<UnixStream>);
impl Native {
    pub(super) async fn open(caches: &Caches, doc: &Value) -> Result<Self, Error> {
        tokio::time::timeout(Duration::from_secs(2), connection(caches, doc))
            .await
            .map_err(|_| runtime_error("Redis control connection timed out"))?
            .map(Self)
    }
    async fn send(&mut self, args: &[impl AsRef<[u8]>]) -> Result<String, Error> {
        self.0
            .get_mut()
            .write_all(&request_bytes(args))
            .await
            .map_err(runtime_error)?;
        let mut line = String::new();
        self.0.read_line(&mut line).await.map_err(runtime_error)?;
        Ok(line)
    }
    async fn bulk(&mut self, line: &str) -> Result<Vec<u8>, Error> {
        let len = line
            .strip_prefix('$')
            .and_then(|value| value.trim().parse::<usize>().ok())
            .filter(|len| *len <= 512 * 1024 * 1024)
            .ok_or_else(|| runtime_error("Invalid Redis response length"))?;
        let mut result = vec![0; len + 2];
        self.0
            .read_exact(&mut result)
            .await
            .map_err(runtime_error)?;
        if &result[len..] != b"\r\n" {
            return Err(runtime_error("Invalid Redis bulk terminator"));
        }
        result.truncate(len);
        Ok(result)
    }
    pub(super) async fn command(&mut self, args: &[impl AsRef<[u8]>]) -> Result<Vec<u8>, Error> {
        tokio::time::timeout(Duration::from_secs(2), async {
            let line = self.send(args).await?;
            if let Some(value) = line.strip_prefix('+').or_else(|| line.strip_prefix(':')) {
                return Ok(value.trim_end_matches("\r\n").as_bytes().to_vec());
            }
            if line.starts_with('$') {
                return self.bulk(&line).await;
            }
            Err(runtime_error(format!(
                "Redis command failed: {}",
                line.trim()
            )))
        })
        .await
        .map_err(|_| runtime_error("Redis command timed out"))?
    }
    pub(super) async fn batch(&mut self, commands: &[Vec<String>]) -> Result<(), Error> {
        if commands.is_empty() {
            return Ok(());
        }
        tokio::time::timeout(Duration::from_secs(2), async {
            let mut wire = vec![];
            for command in commands {
                wire.extend(request(command));
            }
            self.0
                .get_mut()
                .write_all(&wire)
                .await
                .map_err(runtime_error)?;
            for _ in commands {
                let mut line = String::new();
                self.0.read_line(&mut line).await.map_err(runtime_error)?;
                if !line.starts_with('+') && !line.starts_with(':') {
                    return Err(runtime_error(format!(
                        "Redis topology command failed: {}",
                        line.trim()
                    )));
                }
            }
            Ok(())
        })
        .await
        .map_err(|_| runtime_error("Redis topology batch timed out"))?
    }
    pub(super) async fn array(
        &mut self,
        args: &[impl AsRef<[u8]>],
        limit: usize,
    ) -> Result<Vec<Vec<u8>>, Error> {
        tokio::time::timeout(Duration::from_secs(2), async {
            let line = self.send(args).await?;
            let count = line
                .strip_prefix('*')
                .and_then(|value| value.trim().parse::<usize>().ok())
                .filter(|count| *count <= limit)
                .ok_or_else(|| runtime_error("Invalid Redis bulk array"))?;
            let mut keys = Vec::with_capacity(count);
            for _ in 0..count {
                let mut line = String::new();
                self.0.read_line(&mut line).await.map_err(runtime_error)?;
                keys.push(self.bulk(&line).await?);
            }
            Ok(keys)
        })
        .await
        .map_err(|_| runtime_error("Redis array response timed out"))?
    }
    pub(super) async fn keys(&mut self, slot: usize) -> Result<Vec<Vec<u8>>, Error> {
        self.array(&["CLUSTER", "GETKEYSINSLOT", &slot.to_string(), "128"], 128).await
    }
    pub(super) async fn libraries(
        &mut self,
    ) -> Result<BTreeMap<Vec<u8>, (Vec<u8>, Vec<Vec<u8>>)>, Error> {
        tokio::time::timeout(Duration::from_secs(2), async {
            let line = self.send(&["FUNCTION", "LIST", "WITHCODE"]).await?;
            let count = |line: &str| {
                line.strip_prefix('*')
                    .and_then(|value| value.trim().parse::<usize>().ok())
                    .filter(|count| *count <= 65536)
                    .ok_or_else(|| runtime_error("Invalid Redis function array"))
            };
            let mut libraries = BTreeMap::new();
            for _ in 0..count(&line)? {
                let mut line = String::new();
                self.0.read_line(&mut line).await.map_err(runtime_error)?;
                let fields = count(&line)?;
                if fields % 2 != 0 {
                    return Err(runtime_error("Invalid Redis function fields"));
                }
                let mut name = None;
                let mut code = None;
                let mut names = Vec::new();
                for _ in 0..fields / 2 {
                    line.clear();
                    self.0.read_line(&mut line).await.map_err(runtime_error)?;
                    let key = self.bulk(&line).await?;
                    // Preserve nesting to distinguish function names from descriptions
                    // and flags, while keeping library source and names binary-safe.
                    let mut pending = vec![1];
                    let mut function_name = false;
                    while let Some(remaining) = pending.last_mut() {
                        if *remaining == 0 {
                            pending.pop();
                            continue;
                        }
                        *remaining -= 1;
                        let is_key = *remaining % 2 == 1;
                        line.clear();
                        self.0.read_line(&mut line).await.map_err(runtime_error)?;
                        if line.starts_with('*') {
                            pending.push(count(&line)?);
                        } else if line != "$-1\r\n" && !line.starts_with('+') {
                            // Native engines return flags such as +no-writes as simple strings.
                            let value = self.bulk(&line).await?;
                            if key == b"library_name" {
                                name = Some(value);
                            } else if key == b"library_code" {
                                code = Some(value);
                            } else if key == b"functions" && pending.len() == 3 {
                                if is_key {
                                    function_name = value == b"name";
                                } else if function_name {
                                    names.push(value);
                                }
                            }
                        }
                    }
                }
                libraries.insert(
                    name.ok_or_else(|| runtime_error("Missing function library name"))?,
                    (
                        code.ok_or_else(|| runtime_error("Missing function library code"))?,
                        names,
                    ),
                );
            }
            Ok(libraries)
        })
        .await
        .map_err(|_| runtime_error("Redis function list timed out"))?
    }
}
pub(super) async fn command(
    caches: &Caches,
    doc: &Value,
    args: &[String],
) -> Result<Vec<u8>, Error> {
    Native::open(caches, doc).await?.command(args).await
}

fn request(args: &[String]) -> Vec<u8> {
    request_bytes(args)
}
pub(super) fn request_bytes(args: &[impl AsRef<[u8]>]) -> Vec<u8> {
    let mut data = format!("*{}\r\n", args.len()).into_bytes();
    for arg in args {
        let arg = arg.as_ref();
        data.extend(format!("${}\r\n", arg.len()).bytes());
        data.extend(arg);
        data.extend(b"\r\n");
    }
    data
}

/// Handle native cluster operations and configuration changes.
pub async fn dispatch(
    store: &Store,
    caches: &Caches,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    dispatch_discovered(
        store,
        caches,
        ctx,
        action,
        input,
        #[cfg(feature = "discovery")]
        None,
    )
    .await
}

pub async fn dispatch_discovered(
    store: &Store,
    caches: &Caches,
    ctx: &Context,
    action: &str,
    input: &Value,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    if matches!(
        action,
        "CreateServerlessCache"
            | "ModifyServerlessCache"
            | "DeleteServerlessCache"
    ) {
        let result = super::serverless::dispatch(
            store,
            caches,
            ctx,
            action,
            input,
            #[cfg(feature = "discovery")]
            services,
        )
        .await;
        #[cfg(feature = "discovery")]
        if let Err(error) = caches.cleanup_networks(store, services).await {
            tracing::warn!(%error,"ElastiCache network cleanup will retry");
        }
        return result;
    }
    // Backing snapshots are managed through the serverless snapshot API.
    for key in ["SnapshotName", "SourceSnapshotName"] {
        if let Some(name) = text(input, key)
            && let Ok(doc) = load(&*store.lock()?, ctx, "snapshot", &name.to_lowercase())
            && doc.get("ServerlessCacheSnapshotName").is_some()
        {
            return Err(invalid("Manage this snapshot through the serverless snapshot API"));
        }
    }
    // Backing nodes are private serverless implementation resources.
    for (key, kind) in [
        ("ReplicationGroupId", "replicationgroup"),
        ("CacheClusterId", "cluster"),
        ("CacheSubnetGroupName", "subnetgroup"),
    ] {
        if let Some(id) = text(input, key) {
            let db = store.lock()?;
            if let Ok(doc) = load(&db, ctx, kind, id) {
                if doc["Local"].get("Serverless").is_some() {
                    return Err(invalid(
                        "Manage this resource through the serverless cache API",
                    ));
                }
            }
        }
    }
    if action == "DescribeCacheEngineVersions" {
        return super::engine::describe(
            ctx,
            input,
            caches
                .catalog()
                .await?
                .iter()
                .map(super::engine::Runtime::description)
                .collect(),
        );
    }
    // Metadata reads use the last committed state. The monitor owns native retries.
    if action.starts_with("Describe") || action.starts_with("List") {
        return handle(store, ctx, action, input);
    }
    if matches!(
        action,
        "CreateCacheSubnetGroup" | "ModifyCacheSubnetGroup" | "DeleteCacheSubnetGroup"
    ) {
        #[cfg(feature = "discovery")]
        return handle_discovered(store, ctx, action, input, services).await;
        #[cfg(not(feature = "discovery"))]
        return handle(store, ctx, action, input);
    }
    let result = dispatch_checked(
        store,
        caches,
        ctx,
        action,
        input,
        #[cfg(feature = "discovery")]
        services,
    )
    .await;
    #[cfg(feature = "discovery")]
    if let Err(error) = caches.cleanup_networks(store, services).await {
        tracing::warn!(%error,"ElastiCache network cleanup will retry");
    }
    result
}

impl Caches {
    /// Release EC2 references left by deleted caches or interrupted creation.
    #[cfg(feature = "discovery")]
    pub async fn cleanup_networks(
        &self,
        store: &Store,
        services: Option<&crate::discovery::Discovery>,
    ) -> Result<(), Error> {
        let _live = self.children.lock().await;
        network::cleanup(store, services).await
    }
}

async fn dispatch_checked(
    store: &Store,
    caches: &Caches,
    ctx: &Context,
    action: &str,
    input: &Value,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    let inherited;
    let input = if action == "CreateReplicationGroup" && input.get("GlobalReplicationGroupId").is_some() {
        inherited = super::global::prepare(&*store.lock()?, ctx, input)?;
        &inherited
    } else {input};
    if matches!(action,"ModifyReplicationGroup"|"DeleteReplicationGroup"|"TestFailover"|"ModifyReplicationGroupShardConfiguration") {
        let group=load(&*store.lock()?,ctx,"replicationgroup",required(input,"ReplicationGroupId")?)?;
        if super::global::owns(&group) { return Err(Error::new("InvalidReplicationGroupState","Manage or disassociate the global datastore before changing this member")); }
    }
    if caches.encrypted.exists() || boolean(input, "AtRestEncryptionEnabled", false)? {
        caches.encrypted.ensure().await.map_err(runtime_error)?;
    }
    if action == "ExportServerlessCacheSnapshot" || (action == "CopySnapshot" && input.get("TargetBucket").is_some()) {
        return super::snapshots::export(store, caches, ctx, action, input,
            #[cfg(feature = "discovery")] services,
        ).await;
    }
    if action == "CreateCacheCluster"
        || action == "CreateReplicationGroup" && text(input, "ClusterMode") == Some("disabled")
    {
        if let Some(name) = text(input, "CacheParameterGroupName") {
            if load(&*store.lock()?, ctx, "parametergroup", name)?["Parameters"]["cluster-enabled"]
                ["ParameterValue"]
                == "yes"
            {
                return Err(invalid(
                    "Cluster-enabled parameters require a cluster-mode replication group",
                ));
            }
        }
    }
    let mut resolved;
    let input = if matches!(action, "CreateCacheCluster" | "CreateReplicationGroup") {
        if input.get("SnapshotName").is_some() && !members(input, "SnapshotArns")?.is_empty() {
            return Err(Error::new("InvalidParameterCombination", "Specify SnapshotName or SnapshotArns, not both"));
        }
        let runtime = caches.engine(input).await?;
        resolved = input.clone();
        resolved["Engine"] = json!(runtime.engine);
        resolved["EngineVersion"] = json!(runtime.version);
        &resolved
    } else {
        input
    };
    let mut live = caches.children.lock().await;
    super::migration::guard(&*store.lock()?,ctx,action,input)?;
    if matches!(action,"PrepareMigration"|"StopMigration") || (input.get("ServerlessCacheName").is_some() && matches!(action,"StartMigration"|"CompleteMigration")) {
        return super::serverless_migration::dispatch(store,caches,&mut live,ctx,action,input).await;
    }
    if matches!(action,"TestMigration"|"StartMigration"|"CompleteMigration") {
        return super::migration::dispatch(store,caches,&mut live,ctx,action,input).await;
    }
    if action.contains("GlobalReplicationGroup") {
        return super::global::dispatch(store,caches,&mut live,ctx,action,input).await;
    }
    let mut updated;
    let input = if matches!(action, "ModifyCacheCluster" | "ModifyReplicationGroup")
        && (input.get("Engine").is_some() || input.get("EngineVersion").is_some())
    {
        let source = {
            let db = store.lock()?;
            if action == "ModifyCacheCluster" {
                load(&db, ctx, "cluster", required(input, "CacheClusterId")?)?
            } else {
                let group = load(
                    &db,
                    ctx,
                    "replicationgroup",
                    required(input, "ReplicationGroupId")?,
                )?;
                load(&db, ctx, "cluster", required(&group["Local"], "Primary")?)?
            }
        };
        let mut target = source.clone();
        if let Some(engine) = input.get("Engine") {
            if engine != &source["Engine"] {
                target.as_object_mut().unwrap().remove("EngineVersion");
            }
            target["Engine"] = engine.clone();
        }
        if let Some(version) = input.get("EngineVersion") {
            target["EngineVersion"] = version.clone();
        }
        let engine = caches.engine(&target).await?;
        updated = input.clone();
        updated["Engine"] = json!(engine.engine);
        updated["EngineVersion"] = json!(engine.version);
        &updated
    } else {
        input
    };
    if matches!(action, "CreateCacheCluster" | "ModifyCacheCluster" | "CreateReplicationGroup" | "ModifyReplicationGroup")
        && !members(input, "CacheSecurityGroupNames")?.is_empty()
        && (input.get("CacheSubnetGroupName").is_some()
            || !members(input, "SecurityGroupIds")?.is_empty())
    {
        return Err(Error::new(
            "InvalidParameterCombination",
            "Cache security groups cannot be combined with VPC subnet or security groups",
        ));
    }
    #[cfg(feature = "discovery")]
    let prepared = network::prepare(store, ctx, action, input, services).await?;
    #[cfg(not(feature = "discovery"))]
    let prepared: Option<network::Prepared> = None;
    if matches!(
        action,
        "CreateSnapshot" | "CopySnapshot" | "DeleteSnapshot"
            | "CreateServerlessCacheSnapshot"
            | "CopyServerlessCacheSnapshot" | "DeleteServerlessCacheSnapshot"
    ) {
        return super::snapshots::dispatch(store, caches, ctx, action, input).await;
    }
    if matches!(
        action,
        "CreateReplicationGroup"
            | "ModifyReplicationGroup"
            | "DeleteReplicationGroup"
            | "TestFailover"
            | "IncreaseReplicaCount"
            | "DecreaseReplicaCount"
            | "ModifyReplicationGroupShardConfiguration"
    ) {
        return super::replication::dispatch(
            store,
            caches,
            &mut live,
            ctx,
            action,
            input,
            prepared.as_ref(),
            #[cfg(feature = "discovery")]
            services,
        )
        .await;
    }
    if matches!(
        action,
        "CreateUser"
            | "ModifyUser"
            | "DeleteUser"
            | "CreateUserGroup"
            | "ModifyUserGroup"
            | "DeleteUserGroup"
    ) {
        return super::rbac::dispatch(store, caches, &mut live, ctx, action, input).await;
    }
    match action {
        "CreateCacheCluster" => {
            #[cfg(feature = "discovery")]
            let remote_role = role::selected(&*store.lock()?, services)?;
            #[cfg(not(feature = "discovery"))]
            let remote_role = false;
            let mut doc = {
                let mut db = store.lock()?;
                let tx = db.transaction()?;
                #[cfg_attr(not(feature = "discovery"), allow(unused_mut))]
                let mut doc = create(&tx, ctx, input, prepared.as_ref())?;
                if remote_role {
                    #[cfg(feature = "discovery")]
                    role::prepare(&tx, ctx, &mut doc)?;
                } else {
                    #[cfg(feature = "iam")]
                    crate::iam::ensure_service_linked_role(
                        &tx,
                        ctx,
                        "elasticache.amazonaws.com",
                        None,
                    )?;
                    save(&tx, ctx, "cluster", required(&doc, "CacheClusterId")?, &doc)?;
                    super::snapshots::seed_s3(&tx, caches, ctx, input, &doc)?;
                }
                tx.commit()?;
                doc
            };
            #[cfg(feature = "discovery")]
            if remote_role {
                role::acquire(ctx, &mut doc, services).await?;
                let mut db = store.lock()?;
                let tx = db.transaction()?;
                network::recheck(&tx, ctx, prepared.as_ref())?;
                let name = required(&doc, "CacheClusterId")?;
                absent(&tx, ctx, "cluster", name)?;
                save(&tx, ctx, "cluster", name, &doc)?;
                super::snapshots::seed_s3(&tx, caches, ctx, input, &doc)?;
                tx.commit()?;
            }
            if let Err(error) = caches.start(store, &mut live, &doc).await {
                doc["CacheClusterStatus"] = json!("failed");
                save_cluster(store, &doc)?;
                return Err(error);
            }
            available(&mut doc);
            save_cluster(store, &doc)?;
            Ok(json!({"CacheCluster":public(doc)}))
        }
        "DeleteCacheCluster" => {
            let name = required(input, "CacheClusterId")?.to_lowercase();
            let doc = {
                let mut db = store.lock()?;
                let tx = db.transaction()?;
                let mut doc = load(&tx, ctx, "cluster", &name)?;
                if doc.get("ReplicationGroupId").is_some() {
                    return Err(Error::new(
                        "InvalidCacheClusterState",
                        "Delete the replication group that owns this cluster",
                    ));
                }
                if doc["CacheClusterStatus"] != "deleting" {
                    super::snapshots::guard_source(&tx, ctx, &doc)?;
                }
                super::snapshots::prepare_final(&tx, ctx, &mut doc, input)?;
                doc["CacheClusterStatus"] = json!("deleting");
                save(&tx, ctx, "cluster", &name, &doc)?;
                tx.commit()?;
                doc
            };
            if let Err(error) = caches.delete_cluster(store, &mut live, &doc).await {
                if error.code != "CacheRuntimeError" {
                    return Err(error);
                }
                tracing::warn!(%error,"Accepted cache deletion will retry");
            }
            Ok(json!({"CacheCluster":public(doc)}))
        }
        "RebootCacheCluster" => {
            let name = required(input, "CacheClusterId")?.to_lowercase();
            let mut doc = load(&*store.lock()?, ctx, "cluster", &name)?;
            let ids = members(input, "CacheNodeIdsToReboot")?;
            if ids.len() != 1
                || ids.values().next().and_then(|v| v["Value"].as_str()) != Some("0001")
            {
                return Err(invalid("Specify cache node 0001"));
            }
            doc["CacheClusterStatus"] = json!("rebooting");
            save_cluster(store, &doc)?;
            if let Some(mut child) = live.remove(required(&doc["Local"], "Id")?) {
                stop_child(&mut child).await;
            }
            if let Err(error) = caches.start(store, &mut live, &doc).await {
                doc["CacheClusterStatus"] = json!("failed");
                save_cluster(store, &doc)?;
                return Err(error);
            }
            available(&mut doc);
            save_cluster(store, &doc)?;
            Ok(json!({"CacheCluster":public(doc)}))
        }
        "ModifyCacheCluster" => {
            let name = required(input, "CacheClusterId")?.to_lowercase();
            let mut doc = load(&*store.lock()?, ctx, "cluster", &name)?;
            if doc.get("ReplicationGroupId").is_some() {
                return Err(Error::new(
                    "InvalidCacheClusterState",
                    "Modify the replication group that owns this cluster",
                ));
            }
            if doc["CacheClusterStatus"] != "available" {
                return Err(Error::new(
                    "InvalidCacheClusterState",
                    "Cache must be available",
                ));
            }
            super::events::configure(&*store.lock()?, ctx, input, &mut doc)?;
            update_classic_groups(&*store.lock()?, ctx, input, std::slice::from_mut(&mut doc))?;
            super::engine::modify(&*store.lock()?, ctx, &mut doc, input)?;
            boolean(input, "ApplyImmediately", false)?;
            for (key, value) in input.as_object().expect("query") {
                match key.as_str() {
                    "Action" | "Version" | "CacheClusterId" | "ApplyImmediately" => {}
                    "CacheParameterGroupName" => {
                        let group = required(input, key)?.to_lowercase();
                        if load(&*store.lock()?, ctx, "parametergroup", &group)?["CacheParameterGroupFamily"]
                            != super::engine::family(
                                required(&doc, "Engine")?,
                                required(&doc, "EngineVersion")?,
                            )?
                        {
                            return Err(invalid(
                                "Parameter group family does not match the cache engine",
                            ));
                        }
                        doc["CacheParameterGroup"][key] = json!(group);
                        doc["CacheParameterGroup"]["ParameterApplyStatus"] = json!("applying");
                    }
                    "PreferredMaintenanceWindow" => {
                        window(required(input, key)?, true)?;
                        doc[key] = value.clone();
                    }
                    "SnapshotWindow" => {
                        window(required(input, key)?, false)?;
                        doc[key] = value.clone();
                    }
                    "AutoMinorVersionUpgrade" => {
                        doc[key] = json!(boolean(input, key, true)?);
                    }
                    "SnapshotRetentionLimit" => {
                        doc[key] = json!(super::automatic::retention(input, &doc)?);
                    }
                    "NotificationTopicArn" | "NotificationTopicStatus" => {}
                    "NumCacheNodes" if value == "1" => {}
                    "Engine" | "EngineVersion" | "CacheNodeType" => {}
                    "CacheSecurityGroupNames" if value == "" => {}
                    _ if key.starts_with("CacheSecurityGroupNames.CacheSecurityGroupName.") => {}
                    _ => {
                        return Err(Error::unsupported(&format!(
                            "ElastiCache ModifyCacheCluster {key}"
                        )));
                    }
                }
            }
            save_cluster(store, &doc)?;
            caches.refresh(store, &mut live, vec![doc]).await?;
            Ok(json!({"CacheCluster":public(load(&*store.lock()?,ctx,"cluster",&name)?)}))
        }
        "ModifyCacheParameterGroup" | "ResetCacheParameterGroup" => {
            let (result, affected) = {
                let mut db = store.lock()?;
                let tx = db.transaction()?;
                let result = parameter_change(&tx, ctx, action, input)?;
                tx.commit()?;
                result
            };
            caches.refresh(store, &mut live, affected).await?;
            Ok(result)
        }
        _ => handle(store, ctx, action, input),
    }
}

pub(super) fn update_classic_groups(
    db: &Connection, ctx: &Context, input: &Value, clusters: &mut [Value],
) -> Result<(), Error> {
    if !input.as_object().expect("query").keys().any(|key| {
        key == "CacheSecurityGroupNames" || key.starts_with("CacheSecurityGroupNames.CacheSecurityGroupName.")
    }) {
        return Ok(());
    }
    if clusters.iter().any(|doc| doc.get("CacheSubnetGroupName").is_some()
        || doc["SecurityGroups"].as_array().is_some_and(|groups| !groups.is_empty())) {
        return Err(Error::new(
            "InvalidParameterCombination",
            "Cache security groups cannot be associated with a VPC cache cluster",
        ));
    }
    let mut groups = vec![];
    let mut seen = BTreeSet::new();
    for value in members(input, "CacheSecurityGroupNames")?.into_values() {
        let name = required(&value, "Value")?.to_lowercase();
        if !seen.insert(name.clone()) {
            return Err(invalid("Duplicate cache security group"));
        }
        super::load(db, ctx, "securitygroup", &name)?;
        groups.push(json!({"CacheSecurityGroupName":name,"Status":"active"}));
    }
    for cluster in clusters {
        cluster["CacheSecurityGroups"] = json!(groups);
    }
    Ok(())
}

pub(super) fn create(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    prepared: Option<&network::Prepared>,
) -> Result<Value, Error> {
    network::recheck(db, ctx, prepared)?;
    let name = name(input, "CacheClusterId")?;
    absent(db, ctx, "cluster", &name)?;
    let engine = required(input, "Engine")?;
    let version = required(input, "EngineVersion")?;
    let family = super::engine::family(engine, version)?;
    let class = required(input, "CacheNodeType")?;
    super::engine::memory_units(class)?;
    if !class.starts_with("cache.")
        || !class
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'.')
    {
        return Err(invalid("Invalid CacheNodeType"));
    }
    for (key, value) in input.as_object().expect("query") {
        match key.as_str() {
            "Action"
            | "Version"
            | "CacheClusterId"
            | "NotificationTopicArn"
            | "CacheNodeType"
            | "Engine"
            | "CacheParameterGroupName"
            | "CacheSubnetGroupName"
            | "Port"
            | "PreferredAvailabilityZone"
            | "AutoMinorVersionUpgrade"
            | "PreferredMaintenanceWindow"
            | "SnapshotWindow"
            | "SnapshotName" => {}
            _ if key.starts_with("SnapshotArns.SnapshotArn.") => {}
            "EngineVersion" => {}
            "NumCacheNodes" if value == "1" => {}
            "AZMode" if value == "single-az" => {}
            "NetworkType" | "IpDiscovery" if value == "ipv4" => {}
            "TransitEncryptionEnabled" | "TransitEncryptionMode" | "AuthToken" => {}
            "SnapshotRetentionLimit" | "AtRestEncryptionEnabled" => {}
            "SecurityGroupIds" if value == "" => {}
            "CacheSecurityGroupNames" if value == "" => {}
            _ if key.starts_with("Tags.Tag.")
                || key.starts_with("SecurityGroupIds.SecurityGroupId.")
                || key.starts_with("CacheSecurityGroupNames.CacheSecurityGroupName.") => {}
            _ => {
                return Err(Error::unsupported(&format!(
                    "ElastiCache CreateCacheCluster {key}"
                )));
            }
        }
    }
    let encrypted = boolean(input, "TransitEncryptionEnabled", false)?;
    if let Some(mode) = text(input, "TransitEncryptionMode") {
        if !encrypted {
            return Err(invalid(
                "TransitEncryptionMode requires TransitEncryptionEnabled=true",
            ));
        }
        if !matches!(mode, "preferred" | "required") {
            return Err(invalid(
                "TransitEncryptionMode must be preferred or required",
            ));
        }
    }
    let token = input
        .get("AuthToken")
        .map(|_| required(input, "AuthToken"))
        .transpose()?;
    if let Some(token) = token {
        super::auth::validate(
            token,
            encrypted,
            text(input, "TransitEncryptionMode").unwrap_or("required"),
        )?;
    }
    let default = format!("default.{family}");
    let group = text(input, "CacheParameterGroupName")
        .unwrap_or(&default)
        .to_lowercase();
    if load(db, ctx, "parametergroup", &group)?["CacheParameterGroupFamily"] != family {
        return Err(invalid(
            "Parameter group family does not match the cache engine",
        ));
    }
    let port = text(input, "Port")
        .map(|v| {
            v.parse::<u16>()
                .ok()
                .filter(|p| *p > 0)
                .ok_or_else(|| invalid("Port must be 1 to 65535"))
        })
        .transpose()?
        .unwrap_or(6379);
    let address = allocate_address(port)?;
    let maintenance = text(input, "PreferredMaintenanceWindow").unwrap_or("sun:05:00-sun:06:00");
    window(maintenance, true)?;
    let snapshot = text(input, "SnapshotWindow").unwrap_or("00:00-01:00");
    window(snapshot, false)?;
    let mut doc = json!({"CacheClusterId":name,"ARN":arn(ctx,"cluster",&name),"CacheNodeType":class,"Engine":engine,"EngineVersion":version,"CacheClusterStatus":"creating","NumCacheNodes":1,"PreferredAvailabilityZone":text(input,"PreferredAvailabilityZone").map(str::to_owned).unwrap_or_else(||format!("{}a",ctx.region)),"CacheClusterCreateTime":chrono::Utc::now().to_rfc3339(),"PreferredMaintenanceWindow":maintenance,"PendingModifiedValues":{},"CacheSecurityGroups":[],"CacheParameterGroup":{"CacheParameterGroupName":group,"ParameterApplyStatus":"in-sync","CacheNodeIdsToReboot":[]},"CacheNodes":[{"CacheNodeId":"0001","CacheNodeStatus":"creating","CacheNodeCreateTime":chrono::Utc::now().to_rfc3339(),"Endpoint":{"Address":address,"Port":port},"ParameterGroupStatus":"in-sync"}],"AutoMinorVersionUpgrade":boolean(input,"AutoMinorVersionUpgrade",true)?,"SecurityGroups":[],"SnapshotRetentionLimit":0,"SnapshotWindow":snapshot,"AuthTokenEnabled":false,"TransitEncryptionEnabled":false,"AtRestEncryptionEnabled":false,"ReplicationGroupLogDeliveryEnabled":false,"LogDeliveryConfigurations":[],"NetworkType":"ipv4","IpDiscovery":"ipv4","Tags":tags(input)?,"Local":{"Id":uuid::Uuid::new_v4().to_string(),"Initialized":false,"SubnetIds":[]}});
    super::events::configure(db, ctx, input, &mut doc)?;
    update_classic_groups(db, ctx, input, std::slice::from_mut(&mut doc))?;
    doc["SnapshotRetentionLimit"] = json!(super::automatic::retention(input, &doc)?);
    doc["AtRestEncryptionEnabled"] = json!(boolean(input, "AtRestEncryptionEnabled", false)?);
    doc["TransitEncryptionEnabled"] = json!(encrypted);
    if encrypted {
        doc["TransitEncryptionMode"] =
            json!(text(input, "TransitEncryptionMode").unwrap_or("required"));
        super::transport::prepare(&mut doc)?;
    }
    if let Some(token) = token {
        doc["AuthTokenEnabled"] = json!(true);
        doc["Local"]["AuthToken"] = json!(token);
    }
    if let Some(name) = text(input, "SnapshotName") {
        super::snapshots::restore(db, ctx, &mut doc, name)?;
    }
    let mut vpc = None;
    if let Some(subnet_group) = text(input, "CacheSubnetGroupName") {
        let subnet_group = subnet_group.to_lowercase();
        let group = load(db, ctx, "subnetgroup", &subnet_group)?;
        if group["Local"]["NetworkSource"] == "ec2" && prepared.is_none() {
            return Err(Error::new(
                "ServiceDisabled",
                "The subnet group requires EC2 discovery",
            ));
        }
        let subnets = group["Subnets"].as_array().expect("subnets");
        let mut ids = vec![];
        for subnet in subnets {
            let id = required(subnet, "SubnetIdentifier")?;
            network::resource(db, ctx, "subnet", id, prepared)?;
            ids.push(id.to_owned());
        }
        if let Some(zone) = text(input, "PreferredAvailabilityZone") {
            if !subnets
                .iter()
                .any(|s| s["SubnetAvailabilityZone"]["Name"] == zone)
            {
                return Err(invalid(
                    "Availability zone must be present in the subnet group",
                ));
            }
        } else {
            doc["PreferredAvailabilityZone"] = subnets[0]["SubnetAvailabilityZone"]["Name"].clone();
        }
        doc["CacheSubnetGroupName"] = json!(subnet_group);
        doc["Local"]["SubnetIds"] = json!(ids);
        vpc = group["VpcId"].as_str().map(str::to_owned);
    }
    let mut groups = vec![];
    let mut seen = BTreeSet::new();
    for value in members(input, "SecurityGroupIds")?.into_values() {
        let id = required(&value, "Value")?;
        if !seen.insert(id.to_owned()) {
            return Err(invalid("Duplicate security group"));
        }
        let group = network::resource(db, ctx, "security-group", id, prepared)?;
        if vpc.as_deref() != group["vpcId"].as_str() {
            return Err(invalid(
                "Security groups require a subnet group in the same VPC",
            ));
        }
        groups.push(json!({"SecurityGroupId":id,"Status":"active"}));
    }
    if let Some(token) = prepared.and_then(|p| p.token.as_ref()) {
        doc["Local"]["NetworkToken"] = json!(token);
    }
    doc["SecurityGroups"] = json!(groups);
    doc["CacheNodes"][0]["CustomerAvailabilityZone"] = doc["PreferredAvailabilityZone"].clone();
    Ok(doc)
}
pub(super) fn window(value: &str, weekly: bool) -> Result<(), Error> {
    let sides: Vec<_> = value.split('-').collect();
    if sides.len() != 2 {
        return Err(invalid("Invalid maintenance or snapshot window"));
    }
    for side in sides {
        let fields: Vec<_> = side.split(':').collect();
        if fields.len() != if weekly { 3 } else { 2 } {
            return Err(invalid("Invalid maintenance or snapshot window"));
        }
        if weekly
            && !matches!(
                fields[0],
                "mon" | "tue" | "wed" | "thu" | "fri" | "sat" | "sun"
            )
        {
            return Err(invalid("Invalid weekday"));
        }
        let offset = usize::from(weekly);
        for (index, max) in [(offset, 23), (offset + 1, 59)] {
            if fields[index].len() != 2 || !fields[index].parse::<u8>().is_ok_and(|v| v <= max) {
                return Err(invalid("Invalid window time"));
            }
        }
    }
    if !weekly {
        let minutes = |s: &str| -> u16 {
            let (hour, minute) = s.split_once(':').expect("validated time");
            hour.parse::<u16>().expect("hour") * 60 + minute.parse::<u16>().expect("minute")
        };
        let (start, end) = value.split_once('-').expect("validated window");
        if (minutes(end) + 1440 - minutes(start)) % 1440 < 60 {
            return Err(invalid("SnapshotWindow must be at least 60 minutes"));
        }
    }
    Ok(())
}

pub(super) fn allocate_address(port: u16) -> Result<String, Error> {
    for _ in 0..100 {
        let random = uuid::Uuid::new_v4();
        let bytes = random.as_bytes();
        let ip = Ipv4Addr::new(127, 64 + (bytes[0] % 64), bytes[1], 1 + (bytes[2] % 254));
        if TcpListener::bind((ip, port)).is_ok() {
            return Ok(ip.to_string());
        }
    }
    Err(runtime_error(
        "Could not allocate a loopback cache endpoint",
    ))
}
