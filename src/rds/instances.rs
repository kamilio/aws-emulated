//! Native PostgreSQL instances. The PostgreSQL processes own the SQL data plane.
use super::*;
use std::{
    collections::HashMap,
    fs::{self, OpenOptions},
    net::{IpAddr, TcpListener},
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::{
    io::AsyncWriteExt,
    process::{Child, Command},
    sync::Mutex,
};

#[cfg(all(feature = "secretsmanager", feature = "kms"))]
mod credentials;
#[cfg(feature = "discovery")]
mod remote_credentials;
#[cfg(feature = "discovery")]
mod role;

mod roles;
mod logging;
mod engines;
pub(super) mod orderable;
mod reserved;
mod capabilities;
mod platform;
pub(crate) use platform::VERSION as SERVERLESS_V2_PLATFORM_VERSION;
mod mysql;
mod clusters;
pub(super) mod cluster_groups;
mod group_snapshots;
mod group_archives;
mod group_backups;
mod data_groups;
mod data_moves;
mod data_endpoints;
mod branches;
mod capacity;
mod backtrack;
mod blue_green;
mod global;
mod regional;
mod custom_endpoints;
mod members;
mod transport;
mod readers;
mod read_replicas;
mod multi_az;
mod proxies;
mod pglite;
mod snapshots;
mod scheduled;
mod backups;
mod backup_replication;
mod history;
mod incremental;

/// Native database runtime settings and owned child processes.
pub struct Databases {
    bin: PathBuf,
    mysql_server: PathBuf,
    mysql_client: PathBuf,
    pglite: Option<PathBuf>,
    root: PathBuf,
    encrypted: crate::encrypted_storage::Storage,
    bind: IpAddr,
    host: String,
    children: Mutex<HashMap<String, Child>>,
    relays: std::sync::Mutex<HashMap<String, members::Relay>>,
    certificates: std::sync::Arc<transport::Certificates>,
}
impl Databases {
    /// Select native MySQL server and client executables.
    pub fn with_mysql(mut self, mut server: PathBuf, mut client: PathBuf) -> Result<Self, std::io::Error> {
        // Explicit paths keep their meaning when native commands change directory.
        // Bare executable names continue to use PATH, including optional runtimes.
        for path in [&mut server, &mut client] {
            if path.components().count() > 1 { *path = std::path::absolute(&*path)?; }
        }
        self.mysql_server = server;
        self.mysql_client = client;
        Ok(self)
    }
    async fn version_for(&self, engine: &str) -> Result<String, Error> {
        if matches!(engine, "mysql" | "aurora-mysql") {
            if self.pglite.is_some() { return Err(Error::unsupported("MySQL requires the native RDS runtime; remove --pglite-server")); }
            mysql::version(self).await
        } else { self.version().await }
    }
    async fn admin_sql(&self, document: &Value, statement: &str) -> Result<String, Error> {
        if mysql::engine(document) { mysql::sql(self, &self.directory(document)?, statement).await }
        else { self.sql(&self.directory(document)?.join("pgdata"), native_port(document)?, statement).await }
    }
    /// Select gocryptfs for databases and backups using StorageEncrypted=true.
    pub fn with_encryption_runtime(mut self, executable: PathBuf) -> Self {
        self.encrypted.executable = executable;
        self
    }
    /// Public CA for clients of this runtime; never includes private key material.
    pub fn certificate_authority(&self) -> Result<Option<String>, Error> {
        crate::tls::certificate_authority(&self.root)
    }

    pub fn new(
        bin: PathBuf,
        data: &Path,
        bind: IpAddr,
        host: String,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let root = data.with_extension("rds");
        private_directory(&root)?;
        Ok(Self {
            pglite: None,
            mysql_server: "mysqld".into(),
            mysql_client: "mysql".into(),
            bin: if bin.as_os_str().is_empty() {
                bin
            } else {
                fs::canonicalize(bin)?
            },
            encrypted: crate::encrypted_storage::Storage::new(&fs::canonicalize(&root)?),
            root: fs::canonicalize(root)?,
            bind,
            host: host.trim_matches(['[', ']']).to_owned(),
            children: Mutex::new(HashMap::new()),
            relays: std::sync::Mutex::new(HashMap::new()),
            certificates: Default::default(),
        })
    }
    /// Resolve a native SQL endpoint without exposing administrator credentials or private keys.
    pub fn data_api_target(&self, store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
        let requested = required(input, "ResourceArn")?;
        let (kind, id) = resource(ctx, requested)?;
        if !matches!(kind, "db" | "cluster") { return Err(invalid("resourceArn must name an RDS database")); }
        let document = load(&*store.lock()?, ctx, kind, id)?;
        let cluster = kind == "cluster";
        let member = !cluster && document.get("DBClusterIdentifier").is_some();
        let parent = if member { Some(members::parent(&*store.lock()?, ctx, &document)?) } else { None };
        let arn_field = if cluster {"DBClusterArn"} else {"DBInstanceArn"};
        if input["TagsOnly"] == true {
            return Ok(json!({"ResourceArn":document[arn_field],"ResourceId":parent.as_ref().map(|p|&p["DbClusterResourceId"]).unwrap_or(&document[if cluster {"DbClusterResourceId"} else {"DbiResourceId"}]),"Tags":parent.as_ref().unwrap_or(&document)["Tags"]}));
        }
        if document[arn_field] != requested || !matches!(document["Engine"].as_str(), Some("postgres" | "aurora-postgresql" | "aurora-mysql")) {
            return Err(Error::new("BadRequestException", "Unsupported Data API database"));
        }
        if document[if cluster {"Status"} else {"DBInstanceStatus"}] != "available" {
            return Err(Error::new("DatabaseUnavailableException", "The database is not available"));
        }
        if (cluster || member) && parent.as_ref().unwrap_or(&document)["HttpEndpointEnabled"] != true {
            return Err(Error::new("HttpEndpointNotEnabledException", "The HTTP endpoint is not enabled for this cluster"));
        }
        if self.pglite.is_some() && !mysql::engine(&document) {
            return Err(Error::new("BadRequestException", "The Data API requires native PostgreSQL"));
        }
        let address = if self.bind.is_unspecified() {
            if self.bind.is_ipv6() {"::1".to_owned()} else {"127.0.0.1".to_owned()}
        } else {self.bind.to_string()};
        let ca = fs::read_to_string(self.root.join("ca.crt")).map_err(runtime_error)?;
        let port = if let Some(parent) = &parent {
            u64::from(members::target_port(parent, &document)?)
        } else { native_port(&document)? };
        Ok(json!({"Engine":document["Engine"],"ResourceArn":requested,"ResourceId":parent.as_ref().map(|p|&p["DbClusterResourceId"]).unwrap_or(&document[if cluster {"DbClusterResourceId"} else {"DbiResourceId"}]),"Database":document[if cluster {"DatabaseName"} else {"DBName"}],
            "Address":address,"Port":port,"ServerName":self.host,"CertificateAuthority":ca}))
    }
    fn directory(&self, document: &Value) -> Result<PathBuf, Error> {
        let id = required(&document["Local"], "Id")?;
        uuid::Uuid::parse_str(id)
            .map_err(|_| Error::internal("Invalid database directory identifier"))?;
        let root = if document["StorageEncrypted"] == true || document["Encrypted"] == true {
            self.encrypted.path()?
        } else { &self.root };
        if let Some(source) = text(&document["Local"], "StandbySource")
            && !read_replicas::is_replica(document) && !global::secondary(document) {
            uuid::Uuid::parse_str(source).map_err(runtime_error)?;
            Ok(root.join(source).join(if document["Local"]["SeparateStandby"] == true {
                format!("reader-{id}")
            } else { "reader".into() }))
        } else {
            Ok(root.join(id))
        }
    }
    fn command(&self, name: &str) -> Command {
        let mut command = Command::new(self.bin.join(name));
        command.kill_on_drop(true);
        // Application libpq settings must not redirect or constrain native admin
        // connections. Each helper sets its own PostgreSQL connection options.
        for (key, _) in std::env::vars_os() {
            if key.as_encoded_bytes().starts_with(b"PG") { command.env_remove(key); }
        }
        command
    }
    async fn version(&self) -> Result<String, Error> {
        if let Some(server) = &self.pglite {
            return Ok(output(Command::new(server).arg("--version"))
                .await?
                .trim()
                .into());
        }
        let output = output(self.command("postgres").arg("--version")).await.map_err(|mut error| {
            error.message.push_str("; install PostgreSQL 16, 17 or 18 with its client tools, then set --postgres-bin or AWS_MOCK_POSTGRES_BIN to the bin directory");
            error
        })?;
        let version = output
            .split_whitespace()
            .find(|v| v.starts_with("16.") || v.starts_with("17.") || v.starts_with("18."))
            .ok_or_else(|| invalid("The configured PostgreSQL runtime must be version 16, 17 or 18"))?;
        // A working server binary does not guarantee that psql can load its
        // matching libpq. Diagnose this before initialization/readiness retries.
        let client = tokio::time::timeout(Duration::from_secs(2), self.command("psql").arg("--version").output())
            .await
            .map_err(|_| runtime_error("PostgreSQL psql --version timed out; check the client tools in --postgres-bin"))?
            .map_err(|error| runtime_error(format!("PostgreSQL psql could not start: {error}; install matching PostgreSQL client tools in --postgres-bin")))?;
        if !client.status.success() {
            return Err(runtime_error(format!("PostgreSQL psql --version failed: {}; install client tools and libpq matching the configured PostgreSQL installation. For an unpacked installation, set LD_LIBRARY_PATH to its lib directory before starting the emulator. Check <postgres-bin>/psql --version.", String::from_utf8_lossy(&client.stderr).trim())));
        }
        Ok(version.into())
    }
    /// Recover running instances before accepting API requests. Saved ports never change.
    pub async fn recover(&self, store: &Store) -> Result<(), Error> {
        if self.encrypted.exists() { self.encrypted.ensure().await?; }
        let mut live = self.children.lock().await;
        let rows = {
            let db = store.lock()?;
            let mut query =
                db.prepare("SELECT account,region,document FROM rds_resources WHERE kind='db' AND json_extract(document,'$.DBClusterIdentifier') IS NULL")?;
            query
                .query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?
        };
        for (account, region, document) in rows {
            let mut document: Value = serde_json::from_str(&document)?;
            if read_replicas::is_replica(&document) || document["Local"].get("BlueGreenSource").is_some() || document["Local"]["BlueGreenFrozen"]==true { continue; }
            let ctx = Context {
                account,
                region,
                endpoint: String::new(),
                identity: None,
                access_key: String::new(),
            };
            if document["Local"].get("Failover").is_some() {
                if let Err(error) = multi_az::finish(self,store,&ctx,&mut live,&mut document).await {
                    tracing::warn!(%error, "Interrupted Multi-AZ promotion will retry after startup");
                    // Do not start the old primary while promotion is pending.
                    continue;
                }
            }
            if document["DBInstanceStatus"] == "modifying" && document.get("DBClusterIdentifier").is_none() {
                if let Err(error) = multi_az::apply(self,store,&ctx,&mut live,&mut document).await {
                    tracing::warn!(%error, "Interrupted Multi-AZ modification will retry after startup");
                    continue;
                }
            }
            if document["Local"]["DisableManagedSecret"] != true {
                let path = self.directory(&document)?.join("unmanaged-password.sql");
                match fs::remove_file(path) {
                    Ok(()) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => return Err(runtime_error(error)),
                }
            }
            if document["DBInstanceStatus"] == "deleting" {
                if let Err(error) = self
                    .complete_deletion(store, &ctx, &mut live, &mut document)
                    .await
                {
                    tracing::warn!(%error, "Interrupted PostgreSQL deletion could not be recovered");
                }
                continue;
            }
            #[cfg(all(feature = "secretsmanager", feature = "kms"))]
            if document["Local"].get("SecretToken").is_none()
                && let Some(arn) = document["MasterUserSecret"]["SecretArn"].as_str()
            {
                crate::secretsmanager::schedule_rds_rotation(&*store.lock()?, &ctx, arn)?;
            }
            if document["DBInstanceStatus"] == "stopping" {
                document["DBInstanceStatus"] = json!("stopped");
                save_database(store, &ctx, &document)?;
            }
            if matches!(
                text(&document, "DBInstanceStatus"),
                Some("available" | "starting" | "creating" | "rebooting")
            ) || (document["DBInstanceStatus"] == "failed"
                && document["Local"]["Initialized"] == true)
            {
                let creating = document["DBInstanceStatus"] == "creating";
                if let Err(error) = self.start(&mut live, &document).await {
                    tracing::warn!(%error, "PostgreSQL recovery failed; the API and archived backups remain available");
                    document["DBInstanceStatus"] = json!("failed");
                    save_database(store, &ctx, &document)?;
                    continue;
                }
                history::resume(&mut document);
                document["DBInstanceStatus"] = json!(if creating
                    && document["Local"].get("SecretToken").is_some()
                    && document["Local"].get("PendingSecretVersion").is_some()
                {
                    "creating"
                } else {
                    "available"
                });
                #[cfg(all(feature = "secretsmanager", feature = "kms"))]
                if document["Local"].get("SecretToken").is_none()
                    && document["Local"].get("PendingSecretVersion").is_some()
                    && let Err(error) = self.rotate_credentials(store, &ctx, &mut document).await
                {
                    tracing::warn!(%error, "Pending RDS rotation will retry after startup");
                    // Keep the API available so callers can restore a disabled KMS key.
                    // A failed final commit may have changed the in-memory document.
                    document = load(
                        &*store.lock()?,
                        &ctx,
                        "db",
                        required(&document, "DBInstanceIdentifier")?,
                    )?;
                    document["DBInstanceStatus"] = json!("available");
                }
                if document.get("MasterUserSecret").is_some()
                    && document["Local"].get("PendingSecretVersion").is_none()
                    && document["Local"]["DisableManagedSecret"] != true
                {
                    document["MasterUserSecret"]["SecretStatus"] = json!("active");
                }
                document["Local"]["Initialized"] = json!(true);
                document["Local"]
                    .as_object_mut()
                    .expect("local instance")
                    .remove("RestoreSnapshotId");
                parameters::applied(&mut document);
                options::applied(&mut document);
                save_database(store, &ctx, &document)?;
            }
        }
        global::recover(self, store, &mut live).await?;
        clusters::recover(self, store, &mut live).await?;
        group_snapshots::reconcile(self, store).await?;
        branches::reconcile(self, store, &mut live, true).await?;
        blue_green::recover(self, store, &mut live).await?;
        members::reconcile(self, store, &mut live, true).await?;
        proxies::reconcile(store, self).await?;
        custom_endpoints::reconcile(store, self).await?;
        data_groups::reconcile(self, store).await?;
        read_replicas::recover(self, store, &mut live, true).await?;
        snapshots::recover(store, self).await?;
        backups::cleanup(store, self)?;
        group_archives::cleanup(store, self)?;
        history::reconcile(self, store).await?;
        scheduled::reconcile(self, store).await?;
        backup_replication::reconcile(store, self, None, false).await?;
        Ok(())
    }
    async fn complete_creation(
        &self,
        store: &Store,
        ctx: &Context,
        live: &mut HashMap<String, Child>,
        document: &mut Value,
    ) -> Result<(), Error> {
        if let Err(error) = self.start(live, document).await {
            document["DBInstanceStatus"] = json!("failed");
            save_database(store, ctx, document)?;
            return Err(error);
        }
        document["DBInstanceStatus"] = json!("available");
        document["Local"]["Initialized"] = json!(true);
        document["Local"]
            .as_object_mut()
            .expect("local instance")
            .remove("RestoreSnapshotId");
        #[cfg(all(feature = "secretsmanager", feature = "kms"))]
        if document["Local"].get("SecretToken").is_none()
            && document["Local"].get("PendingSecretVersion").is_some()
        {
            self.rotate_credentials(store, ctx, document).await?;
        }
        if document.get("MasterUserSecret").is_some()
            && document["Local"].get("PendingSecretVersion").is_none()
            && document["Local"]["DisableManagedSecret"] != true
        {
            document["MasterUserSecret"]["SecretStatus"] = json!("active");
        }
        if document["Local"].get("SecretToken").is_some()
            && document["Local"].get("PendingSecretVersion").is_some()
        {
            document["DBInstanceStatus"] = json!("creating");
        }
        parameters::applied(document);
        options::applied(document);
        save_database(store, ctx, document)?;
        // Remote credentials may still be awaiting publication. The regular
        // reconciler captures their first backup once the instance is available.
        if document["DBInstanceStatus"] == "available" {
            history::maintain(self, store, ctx, document).await?;
        }
        Ok(())
    }
    /// Finish accepted snapshot restores. Embedders should call this periodically.
    pub async fn restore_pending(&self, store: &Store) -> Result<(), Error> {
        if self.encrypted.exists() { self.encrypted.ensure().await?; }
        let rows = {
            let db = store.lock()?;
            let mut query = db.prepare("SELECT account,region,document FROM rds_resources WHERE kind='db' AND json_extract(document,'$.DBInstanceStatus')='creating' AND json_extract(document,'$.Local.RestoreSnapshotId') IS NOT NULL")?;
            query
                .query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?
        };
        if rows.is_empty() {
            return Ok(());
        }
        let mut live = self.children.lock().await;
        for (account, region, raw) in rows {
            let ctx = Context {
                account,
                region,
                endpoint: String::new(),
                identity: None,
                access_key: String::new(),
            };
            let original: Value = serde_json::from_str(&raw)?;
            let mut document = match load(
                &*store.lock()?,
                &ctx,
                "db",
                required(&original, "DBInstanceIdentifier")?,
            ) {
                Ok(document) => document,
                Err(error) if error.status == StatusCode::NOT_FOUND => continue,
                Err(error) => return Err(error),
            };
            if document["DBInstanceStatus"] != "creating"
                || document["Local"]["Id"] != original["Local"]["Id"]
            {
                continue;
            }
            if let Err(error) = self
                .complete_creation(store, &ctx, &mut live, &mut document)
                .await
            {
                tracing::warn!(%error, "Database snapshot restore failed");
            }
        }
        Ok(())
    }
    /// Finish queued snapshot copies and cluster captures; embedders call this periodically.
    pub async fn copy_pending(&self, store: &Store) -> Result<(), Error> {
        if self.encrypted.exists() { self.encrypted.ensure().await?; }
        snapshots::copy_pending(store, self).await?;
        let mut live = self.children.lock().await;
        read_replicas::recover(self, store, &mut live, false).await?;
        blue_green::recover(self, store, &mut live).await
    }
    /// Finish accepted instance/cluster deletions and cluster restores, including final backups.
    pub async fn delete_pending(&self, store: &Store) -> Result<(), Error> {
        if self.encrypted.exists() { self.encrypted.ensure().await?; }
        let rows = {
            let db = store.lock()?;
            let mut query = db.prepare("SELECT account,region,name FROM rds_resources WHERE kind='db' AND json_extract(document,'$.DBClusterIdentifier') IS NULL AND json_extract(document,'$.DBInstanceStatus')='deleting'")?;
            query
                .query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?
        };
        let mut live = self.children.lock().await;
        maintenance::reconcile(store)?;
        multi_az::reconcile(self,store,&mut live).await?;
        global::recover(self, store, &mut live).await?;
        branches::reconcile(self, store, &mut live, false).await?;
        clusters::delete_pending(self, store, &mut live).await?;
        group_snapshots::reconcile(self, store).await?;
        members::reconcile(self, store, &mut live, false).await?;
        backups::cleanup(store, self)?;
        group_archives::cleanup(store, self)?;
        history::reconcile(self, store).await?;
        scheduled::reconcile(self, store).await?;
        backup_replication::reconcile(store, self, None, false).await?;
        for (account, region, name) in rows {
            let ctx = Context {
                account,
                region,
                endpoint: String::new(),
                identity: None,
                access_key: String::new(),
            };
            let mut document = match load(&*store.lock()?, &ctx, "db", &name) {
                Ok(doc) => doc,
                Err(error) if error.status == StatusCode::NOT_FOUND => continue,
                Err(error) => return Err(error),
            };
            if document["DBInstanceStatus"] == "deleting"
                && let Err(error) = self
                    .complete_deletion(store, &ctx, &mut live, &mut document)
                    .await
            {
                tracing::warn!(%error, "PostgreSQL deletion failed");
            }
        }
        proxies::reconcile(store, self).await?;
        custom_endpoints::reconcile(store, self).await?;
        data_groups::reconcile(self, store).await?;
        Ok(())
    }
    async fn complete_deletion(
        &self,
        store: &Store,
        ctx: &Context,
        live: &mut HashMap<String, Child>,
        document: &mut Value,
    ) -> Result<(), Error> {
        if read_replicas::has_replicas(document) {
            self.start(live, document).await?;
            read_replicas::promote_all(self, store, ctx, live, document).await?;
        }
        snapshots::finish_final(store, self, ctx, live, document).await?;
        backups::finish(store, self, ctx, live, document).await?;
        if let Some(mut child) = live.remove(required(&document["Local"], "Id")?) {
            stop_child(&mut child).await;
        }
        members::stop(self, &format!("{}:endpoint", required(&document["Local"], "Id")?)).await?;
        readers::stop(live,document).await;
        for source in std::iter::once(document.clone()).chain(readers::documents(document, true)) {
            logging::archive(self, store, ctx, document, &source)?;
        }
        self.remove(document).await?;
        delete_instance(store, ctx, document)?;
        if let Some(source) = text(document, "ReadReplicaSourceDBInstanceIdentifier") {
            read_replicas::cleanup_source(self, store, ctx, source).await?;
        }
        Ok(())
    }
    pub async fn stop_all(&self) {
        members::stop_all(self).await;
        self.stop_children(&mut *self.children.lock().await).await;
        self.encrypted.stop().await;
        if let Ok(mut certificates) = self.certificates.lock() { certificates.clear(); }
    }
    async fn stop_children(&self, live: &mut HashMap<String, Child>) {
        for (_, mut child) in live.drain() {
            stop_child(&mut child).await;
        }
    }
    async fn start(
        &self,
        live: &mut HashMap<String, Child>,
        document: &Value,
    ) -> Result<(), Error> {
        // Reserve the advertised endpoint before starting PostgreSQL, so a bind
        // conflict cannot leave an apparently stopped instance running.
        if document["Local"].get("NativePort").is_some() {
            let endpoint = &document["Endpoint"];
            let (address, port) = if let Some(address) = endpoint.as_str() {
                (address, &document["Port"])
            } else { (required(endpoint, "Address")?, &endpoint["Port"]) };
            let relay = json!({"Engine":document["Engine"],"Local":{"Id":format!("{}:endpoint", required(&document["Local"], "Id")?)},"Port":port});
            members::start(self, &relay, address.parse().map_err(runtime_error)?,
                vec![native_port(document)? as u16], false)?;
            if let Err(error) = self.start_native(live,document).await {
                members::stop(self, required(&relay["Local"], "Id")?).await?;
                return Err(error);
            }
        } else {
            self.start_native(live,document).await?;
        }
        if document["MultiAZ"] == true {
            readers::start_native(self,live,document).await?;
        }
        Ok(())
    }
    async fn start_native(
        &self,
        live: &mut HashMap<String, Child>,
        document: &Value,
    ) -> Result<(), Error> {
        if mysql::engine(document) { return mysql::start(self, live, document).await; }
        if (document["Local"]["Backend"] == "pglite") != self.pglite.is_some() {
            return Err(invalid(
                "An existing RDS instance cannot change its database backend",
            ));
        }
        if self.pglite.is_some() {
            return self.start_pglite(live, document).await;
        }
        let id = required(&document["Local"], "Id")?;
        if let Some(child) = live.get_mut(id) {
            if child.try_wait().map_err(runtime_error)?.is_none() {
                return Ok(());
            }
            live.remove(id);
        }
        let directory = self.directory(document)?;
        let data = directory.join("pgdata");
        if document["Local"].get("StandbySource").is_none() {
            snapshots::seed(self, document).await?;
        }
        if !data.join("PG_VERSION").exists() {
            let initializing = document["DBInstanceStatus"] == "creating"
                || (document.get("DBClusterIdentifier").is_some()
                    && document["Local"]["Initialized"] != true);
            if !initializing || !directory.join("bootstrap.sql").exists()
            {
                return Err(runtime_error(
                    "PostgreSQL data directory is missing; refusing to initialize over a saved instance",
                ));
            }
            output(self.command("initdb").arg("-D").arg(&data).args([
                "--username=rdsadmin",
                "--auth-local=trust",
                "--auth-host=scram-sha-256",
                "--encoding=UTF8",
                "--locale=C",
            ]))
            .await?;
        }
        // The old postmaster can still be shutting down after its parent died.
        for _ in 0..200 {
            let pid_file = data.join("postmaster.pid");
            if !pid_file.exists() {
                break;
            }
            let pid = fs::read_to_string(&pid_file).ok().and_then(|text| text.lines().next()?.parse::<i32>().ok()).filter(|pid| *pid > 0);
            if pid.is_some_and(|pid| nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), None) == Err(nix::errno::Errno::ESRCH)) {
                // PostgreSQL itself validates and removes the dead owner's stale lock file.
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        // Recovery targets are startup-only settings: removing them while the
        // server is running makes later configuration reloads fail. They are
        // inert after promotion and can be cleared at the next ordinary boot.
        if document["Local"].get("StandbySource").is_none() && !data.join("recovery.signal").exists() {
            readers::clear_recovery_configuration(&data)?;
        }
        self.certificate(document).await?;
        self.configure(document)?;
        let log = OpenOptions::new()
            .create(true)
            .append(true)
            .open(directory.join("postgres.log"))
            .map_err(runtime_error)?;
        let mut command = self.command("postgres");
        command
            .arg("-D")
            .arg(&data)
            .current_dir(&data)
            .stdin(Stdio::null())
            .stdout(log.try_clone().map_err(runtime_error)?)
            .stderr(log);
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::process::CommandExt;
            let parent = nix::unistd::getpid();
            // Only async-signal-safe prctl/getppid operations run before exec.
            unsafe {
                command.as_std_mut().pre_exec(move || {
                    nix::sys::prctl::set_pdeathsig(nix::sys::signal::Signal::SIGINT)
                        .map_err(std::io::Error::from)?;
                    if nix::unistd::getppid() != parent {
                        return Err(std::io::Error::from(nix::errno::Errno::ECHILD));
                    }
                    Ok(())
                });
            }
        }
        let mut child = command.spawn().map_err(runtime_error)?;
        // Historical replay can take substantially longer than an ordinary boot.
        let startup_timeout = if document["Local"].get("RestoreTime").is_some() {
            Duration::from_secs(300)
        } else {
            Duration::from_secs(10)
        };
        let started = tokio::time::timeout(startup_timeout, async {
            loop {
                if child.try_wait().map_err(runtime_error)?.is_some() {
                    if text(&document["Local"]["Parameters"]["shared_preload_libraries"], "ParameterValue").is_some_and(|v| !v.is_empty()) {
                        return Err(runtime_error("PostgreSQL exited during startup; inspect postgres.log. Preload extensions require matching PostgreSQL packages in the --postgres-bin installation: postgresql-contrib for pg_stat_statements, postgresql-<major>-cron for pg_cron, and postgresql-<major>-pgextwlist for restricted extension installation. Install them manually with your package manager or build against that installation's pg_config."));
                    }
                    return Err(runtime_error(
                        "PostgreSQL exited during startup; inspect its postgres.log",
                    ));
                }
                if self
                    .sql(
                        &data,
                        native_port(document)?,
                        if document["Local"].get("StandbySource").is_some() { "SELECT true" } else { "SELECT NOT pg_is_in_recovery()" },
                    )
                    .await
                    .is_ok_and(|result| result.trim() == "t")
                {
                    let bootstrap = directory.join("bootstrap.sql");
                    if bootstrap.exists() {
                        let sql = fs::read_to_string(&bootstrap).map_err(runtime_error)?;
                        self.sql(
                            &data,
                            native_port(document)?,
                            &sql,
                        )
                        .await?;
                        fs::remove_file(bootstrap).map_err(runtime_error)?;
                        if document["Local"].get("RestoreSnapshotId").is_some() {
                            self.configure(document)?;
                            self.sql(&data,native_port(document)?,"SELECT pg_reload_conf();").await?;
                        }
                    }
                    if let Some(username) = text(document, "MasterUsername")
                        && document["Local"].get("StandbySource").is_none() {
                        let extensions = text(&document["Local"]["Parameters"]["shared_preload_libraries"], "ParameterValue").unwrap_or("");
                        let sql = if extensions.is_empty() {
                            format!("ALTER ROLE {} RESET extwlist.extensions", identifier(username))
                        } else {
                            format!("ALTER ROLE {} SET extwlist.extensions = {}", identifier(username), quote(extensions))
                        };
                        self.sql(&data, native_port(document)?, &sql).await?;
                    }
                    return Ok(());
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap_or_else(|_| Err(runtime_error("PostgreSQL startup timed out")));
        if let Err(error) = started {
            stop_child(&mut child).await;
            return Err(error);
        }
        live.insert(id.into(), child);
        Ok(())
    }
    fn configure(&self, document: &Value) -> Result<(), Error> {
        let data = self.directory(document)?.join("pgdata");
        let tls = if Self::reader_tls(document) { "../../readers-tls" } else { ".." };
        let settings = &document["Local"]["Parameters"];
        let mut config = format!(
            "listen_addresses = {}\nport = {}\nunix_socket_directories = '.'\npassword_encryption = 'scram-sha-256'\nssl = on\nssl_cert_file = '{tls}/server.crt'\nssl_key_file = '{tls}/server.key'\nlog_min_error_statement = panic\n",
            quote(&self.bind.to_string()),
            native_port(document)?
        );
        for (name, value) in settings
            .as_object()
            .ok_or_else(|| runtime_error("Invalid saved PostgreSQL settings"))?
        {
            if name == "rds.force_ssl" {
                continue;
            }
            if name == "shared_preload_libraries" && text(value, "ParameterValue").is_some_and(|v| !v.is_empty()) {
                config.push_str(&format!("shared_preload_libraries = {}\n", quote(&format!("pgextwlist,{}", required(value, "ParameterValue")?))));
                let hooks = self.directory(document)?.join("extension-hooks");
                private_directory(&hooks.join("pg_cron")).map_err(runtime_error)?;
                private_write(&hooks.join("pg_cron/after-create.sql"), b"GRANT USAGE ON SCHEMA cron TO @database_owner@;\n")?;
                config.push_str(&format!("extwlist.custom_path = {}\ncron.use_background_workers = on\n", quote(&hooks.to_string_lossy())));
                continue;
            }
            config.push_str(&format!(
                "{name} = {}\n",
                quote(value["ParameterValue"].as_str().ok_or_else(|| runtime_error("Missing parameter value"))?)
            ));
        }
        // Allow fifteen Aurora readers plus concurrent base-backup senders.
        // Keep startup-only replication settings explicit across Multi-AZ changes.
        // Removing them on reload after promotion requires a PostgreSQL restart.
        config.push_str("wal_level = replica\nmax_wal_senders = 20\nmax_replication_slots = 20\nmax_slot_wal_keep_size = '256MB'\nhot_standby = on\n");
        if document["StorageType"] == "aurora-iopt1" || document["Local"].get("StandbySource").is_some() && document["Engine"]=="aurora-postgresql" {
            config.push_str("\nallow_in_place_tablespaces=on\n");
        }
        config.push_str(&history::configuration(self, document)?);
        if document["MultiAZ"] == true || document["Local"].get("Failover").is_some() {
            let slot = multi_az::slot(document)?;
            config.push_str(&format!("synchronous_standby_names = {}\nsynchronous_commit = on\n",quote(&slot)));
        }
        replace_configuration(&data.join("postgresql.conf"), config.as_bytes())?;
        // During selective recovery only the local bootstrap session may see
        // the unfiltered copy, even when the endpoint port is already reserved.
        if document["Local"].get("RestoreSnapshotId").is_some() && self.directory(document)?.join("bootstrap.sql").exists() {
            return replace_configuration(&data.join("pg_hba.conf"),b"local all rdsadmin trust\n");
        }
        let transport = if settings["rds.force_ssl"]["ParameterValue"] == "0" {
            "host"
        } else {
            "hostssl"
        };
        replace_configuration(&data.join("pg_hba.conf"),format!("local all all trust\nlocal replication rdsadmin trust\nhost all rdsadmin 0.0.0.0/0 reject\nhost all rdsadmin ::/0 reject\n{transport} all all 0.0.0.0/0 scram-sha-256\n{transport} all all ::/0 scram-sha-256\n").as_bytes())?;
        Ok(())
    }
    // A queued proxy client can negotiate TLS before a reader becomes free.
    // PostgreSQL channel binding requires the same certificate on either reader.
    fn reader_tls(document: &Value) -> bool {
        !mysql::engine(document) && document["Local"].get("SeparateStandby").is_some()
    }
    async fn certificate(&self, document: &Value) -> Result<(), Error> {
        let mut hosts = vec![self.host.as_str()];
        if let Some(address) = document["Endpoint"].as_str().or_else(|| document["Endpoint"]["Address"].as_str()) { hosts.push(address); }
        if let Some(reader) = document["ReaderEndpoint"].as_str() { hosts.push(reader); }
        for field in ["ProxyHosts", "CustomEndpointHosts", "DataGroupHosts", "MemberEndpointHosts"] {
            hosts.extend(document["Local"][field].as_array().into_iter().flatten().filter_map(Value::as_str));
        }
        let mut directory = self.directory(document)?;
        if Self::reader_tls(document) {
            directory.set_file_name("readers-tls");
        }
        crate::tls::ensure_certificate_for_hosts(&self.root, &directory, &hosts).await?;
        transport::register(self, document, &directory)
    }
    async fn reload(&self, document: &Value) -> Result<(), Error> {
        if mysql::engine(document) { return mysql::reload(self, document).await; }
        if self.pglite.is_some() {
            return Err(Error::unsupported("PGlite parameter group changes"));
        }
        let data = self.directory(document)?.join("pgdata");
        let port = native_port(document)?;
        self.certificate(document).await?;
        let before = self
            .sql(&data, port, "SELECT pg_conf_load_time()::text;")
            .await?;
        self.configure(document)?;
        self.sql(&data, port, "SELECT pg_reload_conf();").await?;
        for _ in 0..100 {
            let result=self.sql(&data,port,"SELECT json_build_object('loaded',pg_conf_load_time()::text,'errors',(SELECT count(*) FROM pg_file_settings WHERE error IS NOT NULL),'hba_errors',(SELECT count(*) FROM pg_hba_file_rules WHERE error IS NOT NULL));").await?;
            let result: Value = serde_json::from_str(result.trim())?;
            if result["errors"] != 0 || result["hba_errors"] != 0 {
                return Err(runtime_error(
                    "PostgreSQL rejected a parameter group configuration",
                ));
            }
            if result["loaded"].as_str() != Some(before.trim()) {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Err(runtime_error("PostgreSQL configuration reload timed out"))
    }
    async fn reload_pending(&self, store: &Store, ctx: &Context) -> Result<(), Error> {
        let mut failure = None;
        for (kind, id_key, status_key) in [("db", "DBInstanceIdentifier", "DBInstanceStatus"), ("cluster", "DBClusterIdentifier", "Status")] {
            let instances = list(&*store.lock()?, ctx, kind)?;
            for mut instance in instances {
                if instance["Local"]["ReloadPending"] != true || instance[status_key] != "available" {
                    continue;
                }
                match self.reload(&instance).await {
                    Ok(()) => {
                        if kind == "cluster" || instance["MultiAZ"] == true { readers::reload(self, &instance).await?; }
                        parameters::applied(&mut instance);
                    },
                    Err(error) => {
                        parameters::set_status(&mut instance, "failed-to-apply");
                        if failure.is_none() { failure = Some(error); }
                    }
                }
                save(&*store.lock()?, ctx, kind, required(&instance, id_key)?, &instance)?;
            }
        }
        failure.map_or(Ok(()), Err)
    }
    async fn sql(&self, data: &Path, port: u64, sql: &str) -> Result<String, Error> {
        if self.pglite.is_some() {
            let directory = data
                .parent()
                .ok_or_else(|| runtime_error("Invalid PGlite data directory"))?;
            self.pglite_request(&directory.join("socket"), &json!({"op":"batch","sql":sql}))
                .await?;
            return Ok(String::new());
        }
        let mut command = self.command("psql");
        command
            .args([
                "--no-psqlrc",
                "--quiet",
                "--no-align",
                "--tuples-only",
                "--set=ON_ERROR_STOP=1",
                "--host=/proc/self/cwd",
                "--username=rdsadmin",
                "--dbname=postgres",
            ])
            .current_dir(data)
            .env("PGCONNECT_TIMEOUT", "2")
            .env("PGPORT", port.to_string())
            // Bootstrap and standby repair must not wait for a standby that is
            // being started. Keep local WAL durable; credentials also await replay.
            .env("PGOPTIONS", "-c statement_timeout=0 -c lock_timeout=5000 -c synchronous_commit=local")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        let mut child = command.spawn().map_err(runtime_error)?;
        let sql = format!("SET log_statement='none'; SET log_min_duration_statement=-1;\n{sql}");
        let result = async {
            let mut stdin = child
                .stdin
                .take()
                .ok_or_else(|| runtime_error("Missing PostgreSQL admin input"))?;
            stdin
                .write_all(sql.as_bytes())
                .await
                .map_err(runtime_error)?;
            drop(stdin);
            let result = child.wait_with_output().await.map_err(runtime_error)?;
            if !result.status.success() {
                return Err(runtime_error("PostgreSQL admin command failed"));
            }
            Ok(String::from_utf8_lossy(&result.stdout).into_owned())
        };
        tokio::time::timeout(Duration::from_secs(10), result)
            .await
            .map_err(|_| runtime_error("PostgreSQL admin command timed out"))?
    }
    async fn remove(&self, document: &Value) -> Result<(), Error> {
        proxies::stop_target(self, document).await?;
        let path = self.directory(document)?;
        let pid_file = path.join("pgdata/postmaster.pid");
        for attempt in 0..200 {
            let running = fs::read_to_string(&pid_file)
                .ok()
                .and_then(|text| text.lines().next()?.parse::<i32>().ok())
                .is_some_and(|pid| {
                    nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), None).is_ok()
                });
            if !running {
                break;
            }
            if attempt == 199 {
                return Err(runtime_error(
                    "Previous PostgreSQL process still owns this data directory",
                ));
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        if path.exists() {
            fs::remove_dir_all(path).map_err(runtime_error)?;
        }
        let mut certificates = self.certificates.lock().map_err(runtime_error)?;
        for source in std::iter::once(document.clone()).chain(readers::documents(document, true)) {
            certificates.remove(&(native_port(&source)? as u16));
        }
        Ok(())
    }
}

/// Dispatch RDS operations, including actual PostgreSQL instance lifecycle.
pub async fn dispatch(
    store: &Store,
    databases: &Databases,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    dispatch_discovered(
        store,
        databases,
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
    databases: &Databases,
    ctx: &Context,
    action: &str,
    input: &Value,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    if matches!(action, "CreateDBShardGroup" | "DescribeDBShardGroups" | "ModifyDBShardGroup" | "DeleteDBShardGroup" | "RebootDBShardGroup" | "CreateDBCapacityReservation" | "DescribeDBCapacityReservations" | "ModifyDBCapacityReservation" | "CancelDBCapacityReservation") {
        let _live = databases.children.lock().await;
        return handle(store, ctx, action, input);
    }
    capacity_reservations::refresh(&*store.lock()?, ctx)?;
    if action.contains("BlueGreenDeployment") { return blue_green::dispatch(store,databases,ctx,action,input).await; }
    blue_green::guarded(store,ctx,action,input)?;
    if databases.encrypted.exists() || clusters::boolean(input,"StorageEncrypted",false)? {
        databases.encrypted.ensure().await?;
    }
    let import = if matches!(action, "RestoreDBInstanceFromS3" | "RestoreDBClusterFromS3") {
        Some(mysql::import::prepare(store, databases, ctx, action, input).await?)
    } else { None };
    let input = import.as_ref().map(|backup| &backup.fields).unwrap_or(input);
    let action = match action {
        "RestoreDBInstanceFromS3" => "CreateDBInstance",
        "RestoreDBClusterFromS3" => "CreateDBCluster",
        _ => action,
    };
    if subscriptions::is_action(action) {
        #[cfg(feature = "discovery")]
        return subscriptions::dispatch(store, ctx, action, input, services).await;
        #[cfg(not(feature = "discovery"))]
        return subscriptions::handle(store, ctx, action, input);
    }
    if matches!(action,"DescribePendingMaintenanceActions"|"ApplyPendingMaintenanceAction") {
        return handle(store,ctx,action,input);
    }
    if action == "PromoteReadReplicaDBCluster" { return regional::promote(store, databases, ctx, input).await; }
    if action == "CreateDBInstanceReadReplica" {
        let result = read_replicas::create_replica(store, databases, ctx, input, #[cfg(feature = "discovery")] services).await;
        #[cfg(feature = "discovery")]
        if let Err(error) = network::cleanup(store, services).await { tracing::warn!(%error, "Read replica network cleanup will retry"); }
        return result;
    }
    if action.contains("DBProx") {
        return proxies::dispatch(store, databases, ctx, action, input, #[cfg(feature = "discovery")] services).await;
    }
    if matches!(
        action,
        "CreateDBSubnetGroup" | "ModifyDBSubnetGroup" | "DeleteDBSubnetGroup"
    ) {
        if action == "ModifyDBSubnetGroup" {
            let used = !network::databases_using_group(&*store.lock()?, ctx, &name(input, "DBSubnetGroupName")?)?.is_empty();
            if used {
                let _live = databases.children.lock().await;
                let result = network::modify_subnet_group(store, ctx, input, #[cfg(feature = "discovery")] services).await;
                #[cfg(feature = "discovery")]
                if let Err(error) = network::cleanup(store, services).await {
                    tracing::warn!(%error, "RDS subnet-group network cleanup will retry");
                }
                return result;
            }
        }
        #[cfg(feature = "discovery")]
        return handle_discovered(store, ctx, action, input, services).await;
        #[cfg(not(feature = "discovery"))]
        return handle(store, ctx, action, input);
    }
    if databases.pglite.is_some() {
        pglite::validate(action, input)?;
    }
    if matches!(action, "CreateDBClusterEndpoint" | "ModifyDBClusterEndpoint" | "DeleteDBClusterEndpoint") {
        return custom_endpoints::dispatch(store, databases, ctx, action, input).await;
    }
    if matches!(action, "DescribeReservedDBInstances" | "DescribeReservedDBInstancesOfferings" | "PurchaseReservedDBInstancesOffering") {
        return reserved::dispatch(store, databases, ctx, action, input).await;
    }
    match action {
        "AddRoleToDBCluster" | "RemoveRoleFromDBCluster" | "AddRoleToDBInstance" | "RemoveRoleFromDBInstance" => {
            return roles::dispatch(store, databases, ctx, action, input).await;
        }
        "DescribeValidDBInstanceModifications" => return capabilities::modifications(store, ctx, input),
        "DescribeAccountAttributes" => return capabilities::account(store, ctx),
        "DescribeSourceRegions" => return capabilities::sources(ctx, input),
        _ => {}
    }
    if action == "DescribeOrderableDBInstanceOptions" {
        return orderable::describe(databases, ctx, input).await;
    }
    if action == "DescribeServerlessV2PlatformVersions" {
        return platform::describe(databases, ctx, input).await;
    }
    if action == "DescribeDBMajorEngineVersions" {
        return engines::major_versions(databases, ctx, input).await;
    }
    if action == "DescribeDBEngineVersions" {
        return engines::describe(databases, ctx, input).await;
    }
    if global::is_action(action) {return global::dispatch(store,databases,ctx,action,input).await;}
    if matches!(action, "CreateBranch" | "DeleteBranch" | "DescribeBranches") {
        return branches::dispatch(store, databases, ctx, action, input).await;
    }
    if matches!(action,"CreateDataGroup"|"ModifyDataGroup"|"DescribeDataGroups"|"DeleteDataGroup"|"MoveDataGroup"|"DescribeDBClusterSnapshotDataGroups"|"DescribeDataGroupRestoreWindows") {
        // Status queries must remain available while native move tools run.
        let _live = if action.starts_with("Describe") { None } else { Some(databases.children.lock().await) };
        return data_groups::dispatch(store,databases,ctx,action,input).await;
    }
    if matches!(action, "CreateDBClusterGroupSnapshot" | "DescribeDBClusterGroupSnapshots" |
        "DeleteDBClusterGroupSnapshot" | "RestoreDBClusterGroupFromSnapshot" | "RestoreDBClusterGroupToPointInTime") {
        let _live = databases.children.lock().await;
        return group_snapshots::dispatch(store, databases, ctx, action, input).await;
    }
    if matches!(action, "DescribeDBClusterGroupAutomatedBackups" | "DescribeDBClusterGroupAutomatedBackupMembers" |
        "DeleteDBClusterGroupAutomatedBackup" | "CreateDBClusterGroup" | "DescribeDBClusterGroups" | "ModifyDBClusterGroup" |
        "DeleteDBClusterGroup" | "AddDBClusterToDBClusterGroup" | "RemoveDBClusterFromDBClusterGroup") {
        let _live = databases.children.lock().await;
        let archive = if action == "RemoveDBClusterFromDBClusterGroup" {
            group_archives::detach(databases, store, ctx, input).await?
        } else { None };
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let result = cluster_groups::dispatch(&tx, ctx, action, input, archive.as_ref())?;
        tx.commit()?;
        return Ok(result);
    }
    if clusters::is_action(action) {
        return clusters::dispatch(store, databases, ctx, action, input, import.as_ref(), #[cfg(feature = "discovery")] services).await;
    }
    if matches!(action, "DescribeDBLogFiles" | "DownloadDBLogFilePortion") {
        return logging::dispatch(store, databases, ctx, action, input);
    }
    if action == "DescribeDBInstances" {
        let mut live = databases.children.try_lock().ok();
        return describe_instances(store, databases, ctx, action, input, live.as_deref_mut());
    }
    if matches!(
        action,
        "ModifyDBSnapshotAttribute" | "ModifyDBClusterSnapshotAttribute" | "DescribeEvents" | "DescribeEventCategories" | "DescribeDBClusterEndpoints" | "DescribeDBClusterAutomatedBackups" | "DescribeDBInstanceAutomatedBackups" | "DescribeDBSnapshots" | "DescribeDBSnapshotAttributes" | "DescribeDBClusterSnapshots" | "DescribeDBClusterSnapshotAttributes" | "ListTagsForResource" | "DescribeGlobalClusters"
    ) {
        return handle(store, ctx, action, input);
    }
    let mut live = databases.children.lock().await;
    blue_green::guarded(store,ctx,action,input)?;
    let member = members::handles(&*store.lock()?, ctx, action, input)?;
    if member { return members::dispatch(store, databases, ctx, &mut live, action, input).await; }
    #[cfg(feature = "discovery")]
    let prepared = network::prepare(store, ctx, action, input, services).await?;
    #[cfg(not(feature = "discovery"))]
    let prepared: Option<network::Prepared> = None;
    let result = match action {
        "StartDBInstanceAutomatedBackupsReplication" | "StopDBInstanceAutomatedBackupsReplication" => backup_replication::dispatch(store, databases, ctx, action, input).await,
        "ModifyOptionGroup" => {
            let result=handle(store,ctx,action,input)?;
            if clusters::boolean(input,"ApplyImmediately",false)? {
                let docs=list(&*store.lock()?,ctx,"db")?;
                for mut doc in docs {
                    if doc["Local"]["OptionApplyImmediately"]==true && doc["DBInstanceStatus"]=="available" {
                        mysql::options::apply(databases,store,ctx,&mut live,&mut doc).await?;
                    }
                }
            }
            Ok(result)
        }
        "PromoteReadReplica" => {
            let name = instance_name(ctx, required(input,"DBInstanceIdentifier")?)?;
            let mut document = load(&*store.lock()?,ctx,"db",&name)?;
            read_replicas::promote(databases,store,ctx,&mut live,&mut document,input).await?;
            Ok(json!({"DBInstance":public(document)}))
        }
        "DeleteDBClusterAutomatedBackup" | "DeleteDBInstanceAutomatedBackup" => backups::delete(store, databases, ctx, input, action == "DeleteDBClusterAutomatedBackup"),
        "ModifyDBSnapshot" => snapshots::modify(store, databases, ctx, input).await,
        "CreateDBSnapshot" | "DeleteDBSnapshot" | "CopyDBSnapshot" | "CreateDBClusterSnapshot" | "DeleteDBClusterSnapshot" | "CopyDBClusterSnapshot" => {
            snapshots::dispatch(store, databases, ctx, action, input).await
        }
        "ModifyDBParameterGroup" | "ResetDBParameterGroup" | "ModifyDBClusterParameterGroup" | "ResetDBClusterParameterGroup" => {
            let result = {
                let mut db = store.lock()?;
                let tx = db.transaction()?;
                let result = parameters::handle(&tx, ctx, action, input)?;
                tx.commit()?;
                result
            };
            databases.reload_pending(store, ctx).await?;
            if action.contains("Cluster") { branches::reload(databases, store, ctx).await?; }
            Ok(result)
        }
        "CreateDBInstance" | "RestoreDBInstanceFromDBSnapshot" | "RestoreDBInstanceToPointInTime" => {
            let point_restore = if action == "RestoreDBInstanceToPointInTime" {
                Some(backups::restore_source(store,databases,ctx,input,false).await?)
            } else {None};
            let input = point_restore.as_ref().map(|(_,fields)| fields).unwrap_or(input);
            if action == "CreateDBInstance" && !matches!(required(input, "Engine")?, "postgres" | "mysql") {
                return Err(Error::unsupported(
                    "Supported native instance engines are postgres and mysql",
                ));
            }
            let restore = if action == "RestoreDBInstanceFromDBSnapshot" {
                Some(snapshots::restore_source(&*store.lock()?,ctx,input)?)
            } else { point_restore.as_ref().map(|(backup,_)|backup.clone()) };
            let engine = text(input,"Engine").or_else(|| restore.as_ref().and_then(|doc|text(doc,"Engine"))).unwrap_or("postgres");
            if restore.as_ref().is_some_and(|doc|doc["Engine"] != engine) { return Err(invalid("Engine must match the database snapshot")); }
            let version = databases.version_for(engine).await?;
            #[cfg(feature = "discovery")]
            let remote = text(input, "ManageMasterUserPassword") == Some("true")
                && remote_credentials::selected(&*store.lock()?, services)?;
            #[cfg(not(feature = "discovery"))]
            let remote = false;
            #[cfg(feature = "discovery")]
            let remote_role = role::selected(&*store.lock()?, services)?;
            #[cfg(not(feature = "discovery"))]
            let remote_role = false;
            #[cfg_attr(not(feature = "discovery"), allow(unused_mut))]
            let (mut document, mut sql) = {
                let mut db = store.lock()?;
                let tx = db.transaction()?;
                let snapshot = if action == "RestoreDBInstanceFromDBSnapshot" {
                    Some(snapshots::restore_source(&tx, ctx, input)?)
                } else {
                    point_restore.as_ref().map(|(backup,_)| backup.clone())
                };
                if let Some((backup,_)) = &point_restore { backups::recheck(&tx,ctx,backup)?; }
                let mut document = create(
                    &tx,
                    databases,
                    ctx,
                    input,
                    &version,
                    snapshot.as_ref(),
                    prepared.as_ref(),
                    remote,
                    None,
                )?;
                if remote {
                    tx.execute(
                        "INSERT INTO rds_credentials(token,account,region) VALUES(?1,?2,?3)",
                        params![
                            required(&document["Local"], "SecretToken")?,
                            ctx.account,
                            ctx.region
                        ],
                    )?;
                }
                #[cfg(feature = "discovery")]
                if remote_role {
                    role::prepare(&tx, ctx, &mut document)?;
                }
                let sql = if !remote && !remote_role {
                    let sql = bootstrap(&tx, databases, ctx, input, &mut document)?;
                    save(
                        &tx,
                        ctx,
                        "db",
                        required(&document, "DBInstanceIdentifier")?,
                        &document,
                    )?;
                    #[cfg(feature = "iam")]
                    crate::iam::ensure_service_linked_role(&tx, ctx, "rds.amazonaws.com", None)?;
                    sql
                } else {
                    String::new()
                };
                if !remote && !remote_role && let Some(backup) = &import {
                    backup.install(&databases.directory(&document)?)?;
                }
                tx.commit()?;
                (document, sql)
            };
            #[cfg(feature = "discovery")]
            if remote_role {
                role::acquire(ctx, &mut document, services).await?;
            }
            #[cfg(feature = "discovery")]
            if remote {
                let password = remote_credentials::acquire(
                    ctx,
                    &mut document,
                    text(input, "MasterUserSecretKmsKeyId"),
                    services,
                )
                .await?;
                if action == "CreateDBInstance" {
                    sql = engine_bootstrap(&document,
                        required(&document, "MasterUsername")?,
                        text(&document, "DBName").unwrap_or("postgres"),
                        &password,
                    );
                }
            }
            #[cfg(feature = "discovery")]
            if remote || remote_role {
                let mut db = store.lock()?;
                let tx = db.transaction()?;
                network::recheck(&tx, ctx, prepared.as_ref())?;
                if let Some((backup,_)) = &point_restore { backups::recheck(&tx,ctx,backup)?; }
                let name = required(&document, "DBInstanceIdentifier")?;
                absent(&tx, ctx, "db", name)?;
                capacity_reservations::attach(&tx, ctx, input, &mut document)?;
                if !remote {
                    sql = bootstrap(&tx, databases, ctx, input, &mut document)?;
                }
                save(
                    &tx,
                    ctx,
                    "db",
                    required(&document, "DBInstanceIdentifier")?,
                    &document,
                )?;
                #[cfg(feature = "iam")]
                if !remote_role {
                    crate::iam::ensure_service_linked_role(&tx, ctx, "rds.amazonaws.com", None)?;
                }
                if let Some(backup) = &import { backup.install(&databases.directory(&document)?)?; }
                tx.commit()?;
            }
            if action != "CreateDBInstance" {
                return Ok(json!({"DBInstance":public(document)}));
            }
            let directory = databases.directory(&document)?;
            private_directory(&directory).map_err(runtime_error)?;
            if !sql.is_empty() {
                private_write(&directory.join("bootstrap.sql"), sql.as_bytes())?;
            }
            save_database(store, ctx, &document)?;
            databases
                .complete_creation(store, ctx, &mut live, &mut document)
                .await?;
            #[cfg(feature = "discovery")]
            if remote {
                databases
                    .rotate_remote_credentials(store, ctx, &mut document, services)
                    .await?;
            }
            Ok(json!({"DBInstance":public(document)}))
        }
        "ModifyDBInstance" => {
            let name = instance_name(ctx, required(input, "DBInstanceIdentifier")?)?;
            let mut document = load(&*store.lock()?, ctx, "db", &name)?;
            maintenance::windows::validate(
                text(input, "PreferredBackupWindow").unwrap_or(required(&document, "PreferredBackupWindow")?),
                text(input, "PreferredMaintenanceWindow").unwrap_or(required(&document, "PreferredMaintenanceWindow")?),
            )?;
            if read_replicas::is_replica(&document) && input.as_object().unwrap().keys().any(|key| {
                if key == "BackupRetentionPeriod" {
                    return false;
                }
                !matches!(key.as_str(), "Action"|"Version"|"DBInstanceIdentifier"|"ApplyImmediately"|"DBParameterGroupName"|"DBInstanceClass"|"DeletionProtection"|"AutoMinorVersionUpgrade"|"CopyTagsToSnapshot"|"PubliclyAccessible")
            }) {
                return Err(Error::unsupported("Modify read replica settings after promotion"));
            }
            if read_replicas::has_replicas(&document) && text(input,"BackupRetentionPeriod")==Some("0") {
                return Err(Error::new("InvalidDBInstanceState","Keep automated backups enabled while native read replicas exist"));
            }
            if !matches!(
                text(&document, "DBInstanceStatus"),
                Some("available" | "stopped")
            ) {
                return Err(Error::new(
                    "InvalidDBInstanceState",
                    "Instance must be available or stopped",
                ));
            }
            if document.get("DBCapacityReservationIdentifier").is_some()
                && ["DBInstanceClass", "MultiAZ", "LicenseModel", "Engine"].iter().any(|key| input.get(key).is_some())
            {
                return Err(Error::unsupported("Changes to reserved instance configuration; cancel its reservation first"));
            }
            #[cfg(feature = "discovery")]
            let prepared = network::prepare_update(store, ctx, input, &document, services).await?;
            #[cfg(not(feature = "discovery"))]
            let prepared: Option<network::Prepared> = None;
            network::security_groups(&*store.lock()?, ctx, input, &document, prepared.as_ref())?;
            for (key, value) in input
                .as_object()
                .ok_or_else(|| invalid("Expected Query fields"))?
            {
                match key.as_str() {
                    "Action" | "Version" | "DBInstanceIdentifier" | "MasterUserPassword" => {}
                    "CACertificateIdentifier" => certificates::apply(&*store.lock()?, ctx, input, &mut document)?,
                    "CertificateRotationRestart" if value == "true" || value == "false" => {}
                    key if key == "VpcSecurityGroupIds" || key.starts_with("VpcSecurityGroupIds.") => {}
                    "ManageMasterUserPassword" if value == "true" || value == "false" => {}
                    "DBParameterGroupName" => {
                        let group = required(input, key)?.to_lowercase();
                        if document["DBParameterGroups"][0][key] != group {
                            let family = mysql::family(required(&document, "Engine")?, required(&document, "EngineVersion")?);
                            let mut pending = instance_settings(&*store.lock()?, ctx, &group, &family, databases.pglite.is_some())?;
                            pending.retain(|name, setting| {
                                setting["ParameterValue"] != document["Local"]["Parameters"][name]["ParameterValue"]
                            });
                            document["DBParameterGroups"][0][key] = json!(group);
                            document["Local"]["PendingParameters"] = json!(pending);
                            parameters::status(&mut document);
                        }
                    }
                    "OptionGroupName" => {}
                    "MasterUserSecretKmsKeyId" => {}
                    "RotateMasterUserPassword" if value == "true" || value == "false" => {}
                    "AllowMajorVersionUpgrade" if value == "true" || value == "false" => {}
                    "BackupRetentionPeriod" => {
                        let retention = crate::rds::backups::retention(input,0)?;
                        backup_replication::validate_retention(store, ctx, &document, retention)?;
                        document[key] = json!(retention);
                    }
                    "MultiAZ" => {
                        if clusters::boolean(input,"MultiAZ",false)? && document["Local"]["Options"].as_array().is_some_and(|v|!v.is_empty()) { return Err(Error::unsupported("MEMCACHED with Multi-AZ")); }
                        if document["DBInstanceStatus"] != "available" {
                            return Err(Error::new("InvalidDBInstanceState","Multi-AZ changes require an available instance"));
                        }
                    }
                    "EngineVersion"
                        if *value == document["EngineVersion"]
                            || value.as_str().is_some_and(|v| mysql::engine(&document) && document["EngineVersion"].as_str().is_some_and(|current|current.starts_with(&format!("{v}."))))
                            || value.as_str()
                                == document["EngineVersion"]
                                    .as_str()
                                    .and_then(|v| v.split('.').next()) => {}
                    "ApplyImmediately" if value == "true" => {}
                    "ApplyImmediately" if value == "false" && (input.get("OptionGroupName").is_some() || input.get("DBParameterGroupName").is_some())
                        && input.as_object().unwrap().keys().all(|key|matches!(key.as_str(),"Action"|"Version"|"DBInstanceIdentifier"|"OptionGroupName"|"DBParameterGroupName"|"ApplyImmediately")) => {}
                    "ApplyImmediately" if value == "false"
                        && (input.get("MaxAllocatedStorage").is_some() || network::changing_groups(input))
                        && input.as_object().unwrap().keys().all(|key| matches!(key.as_str(),
                            "Action" | "Version" | "DBInstanceIdentifier" | "MaxAllocatedStorage" | "ApplyImmediately" | "VpcSecurityGroupIds")
                            || key.starts_with("VpcSecurityGroupIds.")) => {}
                    "ApplyImmediately" => {
                        return Err(Error::unsupported(
                            "Deferred RDS modifications; set ApplyImmediately=true",
                        ));
                    }
                    "DeletionProtection"
                    | "AutoMinorVersionUpgrade"
                    | "CopyTagsToSnapshot"
                    | "PubliclyAccessible" => {
                        document[key] = json!(match value.as_str() {
                            Some("true") => true,
                            Some("false") => false,
                            _ => return Err(invalid(format!("Invalid {key}"))),
                        })
                    }
                    "EngineLifecycleSupport"
                        if value == "open-source-rds-extended-support-disabled" =>
                    {
                        document[key] = value.clone();
                    }
                    "DBInstanceClass" => {
                        let class = value
                            .as_str()
                            .filter(|v| v.starts_with("db."))
                            .ok_or_else(|| invalid("Invalid DBInstanceClass"))?;
                        document[key] = json!(class);
                    }
                    "AllocatedStorage" => {
                        let previous = document["AllocatedStorage"].as_u64().unwrap_or(20);
                        let requested = value
                            .as_str()
                            .and_then(|v| v.parse::<u64>().ok())
                            .filter(|n| *n >= previous)
                            .ok_or_else(|| invalid("AllocatedStorage cannot shrink"))?;
                        // RDS rounds an increase below 10% up; an unchanged size is a no-op.
                        let storage = if requested > previous {
                            requested.max(previous.saturating_add(previous.div_ceil(10)))
                        } else {
                            previous
                        };
                        document[key] = json!(storage);
                    }
                    "StorageType" if *value == document["StorageType"] => {}
                    "MaxAllocatedStorage" => {}
                    "PreferredBackupWindow" | "PreferredMaintenanceWindow" => {
                        document[key] = json!(required(input, key)?)
                    }
                    _ => return Err(Error::unsupported(&format!("RDS ModifyDBInstance {key}"))),
                }
            }
            document["MaxAllocatedStorage"] = json!(max_allocated_storage(
                input,
                document["AllocatedStorage"].as_u64().unwrap_or(20),
                document["MaxAllocatedStorage"].as_u64().unwrap_or(0),
            )?);
            capabilities::validate_storage(
                document["StorageType"].as_str().unwrap_or("gp2"),
                document["AllocatedStorage"].as_u64().unwrap_or(20),
                document["MaxAllocatedStorage"].as_u64().unwrap_or(0),
            )?;
            if let Some(group)=text(input,"OptionGroupName") {
                let previous=document["Local"]["Options"].clone();
                let previous_status=document["OptionGroupMemberships"][0]["Status"].clone();
                options::associate(&*store.lock()?,ctx,&mut document,Some(group))?;
                let immediate=clusters::boolean(input,"ApplyImmediately",false)?;
                if previous==document["Local"]["Options"] && previous_status=="in-sync" {
                    options::applied(&mut document);
                } else {
                    document["Local"]["OptionApplyImmediately"]=json!(immediate);
                    if immediate && document["DBInstanceStatus"]=="available" { mysql::options::prepare(databases,&document).await?; }
                }
            }
            let credentials_changed = modify_credentials(store, databases, ctx, input, &mut document, #[cfg(feature = "discovery")] services).await?;
            if !credentials_changed && input.get("MasterUserPassword").is_some() {
                if document.get("MasterUserSecret").is_some() {
                    return Err(invalid("The master password is managed by RDS"));
                }
                if document["DBInstanceStatus"] != "available" {
                    return Err(Error::new(
                        "InvalidDBInstanceState",
                        "Password changes require an available local instance",
                    ));
                }
                let password = master_password(input)?;
                databases.admin_sql(&document, &password_sql(&document, required(&document,"MasterUsername")?, password)).await?;
            }
            readers::catch_up(databases,&document).await?;
            multi_az::modify(databases,store,ctx,&mut live,input,&mut document).await?;
            if network::changing_groups(input) {
                network::modify_groups(store, ctx, input, &mut document, prepared.as_ref())?;
            } else {
                save_database(store, ctx, &document)?;
            }
            if input.get("BackupRetentionPeriod").is_some() {
                if document["DBInstanceStatus"] == "available" {
                    databases.reload(&document).await?;
                    readers::reload(databases, &document).await?;
                    history::maintain(databases, store, ctx, &mut document).await?;
                } else if document["BackupRetentionPeriod"] == 0 {
                    history::maintain(databases, store, ctx, &mut document).await?;
                }
            }
            if input.get("OptionGroupName").is_some() && document["Local"]["OptionApplyImmediately"]==true && document["DBInstanceStatus"]=="available" {
                mysql::options::apply(databases,store,ctx,&mut live,&mut document).await?;
            }
            Ok(json!({"DBInstance":public(document)}))
        }
        "StopDBInstance" | "StartDBInstance" | "RebootDBInstance" | "DeleteDBInstance" => {
            for key in input
                .as_object()
                .ok_or_else(|| invalid("Expected Query fields"))?
                .keys()
            {
                if !matches!(
                    key.as_str(),
                    "Action"
                        | "Version"
                        | "DBInstanceIdentifier"
                        | "SkipFinalSnapshot"
                        | "DeleteAutomatedBackups"
                        | "ForceFailover"
                ) && !(action == "DeleteDBInstance" && key == "FinalDBSnapshotIdentifier")
                {
                    return Err(Error::unsupported(&format!("{action} {key}")));
                }
            }
            let name = instance_name(ctx, required(input, "DBInstanceIdentifier")?)?;
            let mut document = load(&*store.lock()?, ctx, "db", &name)?;
            if read_replicas::is_replica(&document) && matches!(action,"StopDBInstance"|"StartDBInstance")
                || read_replicas::has_replicas(&document) && action=="StopDBInstance" {
                return Err(Error::new("InvalidDBInstanceState","An instance participating in read replication cannot be stopped"));
            }
            if read_replicas::is_replica(&document) && action=="DeleteDBInstance" && text(input,"SkipFinalSnapshot")!=Some("true") {
                return Err(Error::unsupported("Promote the read replica before taking a final snapshot, or use SkipFinalSnapshot"));
            }
            if clusters::boolean(input,"ForceFailover",false)? {
                if action != "RebootDBInstance" { return Err(invalid("ForceFailover requires RebootDBInstance")); }
                multi_az::failover(databases,store,ctx,&mut live,&mut document,true).await?;
                return Ok(json!({"DBInstance":public(document)}));
            }
            snapshots::guard_source(&*store.lock()?, ctx, &document)?;
            if action == "DeleteDBInstance" {
                guard_integration_source(&*store.lock()?, ctx, required(&document,"DBInstanceArn")?, "InvalidDBInstanceState")?;
                if document["DeletionProtection"] == true {
                    return Err(invalid("Deletion protection is enabled"));
                }
                let skip = match text(input, "SkipFinalSnapshot") {
                    None | Some("false") => false,
                    Some("true") => true,
                    _ => return Err(invalid("Invalid SkipFinalSnapshot")),
                };
                if text(input, "DeleteAutomatedBackups")
                    .is_some_and(|v| !matches!(v, "true" | "false"))
                {
                    return Err(invalid("Invalid DeleteAutomatedBackups"));
                }
                if skip == input.get("FinalDBSnapshotIdentifier").is_some() {
                    return Err(Error::new(
                        "InvalidParameterCombination",
                        "Specify a FinalDBSnapshotIdentifier or enable SkipFinalSnapshot",
                    ));
                }
                if document["DBInstanceStatus"] == "deleting" {
                    return Err(Error::new(
                        "InvalidDBInstanceState",
                        "Instance is already being deleted",
                    ));
                }
                backup_replication::reconcile(store, databases, Some((ctx, &name)), true).await?;
                let mut db = store.lock()?;
                let tx = db.transaction()?;
                let retained = backups::prepare(&tx,ctx,&mut document,input)?;
                if !skip {
                    let snapshot = super::name(input, "FinalDBSnapshotIdentifier")?;
                    snapshots::prepare_final(&tx, ctx, &mut document, &snapshot)?;
                } else if retained {
                    document["DBInstanceStatus"] = json!("deleting");
                    save(&tx,ctx,"db",&name,&document)?;
                }
                tx.commit()?;
                if !skip || retained { return Ok(json!({"DBInstance":public(document)})); }
            } else {
                let expected = if action == "StartDBInstance" {
                    "stopped"
                } else {
                    "available"
                };
                if document["DBInstanceStatus"] != expected {
                    return Err(Error::new(
                        "InvalidDBInstanceState",
                        format!("Instance must be {expected}"),
                    ));
                }
            }
            if matches!(action, "StartDBInstance" | "RebootDBInstance") {
                parameters::reboot(&mut document)?;
                read_replicas::validate_connections(&*store.lock()?, ctx, &document)?;
            }
            if action == "StopDBInstance" {
                history::maintain(databases, store, ctx, &mut document).await?;
                history::checkpoint(databases, store, ctx, &mut document).await?;
                history::pause(&mut document);
            }
            document["DBInstanceStatus"] = json!(match action {
                "StopDBInstance" => "stopping",
                "StartDBInstance" => "starting",
                "RebootDBInstance" => "rebooting",
                _ => "deleting",
            });
            save_database(store, ctx, &document)?;
            if action=="DeleteDBInstance" && read_replicas::has_replicas(&document) {
                databases.complete_deletion(store,ctx,&mut live,&mut document).await?;
                return Ok(json!({"DBInstance":public(document)}));
            }
            let id = required(&document["Local"], "Id")?.to_owned();
            if let Some(mut child) = live.remove(&id) {
                stop_child(&mut child).await;
            }
            members::stop(databases, &format!("{id}:endpoint")).await?;
            readers::stop(&mut live,&document).await;
            if matches!(action, "StartDBInstance" | "RebootDBInstance") {
                if let Err(error) = databases.start(&mut live, &document).await {
                    document["DBInstanceStatus"] = json!(if action == "StartDBInstance" {
                        "stopped"
                    } else {
                        "failed"
                    });
                    save_database(store, ctx, &document)?;
                    return Err(error);
                }
                history::resume(&mut document);
                document["DBInstanceStatus"] = json!("available");
                parameters::applied(&mut document);
                options::applied(&mut document);
                save_database(store, ctx, &document)?;
            } else if action == "StopDBInstance" {
                document["DBInstanceStatus"] = json!("stopped");
                save_database(store, ctx, &document)?;
            } else {
                databases
                    .complete_deletion(store, ctx, &mut live, &mut document)
                    .await?;
            }
            Ok(json!({"DBInstance":public(document)}))
        }
        _ => handle(store, ctx, action, input),
    };
    #[cfg(feature = "discovery")]
    if matches!(
        action,
        "CreateDBInstance" | "RestoreDBInstanceFromDBSnapshot" | "RestoreDBInstanceToPointInTime" | "ModifyDBInstance" | "DeleteDBInstance"
    ) && let Err(error) = network::cleanup(store, services).await
    {
        tracing::warn!(%error, "RDS network cleanup will retry");
    }
    drop(live);
    result
}

impl Databases {
    /// Release reservations left by deleted databases or interrupted creation.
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

// Local files grow on the host filesystem. Preserve AWS storage settings without
// reserving GiBs or imposing a local disk quota.
fn max_allocated_storage(input: &Value, allocated: u64, default: u64) -> Result<u64, Error> {
    let maximum = match text(input, "MaxAllocatedStorage") {
        Some(value) => value.parse::<u64>()
            .map_err(|_| invalid("MaxAllocatedStorage must be a nonnegative integer"))?,
        None => default,
    };
    if maximum != 0 && maximum != allocated
        && maximum < allocated.saturating_add(allocated.div_ceil(10)) {
        return Err(invalid("MaxAllocatedStorage must equal AllocatedStorage to disable autoscaling, or be at least 10% greater"));
    }
    Ok(maximum)
}

fn instance_settings(
    db: &Connection,
    ctx: &Context,
    group: &str,
    family: &str,
    pglite: bool,
) -> Result<std::collections::BTreeMap<String, Value>, Error> {
    let parameters = load(db, ctx, "pg", group)?;
    if parameters["DBParameterGroupFamily"] != family {
        return Err(invalid("Parameter group family must match the database engine version"));
    }
    if pglite && group != format!("default.{family}") {
        return Err(Error::unsupported("PGlite custom parameter groups"));
    }
    parameters::settings(&parameters)
}

fn create(
    db: &Connection,
    runtime: &Databases,
    ctx: &Context,
    input: &Value,
    version: &str,
    snapshot: Option<&Value>,
    prepared: Option<&network::Prepared>,
    remote: bool,
    replica_source: Option<&Value>,
) -> Result<Value, Error> {
    if let Some(snapshot) = snapshot {
        if mysql::engine(snapshot) && !mysql::compatible_version(required(snapshot,"EngineVersion")?,version,snapshot["Engine"] == "aurora-mysql") {
            return Err(invalid("MySQL snapshot version must match the installed runtime"));
        }
        if text(snapshot, "EngineVersion").and_then(|v| v.split('.').next()) != version.split('.').next() {
            return Err(invalid("Snapshot database major version must match the installed runtime"));
        }
    }
    network::recheck(db, ctx, prepared)?;
    let name = name(input, "DBInstanceIdentifier")?;
    if name.len() > 63 {
        return Err(invalid("DBInstanceIdentifier cannot exceed 63 characters"));
    }
    absent(db, ctx, "db", &name)?;
    let engine = text(input, "Engine").or_else(|| snapshot.and_then(|doc| text(doc,"Engine"))).unwrap_or("postgres");
    if snapshot.is_some_and(|doc|doc["Engine"] != engine) { return Err(invalid("Engine must match the database snapshot")); }
    if !matches!(engine, "postgres" | "mysql") {
        return Err(Error::unsupported(
            "Supported native instance engines are postgres and mysql",
        ));
    }
    if text(input, "EngineVersion")
        .is_some_and(|v| if engine == "mysql" { !mysql::compatible_version(v,version,false) } else { v != version.split('.').next().unwrap_or(version) && v != version })
    {
        return Err(invalid(format!(
            "The installed database engine version is {version}"
        )));
    }
    for (key, value) in input
        .as_object()
        .ok_or_else(|| invalid("Expected Query fields"))?
    {
        let field = key.split('.').next().unwrap_or(key);
        if snapshot.is_some()
            && matches!(
                field,
                "MasterUsername" | "MasterUserPassword" | "EngineVersion"
            )
        {
            return Err(invalid(format!(
                "{field} cannot be specified during snapshot restore"
            )));
        }
        match field {
            "DBSnapshotIdentifier" if snapshot.is_some() => {}
            "Action"
            | "Version"
            | "Engine"
            | "EngineVersion"
            | "DBInstanceIdentifier"
            | "DBInstanceClass"
            | "CACertificateIdentifier"
            | "DBCapacityReservationIdentifier"
            | "AllocatedStorage"
            | "MaxAllocatedStorage"
            | "StorageType"
            | "MasterUsername"
            | "MasterUserPassword"
            | "DBName"
            | "DBSubnetGroupName"
            | "DBParameterGroupName"
            | "OptionGroupName"
            | "VpcSecurityGroupIds"
            | "AvailabilityZone"
            | "Port"
            | "Tags"
            | "DeletionProtection"
            | "AutoMinorVersionUpgrade"
            | "CopyTagsToSnapshot"
            | "PubliclyAccessible"
            | "PreferredBackupWindow"
            | "PreferredMaintenanceWindow" => {}
            "StorageEncrypted" => { clusters::boolean(input,"StorageEncrypted",false)?; }
            "MultiAZ" => { clusters::boolean(input,"MultiAZ",false)?; }
            "EnableIAMDatabaseAuthentication"
            | "EnablePerformanceInsights"
            | "EnableCustomerOwnedIp"
            | "DedicatedLogVolume"
                if value == "false" => {}
            "BackupRetentionPeriod" => { crate::rds::backups::retention(input,0)?; }
            "MonitoringInterval" if value == "0" => {}
            "LicenseModel" if value == if engine == "mysql" { "general-public-license" } else { "postgresql-license" } => {}
            "NetworkType" if value == "IPV4" => {}
            "DatabaseInsightsMode" if value == "standard" => {}
            "EngineLifecycleSupport" if value == "open-source-rds-extended-support-disabled" => {}
            "ManageMasterUserPassword" if value == "true" || value == "false" => {}
            "MasterUserSecretKmsKeyId" => {}
            _ => return Err(Error::unsupported(&format!("RDS CreateDBInstance {field}"))),
        }
    }
    let class = text(input, "DBInstanceClass")
        .or_else(|| snapshot.and_then(|s| s["Local"]["DBInstanceClass"].as_str()))
        .ok_or_else(|| invalid("DBInstanceClass is required"))?;
    if !class.starts_with("db.") {
        return Err(invalid("DBInstanceClass must start with db."));
    }
    let original_storage = snapshot
        .and_then(|s| s["AllocatedStorage"].as_u64())
        .unwrap_or(20);
    let storage_default = original_storage.to_string();
    let storage = text(input, "AllocatedStorage")
        .unwrap_or(&storage_default)
        .parse::<u64>()
        .ok()
        .filter(|n| *n >= 20)
        .ok_or_else(|| invalid("AllocatedStorage must be at least 20 GiB"))?;
    if storage < original_storage {
        return Err(invalid(
            "AllocatedStorage cannot be smaller than the snapshot",
        ));
    }
    let maximum = max_allocated_storage(input, storage, 0)?;
    let storage_type = text(input, "StorageType")
        .or_else(|| snapshot.and_then(|s| s["StorageType"].as_str()))
        .unwrap_or("gp2");
    if !matches!(storage_type, "gp2" | "gp3" | "standard") {
        return Err(Error::unsupported("RDS provisioned IOPS storage"));
    }
    capabilities::validate_storage(storage_type, storage, maximum)?;
    let username = if let Some(source) = replica_source { required(source,"MasterUsername")?
    } else if let Some(snapshot) = snapshot {
        required(snapshot, "MasterUsername")?
    } else {
        required(input, "MasterUsername")?
    };
    if username.len() > 16
        || !username.as_bytes()[0].is_ascii_alphabetic()
        || !username
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_')
        || matches!(username.to_lowercase().as_str(), "rdsadmin" | "public")
        || engine == "mysql" && username.eq_ignore_ascii_case("root")
    {
        return Err(invalid("Invalid database master username"));
    }
    let managed = text(input, "ManageMasterUserPassword") == Some("true");
    if managed && input.get("MasterUserPassword").is_some() {
        return Err(invalid(
            "MasterUserPassword cannot be supplied with ManageMasterUserPassword=true",
        ));
    }
    if !managed && input.get("MasterUserSecretKmsKeyId").is_some() {
        return Err(invalid(
            "MasterUserSecretKmsKeyId requires ManageMasterUserPassword=true",
        ));
    }
    if !managed && snapshot.is_none() && replica_source.is_none() {
        master_password(input)?;
    }
    // PostgreSQL restore ignores DBName; all captured databases keep their names.
    let database = if let Some(source) = replica_source { text(source,"DBName").unwrap_or("postgres")
    } else if let Some(snapshot) = snapshot {
        snapshot["Local"]["DBName"].as_str().unwrap_or("postgres")
    } else {
        text(input, "DBName").unwrap_or("postgres")
    };
    if database.is_empty()
        || database.len() > 63
        || !database.as_bytes()[0].is_ascii_alphabetic()
        || !database
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_')
        || matches!(database, "template0" | "template1")
        || engine == "mysql" && matches!(database.to_lowercase().as_str(), "mysql" | "sys" | "information_schema" | "performance_schema")
    {
        return Err(invalid("Invalid DBName"));
    }
    let family = mysql::family(engine, version);
    let default_group = format!("default.{family}");
    let group = text(input, "DBParameterGroupName")
        .unwrap_or(&default_group)
        .to_lowercase();
    let settings = instance_settings(db, ctx, &group, &family, runtime.pglite.is_some())?;
    let loopback = runtime.pglite.is_none() && readers::endpoint_address(runtime).is_some();
    let port = if runtime.pglite.is_some() {
        0
    } else if let Some(port) = text(input, "Port") {
        port.parse::<u16>()
            .ok()
            .filter(|p| *p >= 1150)
            .ok_or_else(|| invalid("Port must be 1150 to 65535"))?
    } else if loopback {
        if engine == "mysql" { 3306 } else { 5432 }
    } else {
        TcpListener::bind((runtime.bind, 0))
            .map_err(runtime_error)?
            .local_addr()
            .map_err(runtime_error)?
            .port()
    };
    let (backup_window, maintenance_window) = maintenance::windows::defaults(text(input, "PreferredBackupWindow"), text(input, "PreferredMaintenanceWindow"))?;
    let mut document = json!({"DBInstanceIdentifier":name,"DBInstanceArn":arn(ctx,"db",&name),"DbiResourceId":format!("db-{}",uuid::Uuid::new_v4().simple().to_string().to_uppercase()),"DBInstanceStatus":"creating","DBInstanceClass":class,"Engine":engine,"EngineVersion":version,"MasterUsername":username,"DBName":database,"AllocatedStorage":storage,"StorageType":storage_type,"StorageEncrypted":false,"BackupRetentionPeriod":0,"MultiAZ":false,"Endpoint":{"Address":runtime.host,"Port":port,"HostedZoneId":"LOCAL"},"DBParameterGroups":[{"DBParameterGroupName":group,"ParameterApplyStatus":"in-sync"}],"VpcSecurityGroups":[],"DBSecurityGroups":[],"OptionGroupMemberships":[],"PendingModifiedValues":{},"ReadReplicaDBInstanceIdentifiers":[],"ReadReplicaDBClusterIdentifiers":[],"IAMDatabaseAuthenticationEnabled":false,"PerformanceInsightsEnabled":false,"MonitoringInterval":0,"LicenseModel":if engine == "mysql" {"general-public-license"} else {"postgresql-license"},"NetworkType":"IPV4","MaxAllocatedStorage":0,"InstanceCreateTime":chrono::Utc::now().to_rfc3339(),"PreferredBackupWindow":backup_window,"PreferredMaintenanceWindow":maintenance_window,"Tags":tags(input)?,"Local":{"Id":uuid::Uuid::new_v4().to_string(),"Parameters":settings}});
    certificates::apply(db, ctx, input, &mut document)?;
    if loopback {
        document["Endpoint"]["Address"] = json!(loopback_address(port)?);
        document["Local"]["NativePort"] = json!(TcpListener::bind((runtime.bind, 0))
            .map_err(runtime_error)?.local_addr().map_err(runtime_error)?.port());
    }
    let encrypted = snapshot.is_some_and(|source| source["Encrypted"] == true);
    if encrypted && text(input,"StorageEncrypted") == Some("false") { return Err(invalid("An encrypted snapshot cannot be restored without encryption")); }
    document["StorageEncrypted"] = json!(clusters::boolean(input,"StorageEncrypted",encrypted)?);
    document["MaxAllocatedStorage"] = json!(maximum);
    let retention = snapshot.and_then(|source| source["BackupRetentionPeriod"].as_u64()
        .or_else(|| source["Local"]["BackupRetentionPeriod"].as_u64()))
        .unwrap_or(if runtime.pglite.is_some() {0} else {1});
    document["BackupRetentionPeriod"] = json!(crate::rds::backups::retention(input,retention)?);

    if snapshot.is_none() && input.get("DBName").is_none() && replica_source.is_none_or(|source| source.get("DBName").is_none()) {
        document.as_object_mut().expect("instance").remove("DBName");
    }
    if let Some(value) = input.get("EngineLifecycleSupport") {
        document["EngineLifecycleSupport"] = value.clone();
    }
    for (key, default) in [
        ("DeletionProtection", false),
        ("PubliclyAccessible", false),
        ("CopyTagsToSnapshot", false),
        ("AutoMinorVersionUpgrade", true),
    ] {
        document[key] = json!(match text(input, key) {
            None => default,
            Some("true") => true,
            Some("false") => false,
            _ => return Err(invalid(format!("Invalid {key}"))),
        });
    }
    if let Some(group) = text(input, "DBSubnetGroupName") {
        let group = load(db, ctx, "subgrp", &group.to_lowercase())?;
        let mut fields = json!({});
        for (i, subnet) in group["Subnets"]
            .as_array()
            .ok_or_else(|| runtime_error("Invalid subnet group"))?
            .iter()
            .enumerate()
        {
            fields[format!("SubnetIds.SubnetIdentifier.{}", i + 1)] =
                subnet["SubnetIdentifier"].clone();
        }
        if group["Local"]["NetworkSource"] == "ec2" && prepared.is_none() {
            return Err(Error::new(
                "ServiceDisabled",
                "The subnet group requires EC2 discovery",
            ));
        }
        subnets(db, ctx, &fields, prepared)?;
        let requested = text(input, "AvailabilityZone");
        let zones: Vec<_> = group["Subnets"]
            .as_array()
            .expect("validated group")
            .iter()
            .filter_map(|s| s["SubnetAvailabilityZone"]["Name"].as_str())
            .collect();
        if requested.is_some_and(|z| !zones.contains(&z)) {
            return Err(invalid("AvailabilityZone is not in the subnet group"));
        }
        document["AvailabilityZone"] = json!(requested.unwrap_or(zones[0]));
        document["DBSubnetGroup"] = public(group);
    } else {
        document["AvailabilityZone"] =
            json!(text(input, "AvailabilityZone").unwrap_or(&format!("{}a", ctx.region)));
    }
    document["MultiAZ"] = json!(clusters::boolean(input,"MultiAZ",false)?);
    options::associate(db,ctx,&mut document,text(input,"OptionGroupName").or_else(||snapshot.and_then(|s|text(s,"OptionGroupName"))))?;
    if document["MultiAZ"] == true {
        if input.get("AvailabilityZone").is_some() { return Err(invalid("AvailabilityZone cannot be specified for a Multi-AZ instance")); }
        multi_az::configure(runtime,ctx,&mut document)?;
    }
    let security_groups = members(input, "VpcSecurityGroupIds")?;
    for group in security_groups.into_values() {
        let id = required(&group, "Value")?;
        let vpc = required(&document["DBSubnetGroup"], "VpcId")?;
        let resource = network::resource(db, ctx, "security-group", id, prepared)?;
        if resource["vpcId"] != vpc {
            return Err(invalid("Security group must belong to the database VPC"));
        }
        document["VpcSecurityGroups"]
            .as_array_mut()
            .expect("security groups")
            .push(json!({"VpcSecurityGroupId":id,"Status":"active"}));
    }
    if let Some(token) = prepared.and_then(|value| value.token.as_ref()) {
        document["Local"]["NetworkToken"] = json!(token);
    }
    if remote {
        document["Local"]["SecretToken"] = json!(uuid::Uuid::new_v4().to_string());
        document["Local"]["PendingSecretVersion"] = json!(uuid::Uuid::new_v4().to_string());
    }
    if let Some(snapshot) = snapshot {
        document["Local"]["RestoreSnapshotId"] = snapshot["Local"]["Id"].clone();
        if let Some(time) = snapshot["Local"].get("RestoreTime") { document["Local"]["RestoreTime"] = time.clone(); }
        document["Local"]["RestoreSnapshotEncrypted"] = snapshot["Encrypted"].clone();
        if snapshot["Local"]["DBName"].as_str().is_none() {
            document.as_object_mut().expect("instance").remove("DBName");
        }
        if document["Tags"]
            .as_object()
            .is_some_and(|tags| tags.is_empty())
        {
            let source = load(db, ctx, "db", required(snapshot, "DBInstanceIdentifier")?);
            document["Tags"] = match source {
                Ok(source) if source["Local"]["Id"] == snapshot["Local"]["SourceId"] => {
                    source["Tags"].clone()
                }
                Ok(_) => snapshot["Tags"].clone(),
                Err(error) if error.status == StatusCode::NOT_FOUND => snapshot["Tags"].clone(),
                Err(error) => return Err(error),
            };
        }
    }
    capacity_reservations::attach(db, ctx, input, &mut document)?;
    Ok(document)
}

#[cfg_attr(not(any(feature = "discovery", all(feature = "secretsmanager", feature = "kms"))), allow(unused_variables))]
async fn modify_credentials(
    store: &Store,
    databases: &Databases,
    ctx: &Context,
    input: &Value,
    document: &mut Value,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<bool, Error> {
    let cluster = document.get("DBClusterArn").is_some();
    let status_key = if cluster {
        "Status"
    } else {
        "DBInstanceStatus"
    };
    let state_error = if cluster {
        "InvalidDBClusterStateFault"
    } else {
        "InvalidDBInstanceState"
    };
    let managed = document.get("MasterUserSecret").is_some();
    let requested_management = text(input, "ManageMasterUserPassword").map(|v| v == "true");
    if requested_management == Some(true) && input.get("MasterUserPassword").is_some() {
        return Err(invalid(
            "MasterUserPassword cannot be supplied with ManageMasterUserPassword=true",
        ));
    }
    // Cluster modification ignores the creation-only key once management is enabled.
    // Terraform resends it when reconciling an imported cluster.
    if input.get("MasterUserSecretKmsKeyId").is_some()
        && !(requested_management == Some(true) && !managed || cluster && managed)
    {
        return Err(invalid(
            "MasterUserSecretKmsKeyId can only be set when enabling password management",
        ));
    }
    if requested_management.is_some()
        && (document["Local"].get("PendingSecretVersion").is_some()
            || document["Local"]["PasswordPending"] == true)
    {
        return Err(Error::new(
            state_error,
            "A managed password update is still in progress",
        ));
    }
    if let Some(enabled) = requested_management.filter(|enabled| *enabled != managed) {
        if document[status_key] != "available" {
            return Err(Error::new(
                state_error,
                "Changing password management requires an available database",
            ));
        }
        if text(input, "RotateMasterUserPassword") == Some("true") {
            return Err(invalid(
                "Cannot rotate the secret while changing password management",
            ));
        }
        let password = if enabled {
            None
        } else {
            Some(master_password(input)?)
        };
        #[cfg(feature = "discovery")]
        if document["Local"].get("SecretToken").is_some()
            || (enabled && remote_credentials::selected(&*store.lock()?, services)?)
        {
            databases
                .change_remote_credentials(
                    store,
                    ctx,
                    document,
                    enabled,
                    password,
                    text(input, "MasterUserSecretKmsKeyId"),
                    services,
                )
                .await?;
            return Ok(true);
        }
        #[cfg(all(feature = "secretsmanager", feature = "kms"))]
        {
            databases
                .change_credential_management(
                    store,
                    ctx,
                    document,
                    enabled,
                    password,
                    text(input, "MasterUserSecretKmsKeyId"),
                )
                .await?;
            return Ok(true);
        }
        #[cfg(not(all(feature = "secretsmanager", feature = "kms")))]
        {
            let _ = password;
            return Err(Error::unsupported(
                "Changing RDS password management requires the secretsmanager and kms features",
            ));
        }
    }
    if text(input, "RotateMasterUserPassword") == Some("true") {
        if document["Local"]["DisableManagedSecret"] == true {
            return Err(Error::new(
                state_error,
                "Disabling password management is still in progress",
            ));
        }
        if document.get("MasterUserSecret").is_none() {
            return Err(invalid(
                "RotateMasterUserPassword requires an RDS-managed secret",
            ));
        }
        if text(input, "ApplyImmediately") != Some("true")
            || input.get("MasterUserPassword").is_some()
        {
            return Err(invalid(
                "Managed password rotation requires ApplyImmediately=true and no MasterUserPassword",
            ));
        }
        if document[status_key] != "available" {
            return Err(Error::new(
                state_error,
                "Password rotation requires an available database",
            ));
        }
        #[cfg(feature = "discovery")]
        if document["Local"].get("SecretToken").is_some() {
            databases
                .rotate_remote_credentials(store, ctx, document, services)
                .await?;
            return Ok(true);
        }
        #[cfg(all(feature = "secretsmanager", feature = "kms"))]
        {
            databases.rotate_credentials(store, ctx, document).await?;
            return Ok(true);
        }
        #[cfg(not(all(feature = "secretsmanager", feature = "kms")))]
        return Err(Error::unsupported(
            "RDS-managed rotation requires the secretsmanager and kms features",
        ));
    }
    Ok(false)
}

// Keep local credential creation in the same transaction as instance admission.
#[cfg_attr(not(all(feature = "secretsmanager", feature = "kms")), allow(unused_variables))]
fn bootstrap(
    db: &Connection,
    runtime: &Databases,
    ctx: &Context,
    input: &Value,
    document: &mut Value,
) -> Result<String, Error> {
    let username = required(document, "MasterUsername")?.to_owned();
    let database = text(document, "DBName").or_else(|| text(document, "DatabaseName")).unwrap_or("postgres").to_owned();
    let managed = text(input, "ManageMasterUserPassword") == Some("true");
    if document["Local"].get("RestoreSnapshotId").is_some() {
        if managed {
            #[cfg(all(feature = "secretsmanager", feature = "kms"))]
            {
                let (secret, pending) = crate::secretsmanager::prepare_rds_management(
                    db,
                    ctx,
                    document,
                    text(input, "MasterUserSecretKmsKeyId"),
                )?;
                document["MasterUserSecret"] = secret;
                document["Local"]["PendingSecretVersion"] = json!(pending);
            }
            #[cfg(not(all(feature = "secretsmanager", feature = "kms")))]
            return Err(Error::unsupported(
                "RDS-managed credentials require the secretsmanager and kms features",
            ));
        }
        return Ok(String::new());
    }
    let password = if managed {
        #[cfg(all(feature = "secretsmanager", feature = "kms"))]
        {
            let (secret, password) = crate::secretsmanager::create_rds_secret(
                db,
                ctx,
                document,
                text(input, "MasterUserSecretKmsKeyId"),
            )?;
            document["MasterUserSecret"] = secret;
            password
        }
        #[cfg(not(all(feature = "secretsmanager", feature = "kms")))]
        return Err(Error::unsupported(
            "RDS-managed credentials require the secretsmanager and kms features",
        ));
    } else {
        master_password(input)?.to_owned()
    };
    // The application master is not a PostgreSQL superuser and cannot read host files.
    if runtime.pglite.is_some() {
        document["Local"]["Backend"] = json!("pglite");
        document["Endpoint"]["Address"] = json!(runtime.directory(document)?.join("socket"));
        document["Endpoint"]["Port"] = json!(0);
        let sql = format!(
            "DO $bootstrap$ BEGIN IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname={user}) THEN CREATE ROLE {identifier} LOGIN CREATEDB CREATEROLE; END IF; END $bootstrap$; ALTER ROLE {identifier} PASSWORD {password};",
            user = quote(&username),
            identifier = identifier(&username),
            password = quote(&password)
        );
        return Ok(sql);
    }
    let sql = engine_bootstrap(document, &username, &database, &password);
    Ok(sql)
}
fn engine_bootstrap(document: &Value, username: &str, database: &str, password: &str) -> String {
    if mysql::engine(document) { mysql::bootstrap(username, text(document,"DBName").or_else(||text(document,"DatabaseName")).unwrap_or(""), password) }
    else { native_bootstrap(username, database, password) }
}
fn password_sql(document: &Value, username: &str, password: &str) -> String {
    if mysql::engine(document) { mysql::password(username, password) }
    else { format!("ALTER ROLE {} PASSWORD {};", identifier(username), quote(password)) }
}
fn native_bootstrap(username: &str, database: &str, password: &str) -> String {
    format!(
        "SELECT format('CREATE ROLE %I LOGIN CREATEDB CREATEROLE', {user}) WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname={user})\n\\gexec\nALTER ROLE {identifier} PASSWORD {password};\nSELECT format('CREATE DATABASE %I OWNER %I', {database}, {user}) WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname={database})\n\\gexec\nALTER DATABASE {db_identifier} OWNER TO {identifier};\n",
        user = quote(username),
        identifier = identifier(username),
        password = quote(password),
        database = quote(database),
        db_identifier = identifier(database)
    )
}

fn master_password(input: &Value) -> Result<&str, Error> {
    let password = required(input, "MasterUserPassword")?;
    if !(8..=128).contains(&password.len())
        || !password
            .bytes()
            .all(|b| b.is_ascii_graphic() && !b"/@\"".contains(&b))
    {
        return Err(invalid(
            "PostgreSQL master passwords require 8 to 128 printable ASCII characters excluding /, @, double quotes and spaces",
        ));
    }
    Ok(password)
}
fn instance_name(ctx: &Context, value: &str) -> Result<String, Error> {
    if value.starts_with("arn:") {
        let (kind, name) = resource(ctx, value)?;
        if kind != "db" {
            return Err(invalid("Expected DB instance ARN"));
        }
        Ok(name.into())
    } else {
        Ok(value.to_lowercase())
    }
}
fn delete_managed_secret(db: &Connection, ctx: &Context, document: &Value) -> Result<(), Error> {
    if document["Local"].get("SecretToken").is_none()
        && let Some(secret) = document["MasterUserSecret"]["SecretArn"].as_str()
    {
        // Cleanup also works after removing Secrets Manager and KMS from the build.
        db.execute("DELETE FROM secrets WHERE arn=?1 AND account=?2 AND region=?3 AND json_extract(document,'$.OwningService')='rds'", params![secret,ctx.account,ctx.region])?;
    }
    Ok(())
}

fn delete_instance(store: &Store, ctx: &Context, document: &Value) -> Result<(), Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    delete_managed_secret(&tx, ctx, document)?;
    read_replicas::detach(&tx, ctx, document)?;
    tx.execute(
        "DELETE FROM rds_resources WHERE account=?1 AND region=?2 AND kind='db' AND name=?3",
        params![
            ctx.account,
            ctx.region,
            required(document, "DBInstanceIdentifier")?
        ],
    )?;
    tx.commit()?;
    Ok(())
}

fn save_database(store: &Store, ctx: &Context, document: &Value) -> Result<(), Error> {
    let cluster = document.get("DBClusterArn").is_some();
    save(&*store.lock()?, ctx, if cluster { "cluster" } else { "db" },
        required(document, if cluster { "DBClusterIdentifier" } else { "DBInstanceIdentifier" })?, document)
}

fn loopback_address(port: u16) -> Result<String, Error> {
    (0..256).find_map(|_| {
        let bytes = uuid::Uuid::new_v4().into_bytes();
        let ip = std::net::Ipv4Addr::new(127, bytes[0].max(1), bytes[1], bytes[2].max(1));
        TcpListener::bind((ip, port)).is_ok().then(|| ip.to_string())
    }).ok_or_else(|| runtime_error("Could not allocate an IPv4 loopback endpoint for RDS"))
}

fn native_port(document: &Value) -> Result<u64, Error> {
    document["Local"]["NativePort"].as_u64().or_else(|| document["Port"].as_u64()).or_else(|| document["Endpoint"]["Port"].as_u64())
        .filter(|port| *port > 0 && *port <= 65535).ok_or_else(|| runtime_error("Invalid native database port"))
}
fn quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}
fn identifier(value: &str) -> String {
    format!("\"{}\"", value.replace('"', "\"\""))
}
fn runtime_error(message: impl std::fmt::Display) -> Error {
    Error::internal(format!("Database runtime: {message}"))
}
fn private_directory(path: &Path) -> std::io::Result<()> {
    fs::create_dir_all(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}
fn private_write(path: &Path, data: &[u8]) -> Result<(), Error> {
    use std::io::Write;
    let mut options = OpenOptions::new();
    options.create(true).truncate(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path).map_err(runtime_error)?;
    file.write_all(data).map_err(runtime_error)?;
    file.sync_all().map_err(runtime_error)
}
async fn output(command: &mut Command) -> Result<String, Error> {
    command.kill_on_drop(true).stdin(Stdio::null());
    let output = tokio::time::timeout(Duration::from_secs(30), command.output())
        .await
        .map_err(|_| runtime_error("Runtime tool timed out"))?
        .map_err(runtime_error)?;
    if !output.status.success() {
        return Err(runtime_error(String::from_utf8_lossy(&output.stderr)));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}
async fn stop_child(child: &mut Child) {
    if child.try_wait().ok().flatten().is_some() {
        return;
    }
    if let Some(pid) = child.id() {
        // PostgreSQL uses SIGINT for fast shutdown; MySQL ignores SIGINT.
        let mysql = fs::read_link(format!("/proc/{pid}/exe")).ok()
            .and_then(|path|path.file_name().map(|name|name.to_string_lossy().starts_with("mysqld")))
            .unwrap_or(false);
        let _ = nix::sys::signal::kill(
            nix::unistd::Pid::from_raw(pid as i32),
            if mysql { nix::sys::signal::Signal::SIGTERM } else { nix::sys::signal::Signal::SIGINT },
        );
    }
    if tokio::time::timeout(Duration::from_secs(10), child.wait())
        .await
        .is_err()
    {
        let _ = child.kill().await;
        let _ = child.wait().await;
    }
}

fn replace_configuration(path: &Path, data: &[u8]) -> Result<(), Error> {
    let staging = path.with_added_extension("next");
    private_write(&staging, data)?;
    fs::rename(staging, path).map_err(runtime_error)
}

fn describe_instances(
    store: &Store,
    runtime: &Databases,
    ctx: &Context,
    action: &str,
    input: &Value,
    mut live: Option<&mut HashMap<String, Child>>,
) -> Result<Value, Error> {
    let db = store.lock()?;
    let mut documents = if let Some(id) = text(input, "DBInstanceIdentifier") {
        vec![load(&db, ctx, "db", &instance_name(ctx, id)?)?]
    } else {
        list(&db, ctx, "db")?
    };
    for filter in members(input, "Filters")?.into_values() {
        let name = required(&filter, "Name")?;
        if !matches!(
            name,
            "db-instance-id" | "dbi-resource-id" | "engine" | "db-cluster-id" | "domain"
        ) {
            return Err(invalid(format!("Unsupported DB instance filter {name}")));
        }
        let values: Vec<_> = members(&filter, "Values")?
            .into_values()
            .map(|v| Ok(required(&v, "Value")?.to_owned()))
            .collect::<Result<_, Error>>()?;
        if values.is_empty() {
            return Err(invalid("Filter Values cannot be empty"));
        }
        documents.retain(|d| {
            values.iter().any(|v| match name {
                "db-instance-id" => {
                    d["DBInstanceIdentifier"] == v.to_lowercase() || d["DBInstanceArn"] == *v
                }
                "dbi-resource-id" => d["DbiResourceId"] == *v,
                "db-cluster-id" => d["DBClusterIdentifier"] == v.to_lowercase() || d["DBClusterIdentifier"].as_str().is_some_and(|name| arn(ctx,"cluster",name)==*v),
                "engine" => d["Engine"] == *v,
                _ => false,
            })
        });
    }
    for document in &mut documents {
        let Some(live) = live.as_mut() else { break };
        if document["DBInstanceStatus"] == "available" {
            let id = required(&document["Local"], "Id")?;
            let running = if document.get("DBClusterIdentifier").is_some() {
                members::running(runtime, document)?
                    && readers::running(live, &members::parent(&db, ctx, document)?, document)?
                    && match live.get_mut(required(&document["Local"],"ClusterId")?) { Some(child) => child.try_wait().map_err(runtime_error)?.is_none(), None => false }
            } else if let Some(child) = live.get_mut(id) {
                child.try_wait().map_err(runtime_error)?.is_none()
            } else {
                false
            };
            if !running {
                document["DBInstanceStatus"] = json!("failed");
                save(
                    &db,
                    ctx,
                    "db",
                    required(document, "DBInstanceIdentifier")?,
                    document,
                )?;
            }
        }
    }
    page(
        ctx,
        action,
        input,
        "DBInstances",
        documents.into_iter().map(public).collect(),
    )
}

fn guard_integration_source(db: &Connection, ctx: &Context, source: &str, code: &'static str) -> Result<(), Error> {
    let attached: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM rds_resources WHERE account=?1 AND region=?2
         AND kind='integration' AND json_extract(document,'$.SourceArn')=?3)",
        params![ctx.account, ctx.region, source],
        |row| row.get(0),
    )?;
    if attached {
        return Err(Error::new(code, "Delete the zero-ETL integration before deleting its source"));
    }
    Ok(())
}

#[cfg(test)]
mod startup_tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    struct Directory(PathBuf);
    impl Drop for Directory {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[tokio::test]
    async fn broken_postgres_client_reports_matching_library_instructions_before_startup() {
        let directory = Directory(
            std::env::current_dir()
                .unwrap()
                .join(".work")
                .join(format!("postgres-client-{}", uuid::Uuid::new_v4())),
        );
        let bin = directory.0.join("bin");
        fs::create_dir_all(&bin).unwrap();
        for (program, script) in [
            ("postgres", "#!/bin/sh\necho 'postgres (PostgreSQL) 17.7'\n"),
            (
                "psql",
                "#!/bin/sh\necho 'psql: undefined symbol: PQchangePassword' >&2\nexit 127\n",
            ),
        ] {
            let path = bin.join(program);
            fs::write(&path, script).unwrap();
            fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
        }
        let databases = Databases::new(
            bin,
            &directory.0.join("state.sqlite"),
            "127.0.0.1".parse().unwrap(),
            "127.0.0.1".into(),
        )
        .unwrap();
        let error = tokio::time::timeout(Duration::from_secs(3), databases.version())
            .await
            .unwrap()
            .unwrap_err();
        assert!(error.message.contains("PQchangePassword"), "{error}");
        assert!(error.message.contains("LD_LIBRARY_PATH"), "{error}");
        assert!(error.message.contains("libpq"), "{error}");
        assert!(
            fs::read_dir(directory.0.join("state.rds"))
                .unwrap()
                .next()
                .is_none()
        );
    }

    #[tokio::test]
    async fn native_readiness_timeout_stops_both_postgres_and_its_admin_probe() {
        let directory = Directory(
            std::env::current_dir()
                .unwrap()
                .join(".work")
                .join(format!("postgres-startup-{}", uuid::Uuid::new_v4())),
        );
        let bin = directory.0.join("bin");
        fs::create_dir_all(&bin).unwrap();
        for program in ["postgres", "psql"] {
            let path = bin.join(program);
            fs::write(
                &path,
                format!("#!/bin/sh\necho $$ > {program}.pid\nexec sleep 60\n"),
            )
            .unwrap();
            fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
        }
        let databases = Databases::new(
            bin,
            &directory.0.join("state.sqlite"),
            "127.0.0.1".parse().unwrap(),
            "127.0.0.1".into(),
        )
        .unwrap();
        let document = json!({"Local":{"Id":uuid::Uuid::new_v4().to_string(),"Initialized":true,"Parameters":parameters::defaults("postgres16")},
            "DBInstanceStatus":"available","Endpoint":{"Port":5432}});
        let data = databases.directory(&document).unwrap().join("pgdata");
        fs::create_dir_all(&data).unwrap();
        fs::write(data.join("PG_VERSION"), b"16\n").unwrap();
        let mut children = HashMap::new();
        let result = tokio::time::timeout(
            Duration::from_secs(15),
            databases.start(&mut children, &document),
        )
        .await;
        databases.stop_children(&mut children).await;
        let error = result
            .expect("a stalled probe must not multiply readiness timeouts by 200 retries")
            .unwrap_err();
        assert!(error.message.contains("startup timed out"), "{error}");
        assert!(children.is_empty());
        for program in ["postgres", "psql"] {
            let pid = fs::read_to_string(data.join(format!("{program}.pid")))
                .unwrap()
                .trim()
                .parse()
                .unwrap();
            // Tokio may reap a cancelled probe on the next runtime poll.
            for _ in 0..100 {
                if nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), None)
                    == Err(nix::errno::Errno::ESRCH)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(
                nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), None),
                Err(nix::errno::Errno::ESRCH),
                "{program} survived the timeout"
            );
        }
    }
}
