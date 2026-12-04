//! Persistent, unprivileged k3s nodes. SSH carries configuration and log bytes;
//! Kubernetes uses a separate loopback-only QEMU Ethernet network.
use super::*;
use std::{
    fs,
    net::TcpListener,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
};
use tokio::io::AsyncWriteExt;

pub(super) struct Machines {
    root: PathBuf,
    qemu: PathBuf,
    image_tool: PathBuf,
    image: PathBuf,
    runtime: PathBuf,
    running: Mutex<BTreeMap<String, Machine>>,
}
struct Machine {
    child: tokio::process::Child,
    seed: JoinHandle<()>,
    ssh: u16,
    started: String,
    configured: Option<String>,
}
impl Drop for Machine {
    fn drop(&mut self) {
        self.seed.abort();
        let _ = self.child.start_kill();
    }
}
fn io(error: std::io::Error) -> Error {
    Error::internal(format!("EKS VM: {error}"))
}
fn private(path: &Path) -> Result<(), Error> {
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(path)
        .map_err(io)
}
fn write(path: &Path, bytes: &[u8]) -> Result<(), Error> {
    use std::io::Write;
    if fs::read(path).is_ok_and(|current| current == bytes) {
        return Ok(());
    }
    let pending = path.with_added_extension("new");
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&pending)
        .map_err(io)?;
    file.write_all(bytes).map_err(io)?;
    file.sync_all().map_err(io)?;
    fs::rename(pending, path).map_err(io)
}
fn port() -> Result<u16, Error> {
    TcpListener::bind(("127.0.0.1", 0))
        .and_then(|l| l.local_addr())
        .map(|a| a.port())
        .map_err(io)
}
async fn output(mut command: Command, limit: Duration) -> Result<Vec<u8>, Error> {
    let output = tokio::time::timeout(limit, command.kill_on_drop(true).output())
        .await
        .map_err(|_| Error::internal("EKS VM command timed out"))?
        .map_err(io)?;
    if !output.status.success() {
        return Err(Error::internal(format!(
            "EKS VM command failed: {}",
            String::from_utf8_lossy(&output.stderr)
                .chars()
                .take(2000)
                .collect::<String>()
        )));
    }
    Ok(output.stdout)
}
impl Machines {
    pub(super) fn new(
        database: &Path,
        qemu: PathBuf,
        image_tool: PathBuf,
        image: PathBuf,
        runtime: PathBuf,
    ) -> Result<Self, Error> {
        if !cfg!(all(target_os = "linux", target_arch = "x86_64")) {
            return Err(Error::unsupported("Native EKS requires Linux x86_64"));
        }
        let root = fs::canonicalize(database)
            .map_err(io)?
            .with_added_extension("eks");
        private(&root)?;
        Ok(Self {
            root,
            qemu,
            image_tool,
            image,
            runtime,
            running: Mutex::new(BTreeMap::new()),
        })
    }
    fn root(&self, name: &str) -> Result<PathBuf, Error> {
        if name.is_empty() || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-') {
            return Err(Error::internal("Invalid native EKS node name"));
        }
        Ok(self.root.join(name))
    }
    fn saved(&self, name: &str) -> Result<Value, Error> {
        let path = self.root(name)?.join("node.json");
        serde_json::from_slice(&fs::read(path).map_err(io)?).map_err(Error::from)
    }
    pub(super) fn exists(&self, name: &str) -> Result<bool, Error> {
        Ok(self
            .root(name)?
            .join("configured")
            .try_exists()
            .map_err(io)?)
    }
    pub(super) fn started(&self, name: &str) -> Result<Option<String>, Error> {
        let mut running = self
            .running
            .lock()
            .map_err(|_| Error::internal("EKS VM lock poisoned"))?;
        if let Some(machine) = running.get_mut(name) {
            if machine.child.try_wait().map_err(io)?.is_none() {
                return Ok(Some(machine.started.clone()));
            }
        }
        running.remove(name);
        Ok(None)
    }
    pub(super) fn ssh(&self, name: &str, script: &str) -> Result<Command, Error> {
        let running = self
            .running
            .lock()
            .map_err(|_| Error::internal("EKS VM lock poisoned"))?;
        let machine = running
            .get(name)
            .ok_or_else(|| Error::internal("EKS VM is not running"))?;
        let root = self.root(name)?;
        let mut command = Command::new("ssh");
        command
            .arg("-T")
            .arg("-i")
            .arg(root.join("key"))
            .args([
                "-p",
                &machine.ssh.to_string(),
                "-o",
                "BatchMode=yes",
                "-o",
                "ConnectTimeout=2",
                "-o",
                "ConnectionAttempts=1",
                "-o",
                "StrictHostKeyChecking=accept-new",
                "-o",
                "LogLevel=ERROR",
                "-o",
                "IdentitiesOnly=yes",
                "-o",
                "ServerAliveInterval=5",
                "-o",
                "ServerAliveCountMax=2",
            ])
            .arg("-o")
            .arg(format!(
                "UserKnownHostsFile={}",
                root.join("known_hosts").display()
            ))
            .arg("root@127.0.0.1")
            .arg(script);
        Ok(command)
    }
    pub(super) async fn read(&self, name: &str, script: &str) -> Result<Vec<u8>, Error> {
        output(self.ssh(name, script)?, Duration::from_secs(30)).await
    }
    async fn upload(&self, name: &str, source: &Path, destination: &str) -> Result<(), Error> {
        let file = fs::File::open(source).map_err(io)?;
        let mut command = self.ssh(
            name,
            &format!("cat > {destination}.new && mv {destination}.new {destination}"),
        )?;
        command.stdin(Stdio::from(file));
        output(command, Duration::from_secs(180)).await?;
        Ok(())
    }
    async fn files(&self, name: &str, files: &[(&str, Vec<u8>, u32)]) -> Result<(), Error> {
        let mut archive = tar::Builder::new(Vec::new());
        for (path, bytes, mode) in files {
            let mut header = tar::Header::new_gnu();
            header.set_size(bytes.len() as u64);
            header.set_mode(*mode);
            header.set_cksum();
            archive
                .append_data(&mut header, path, bytes.as_slice())
                .map_err(io)?;
        }
        let bytes = archive.into_inner().map_err(io)?;
        let mut command = self.ssh(name, "tar -xf - -C /")?;
        command
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        tokio::time::timeout(Duration::from_secs(30), async {
            let mut child = command.spawn().map_err(io)?;
            let mut stdin = child.stdin.take().expect("stdin");
            stdin.write_all(&bytes).await.map_err(io)?;
            drop(stdin);
            let result = child.wait_with_output().await.map_err(io)?;
            if !result.status.success() {
                return Err(Error::internal("Cannot install native EKS configuration"));
            }
            Ok(())
        })
        .await
        .map_err(|_| Error::internal("Native EKS configuration copy timed out"))?
    }
    // The runtime tick lock serializes EKS reconciliation. Persist identity and transport
    // before boot so retries never create an empty replacement for an existing node.
    pub(super) async fn ensure(
        &self,
        name: &str,
        cluster: &str,
        create: bool,
        api: Option<&str>,
        config: &Value,
        extra: &[(&str, Value)],
        run: bool,
    ) -> Result<bool, Error> {
        let root = self.root(name)?;
        private(&root)?;
        let node_file = root.join("node.json");
        let saved = if node_file.exists() {
            self.saved(name)?
        } else {
            if !create || root.join("booted").exists() {
                return Err(Error::internal(
                    "EKS VM identity is missing; refusing to replace node data",
                ));
            }
            let mut used = std::collections::BTreeSet::new();
            let mut network = None;
            for entry in fs::read_dir(&self.root).map_err(io)? {
                let entry = entry.map_err(io)?;
                let path = entry.path().join("node.json");
                if path.is_file() {
                    let value: Value = serde_json::from_slice(&fs::read(path).map_err(io)?)?;
                    if value["cluster"] == cluster {
                        used.insert(value["slot"].as_u64().unwrap_or(0));
                        network = Some(value["network"].clone());
                    }
                }
            }
            let slot = if api.is_some() {
                1
            } else {
                (2..65535)
                    .find(|v| !used.contains(v))
                    .ok_or_else(|| Error::internal("EKS transport addresses exhausted"))?
            };
            let digest = Sha256::digest(cluster.as_bytes());
            let network=network.unwrap_or_else(||json!({"group":format!("239.{}.{}.{}",digest[0],digest[1],digest[2]),"port":u16::from_be_bytes([digest[3],digest[4]]).max(1024)}));
            let saved = json!({"cluster":cluster,"slot":slot,"network":network});
            write(&node_file, saved.to_string().as_bytes())?;
            saved
        };
        if saved["cluster"] != cluster {
            return Err(Error::internal("EKS VM belongs to another cluster"));
        }
        write(
            &root.join("boot.json"),
            json!({"cluster":cluster,"api":api,"config":config,"extra":extra})
                .to_string()
                .as_bytes(),
        )?;
        let disk = root.join("disk.qcow2");
        if !disk.exists() {
            if !create || root.join("booted").exists() {
                return Err(Error::internal(
                    "EKS VM disk is missing; refusing to replace node data",
                ));
            }
            let image = fs::canonicalize(&self.image).map_err(io)?;
            let mut command = Command::new(&self.image_tool);
            let pending = root.join("disk.new.qcow2");
            command
                .args(["create", "-f", "qcow2", "-F", "qcow2", "-b"])
                .arg(image)
                .arg(&pending)
                .arg("12G");
            output(command, Duration::from_secs(30)).await?;
            fs::rename(pending, &disk).map_err(io)?;
        }
        let key = root.join("key");
        if !key.exists() {
            if root.join("booted").exists() {
                return Err(Error::internal(
                    "EKS SSH key is missing; refusing to replace node identity",
                ));
            }
            let mut command = Command::new("ssh-keygen");
            command
                .args(["-q", "-t", "ed25519", "-N", "", "-f"])
                .arg(&key);
            output(command, Duration::from_secs(10)).await?;
        }
        let slot = saved["slot"]
            .as_u64()
            .ok_or_else(|| Error::internal("Invalid EKS transport slot"))?;
        let address = format!("198.18.{}.{}/16", slot / 256, slot % 256);
        let mac = format!("52:54:00:bb:{:02x}:{:02x}", slot / 256, slot % 256);
        if self.started(name)?.is_none() {
            let public_key = fs::read_to_string(root.join("key.pub")).map_err(io)?;
            let token = uuid::Uuid::new_v4().simple().to_string();
            let meta = json!({"instance-id":name,"local-hostname":config["node-name"]}).to_string();
            let user = format!(
                "#cloud-config\n{}",
                json!({"disable_root":false,"ssh_pwauth":false,"users":[{"name":"root","ssh_authorized_keys":[public_key.trim()]}]})
            );
            let router = axum::Router::new()
                .route(
                    &format!("/{token}/meta-data"),
                    axum::routing::get(move || {
                        let body = meta.clone();
                        async move { body }
                    }),
                )
                .route(
                    &format!("/{token}/user-data"),
                    axum::routing::get(move || {
                        let body = user.clone();
                        async move { body }
                    }),
                )
                .route(
                    &format!("/{token}/vendor-data"),
                    axum::routing::get(|| async { "{}" }),
                );
            let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
                .await
                .map_err(io)?;
            let seed_port = listener.local_addr().map_err(io)?.port();
            let ssh = port()?;
            let mut command = Command::new(&self.qemu);
            let kvm = fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open("/dev/kvm")
                .is_ok();
            command
                .args([
                    "-accel",
                    if kvm { "kvm" } else { "tcg,thread=multi" },
                    "-machine",
                    "q35",
                    "-cpu",
                    if kvm { "host" } else { "max" },
                    "-m",
                    if api.is_some() { "2048" } else { "1024" },
                    "-smp",
                    "2",
                    "-nodefaults",
                    // Reconcile a guest reboot through a new process: k3s is
                    // disabled at boot, and configuration is cached per process.
                    "-no-reboot",
                    "-display",
                    "none",
                    "-monitor",
                    "none",
                    "-serial",
                    "stdio",
                ])
                .arg("-drive")
                .arg(format!(
                    "file={},format=qcow2,if=virtio",
                    disk.display().to_string().replace(',', ",,")
                ))
                .arg("-smbios")
                .arg(format!(
                    "type=1,serial=ds=nocloud-net;s=http://10.0.2.2:{seed_port}/{token}/"
                ));
            let mut management = format!("user,id=management,hostfwd=tcp:127.0.0.1:{ssh}-:22");
            if let Some(api) = api {
                let api: std::net::SocketAddr = api
                    .parse()
                    .map_err(|_| Error::internal("Invalid EKS API address"))?;
                management.push_str(&format!(",hostfwd=tcp:{}:{}-:6443", api.ip(), api.port()));
            }
            command
                .args([
                    "-netdev",
                    &management,
                    "-device",
                    "virtio-net-pci,netdev=management,romfile=",
                ])
                .arg("-netdev")
                .arg(format!(
                    "socket,id=cluster,mcast={}:{},localaddr=127.0.0.1",
                    required(&saved["network"], "group")?,
                    saved["network"]["port"]
                ))
                .arg("-device")
                .arg(format!("virtio-net-pci,netdev=cluster,mac={mac},romfile="));
            let log = fs::OpenOptions::new()
                .create(true)
                .append(true)
                .mode(0o600)
                .open(root.join("console.log"))
                .map_err(io)?;
            command
                .stdin(Stdio::null())
                .stdout(Stdio::from(log.try_clone().map_err(io)?))
                .stderr(Stdio::from(log))
                .kill_on_drop(true);
            #[cfg(target_os = "linux")]
            let parent = nix::unistd::getpid();
            #[cfg(target_os = "linux")]
            unsafe {
                command.pre_exec(move || {
                    nix::sys::prctl::set_pdeathsig(nix::sys::signal::Signal::SIGKILL)
                        .map_err(std::io::Error::from)?;
                    if nix::unistd::getppid() != parent {
                        return Err(std::io::Error::other("EKS parent exited"));
                    }
                    Ok(())
                });
            }
            let child = command.spawn().map_err(io)?;
            let seed = tokio::spawn(async move {
                let _ = axum::serve(listener, router).await;
            });
            self.running
                .lock()
                .map_err(|_| Error::internal("EKS VM lock poisoned"))?
                .insert(
                    name.to_owned(),
                    Machine {
                        child,
                        seed,
                        ssh,
                        started: chrono::Utc::now().to_rfc3339(),
                        configured: None,
                    },
                );
            write(&root.join("booted"), b"")?;
        }
        if !run {
            return Ok(self.read(name, "true").await.is_ok());
        }
        let mut config = config.clone();
        config["node-ip"] = json!(address.trim_end_matches("/16"));
        config["flannel-iface"] = json!("cluster0");
        // Managed labels and taints are patched through Kubernetes. Keep them
        // in the saved boot configuration without restarting a running worker.
        let mut startup = config.clone();
        if api.is_none() {
            let startup = startup.as_object_mut().expect("k3s configuration");
            startup.remove("node-label");
            startup.remove("node-taint");
        }
        let revision = format!(
            "{:x}",
            Sha256::digest(format!("{startup}{extra:?}").as_bytes())
        );
        if self
            .running
            .lock()
            .map_err(|_| Error::internal("EKS VM lock poisoned"))?
            .get(name)
            .and_then(|v| v.configured.as_ref())
            == Some(&revision)
        {
            return Ok(true);
        }
        if self.read(name, "true").await.is_err() {
            return Ok(false);
        }
        // The owner can die immediately after a successful Kubernetes request.
        // Containerd may persist image metadata before its extracted file data;
        // synchronous guest writes keep those files intact on abrupt VM power loss.
        self.read(name, "mount -o remount,sync /").await?;
        self.read(
            name,
            "mkdir -p /etc/rancher/k3s /var/lib/rancher/k3s/agent/images",
        )
        .await?;
        if self
            .read(name, "test -f /var/lib/rancher/k3s/aws-emulated-runtime-v1")
            .await
            .is_err()
        {
            self.upload(name, &self.runtime.join("k3s"), "/usr/local/bin/k3s")
                .await?;
            self.upload(
                name,
                &self.runtime.join("k3s-airgap-images-amd64.tar.zst"),
                "/var/lib/rancher/k3s/agent/images/k3s-airgap-images-amd64.tar.zst",
            )
            .await?;
            self.read(
                name,
                "chmod 755 /usr/local/bin/k3s; touch /var/lib/rancher/k3s/aws-emulated-runtime-v1",
            )
            .await?;
        }
        let network = format!(
            "#!/bin/sh\nset -eu\nfor p in /sys/class/net/*; do\n if [ \"$(cat \"$p/address\")\" = {mac} ]; then\n  n=${{p##*/}}\n  if [ \"$n\" != cluster0 ]; then ip link set \"$n\" down; ip link set \"$n\" name cluster0; fi\n  ip link set cluster0 up\n  ip addr replace {address} dev cluster0\n fi\ndone\n"
        );
        let unit = format!(
            "[Unit]\nAfter=network-online.target\nWants=network-online.target\n[Service]\nType=notify\nExecStartPre=/usr/local/sbin/aws-emulated-network\nExecStart=/usr/local/bin/k3s {}\nRestart=always\nRestartSec=5\nKillMode=control-group\nTimeoutStartSec=600\nTimeoutStopSec=30\nDelegate=yes\nLimitNOFILE=1048576\nTasksMax=infinity\nStandardOutput=append:/var/log/aws-emulated-k3s.log\nStandardError=inherit\n[Install]\nWantedBy=multi-user.target\n",
            if api.is_some() { "server" } else { "agent" }
        );
        let mut files = vec![
            (
                "etc/rancher/k3s/config.yaml",
                config.to_string().into_bytes(),
                0o600,
            ),
            ("etc/systemd/system/k3s.service", unit.into_bytes(), 0o644),
            (
                "usr/local/sbin/aws-emulated-network",
                network.into_bytes(),
                0o755,
            ),
        ];
        for (path, value) in extra {
            files.push((*path, value.to_string().into_bytes(), 0o600));
        }
        self.files(name, &files).await?;
        write(&root.join("configured"), b"")?;
        self.read(name,"systemctl daemon-reload && systemctl disable k3s >/dev/null 2>&1 && systemctl restart --no-block k3s").await?;
        if let Some(machine) = self
            .running
            .lock()
            .map_err(|_| Error::internal("EKS VM lock poisoned"))?
            .get_mut(name)
        {
            machine.configured = Some(revision);
        }
        Ok(true)
    }
    pub(super) fn audit(&self, name: &str) -> Result<bool, Error> {
        let boot: Value =
            serde_json::from_slice(&fs::read(self.root(name)?.join("boot.json")).map_err(io)?)?;
        Ok(boot["config"]["kube-apiserver-arg"]
            .as_array()
            .is_some_and(|args| args.iter().any(|v| v == "audit-log-path=-")))
    }
    pub(super) fn console(&self, name: &str) -> Result<Vec<u8>, Error> {
        use std::io::{Read, Seek, SeekFrom};
        let path = self.root(name)?.join("console.log");
        if !path.exists() {
            return Ok(Vec::new());
        }
        let mut file = fs::File::open(path).map_err(io)?;
        let len = file.metadata().map_err(io)?.len();
        file.seek(SeekFrom::Start(len.saturating_sub(65536)))
            .map_err(io)?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes).map_err(io)?;
        Ok(bytes)
    }
    pub(super) async fn recover(&self, name: &str) -> Result<bool, Error> {
        let boot: Value =
            serde_json::from_slice(&fs::read(self.root(name)?.join("boot.json")).map_err(io)?)?;
        let extra = boot["extra"]
            .as_array()
            .ok_or_else(|| Error::internal("Invalid EKS saved configuration"))?
            .iter()
            .map(|v| {
                Ok((
                    v[0].as_str()
                        .ok_or_else(|| Error::internal("Invalid EKS config path"))?,
                    v[1].clone(),
                ))
            })
            .collect::<Result<Vec<_>, Error>>()?;
        self.ensure(
            name,
            required(&boot, "cluster")?,
            false,
            boot["api"].as_str(),
            &boot["config"],
            &extra,
            false,
        )
        .await
    }
    pub(super) async fn stop_service(&self, name: &str) -> Result<(), Error> {
        output(
            self.ssh(name, "systemctl stop k3s")?,
            Duration::from_secs(60),
        )
        .await?;
        if let Some(machine) = self
            .running
            .lock()
            .map_err(|_| Error::internal("EKS VM lock poisoned"))?
            .get_mut(name)
        {
            machine.configured = None;
        }
        Ok(())
    }
    pub(super) async fn stop(&self, name: &str) -> Result<(), Error> {
        let machine = self
            .running
            .lock()
            .map_err(|_| Error::internal("EKS VM lock poisoned"))?
            .remove(name);
        if let Some(mut machine) = machine {
            machine.child.kill().await.map_err(io)?;
        }
        Ok(())
    }
    pub(super) async fn remove(&self, name: &str) -> Result<(), Error> {
        self.stop(name).await?;
        let path = self.root(name)?;
        if path.exists() {
            fs::remove_dir_all(path).map_err(io)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    struct Workspace(PathBuf);
    impl Drop for Workspace {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    #[tokio::test]
    async fn never_replaces_a_missing_disk_or_identity_after_a_boot() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join(".work")
            .join(format!("eks-vm-safety-{}", uuid::Uuid::new_v4()));
        private(&root).unwrap();
        let _workspace = Workspace(root.clone());
        let database = root.join("state.sqlite");
        fs::write(&database, b"").unwrap();
        let machines = Machines::new(
            &database,
            "/nonexistent/qemu".into(),
            "/nonexistent/qemu-img".into(),
            "/nonexistent/image".into(),
            "/nonexistent/runtime".into(),
        )
        .unwrap();
        let node = machines.root("node").unwrap();
        private(&node).unwrap();
        write(&node.join("booted"), b"").unwrap();
        let error = machines
            .ensure("node", "cluster", true, None, &json!({}), &[], true)
            .await
            .unwrap_err();
        assert!(error.message.contains("identity is missing"));
        write(
            &node.join("node.json"),
            br#"{"cluster":"cluster","slot":2,"network":{}}"#,
        )
        .unwrap();
        let error = machines
            .ensure("node", "cluster", true, None, &json!({}), &[], true)
            .await
            .unwrap_err();
        assert!(error.message.contains("disk is missing"));
        assert!(!node.join("disk.qcow2").exists());
        let error = machines
            .ensure("node", "foreign", false, None, &json!({}), &[], true)
            .await
            .unwrap_err();
        assert!(error.message.contains("another cluster"));
        assert!(machines.root("../foreign").is_err());
    }
}
