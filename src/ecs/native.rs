//! One persistent, unprivileged Podman VM per ECS database. The VM survives owner
//! restarts, like a container daemon; deleting its last task shuts it down.
use super::*;
use std::{
    fs,
    net::TcpListener,
    os::fd::AsRawFd,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::{
    process::{Child, Command},
    sync::Mutex,
    task::JoinHandle,
};

mod resources;
pub(super) mod trust;

pub(super) const DNS_IMAGE: &str = "aws-emulated-ecs-dns-native:1";

pub(super) struct Native {
    root: PathBuf,
    qemu: PathBuf,
    image_tool: PathBuf,
    image: PathBuf,
    identity: String,
    ssh: u16,
    seed: u16,
    state: Mutex<State>,
}
#[derive(Default)]
struct State {
    seed_listener: Option<TcpListener>,
    ssh_listener: Option<TcpListener>,
    seed: Option<JoinHandle<()>>,
    install: Option<Child>,
    dns_install: Option<Child>,
    ready: Option<u32>,
    stopping: bool,
    forwarded: BTreeSet<String>,
    credentials: Option<String>,
    registry: Option<String>,
    resources: resources::Routes,
    engine: Option<JoinHandle<()>>,
    engine_directory: Option<fs::File>,
    engine_until: Option<std::time::Instant>,
    engine_clients: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}
impl Drop for State {
    fn drop(&mut self) {
        if let Some(seed) = &self.seed {
            seed.abort();
        }
        if let Some(engine) = &self.engine {
            engine.abort();
        }
    }
}
struct EngineClient(std::sync::Arc<std::sync::atomic::AtomicUsize>);
impl Drop for EngineClient {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

fn io(error: std::io::Error) -> Error {
    Error::internal(format!("ECS VM: {error}"))
}
fn write(path: &Path, bytes: &[u8]) -> Result<(), Error> {
    use std::io::Write;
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
async fn output(mut command: Command) -> Result<Vec<u8>, Error> {
    let result = tokio::time::timeout(Duration::from_secs(30), command.kill_on_drop(true).output())
        .await
        .map_err(|_| Error::internal("ECS VM command timed out"))?
        .map_err(io)?;
    if !result.status.success() {
        return Err(Error::internal(format!(
            "ECS VM command failed: {}",
            String::from_utf8_lossy(&result.stderr)
                .chars()
                .take(2000)
                .collect::<String>()
        )));
    }
    Ok(result.stdout)
}
impl Native {
    pub(super) fn new(
        database: &Path,
        qemu: PathBuf,
        image_tool: PathBuf,
        image: PathBuf,
        recorded: bool,
    ) -> Result<Self, Error> {
        if !cfg!(all(target_os = "linux", target_arch = "x86_64")) {
            return Err(Error::unsupported("Native ECS requires Linux x86_64"));
        }
        let executable_file = |path: &Path| path.metadata().is_ok_and(|metadata| {
            metadata.is_file() && metadata.permissions().mode() & 0o111 != 0
        });
        for executable in [qemu.as_path(), image_tool.as_path(), Path::new("ssh"), Path::new("ssh-keygen")] {
            let available = if executable.components().count() > 1 {
                executable_file(executable)
            } else {
                std::env::var_os("PATH").is_some_and(|path| std::env::split_paths(&path).any(|directory| executable_file(&directory.join(executable))))
            };
            if !available {
                return Err(Error::internal(format!("Missing or non-executable native ECS dependency {}. Install QEMU and OpenSSH manually (Ubuntu: sudo apt-get install qemu-system-x86 qemu-utils openssh-client), or supply executable --qemu and --qemu-img paths.", executable.display())));
            }
        }
        if !image.is_file() {
            return Err(Error::internal(format!("Missing ECS cloud image {}. Run scripts/install-ec2-runtime.py manually from the aws-emulated checkout and set AWS_MOCK_ECS_IMAGE (or supply --ecs-image).", image.display())));
        }
        let root = fs::canonicalize(database)
            .map_err(io)?
            .with_added_extension("ecs");
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&root)
            .map_err(io)?;
        let mut state = State::default();
        let path = root.join("runtime.json");
        let saved: Value = if path.exists() {
            serde_json::from_slice(&fs::read(&path).map_err(io)?)?
        } else {
            if recorded || root.join("disk.qcow2").exists() {
                return Err(Error::internal(
                    "ECS runtime identity is missing; refusing to replace existing data",
                ));
            }
            let ssh = TcpListener::bind(("127.0.0.1", 0)).map_err(io)?;
            let seed = TcpListener::bind(("127.0.0.1", 0)).map_err(io)?;
            let saved = json!({"identity":format!("aws-emulated-ecs-{}",uuid::Uuid::new_v4().simple()),"ssh":ssh.local_addr().map_err(io)?.port(),"seed":seed.local_addr().map_err(io)?.port()});
            write(&path, saved.to_string().as_bytes())?;
            state.ssh_listener = Some(ssh);
            state.seed_listener = Some(seed);
            saved
        };
        let port = |key: &str| {
            saved[key]
                .as_u64()
                .and_then(|v| u16::try_from(v).ok())
                .filter(|v| *v > 0)
                .ok_or_else(|| Error::internal("Invalid ECS runtime port"))
        };
        let identity = required(&saved, "identity")?.to_owned();
        if !identity.starts_with("aws-emulated-ecs-")
            || !identity
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        {
            return Err(Error::internal("Invalid ECS runtime identity"));
        }
        let mut native = Self {
            root,
            qemu,
            image_tool,
            image,
            identity,
            ssh: port("ssh")?,
            seed: port("seed")?,
            state: Mutex::new(state),
        };
        if native.state.get_mut().seed_listener.is_none() {
            native.state.get_mut().seed_listener =
                Some(TcpListener::bind(("127.0.0.1", native.seed)).map_err(io)?);
        }
        if native.pid()?.is_none() && native.state.get_mut().ssh_listener.is_none() {
            native.state.get_mut().ssh_listener =
                Some(TcpListener::bind(("127.0.0.1", native.ssh)).map_err(io)?);
        }
        Ok(native)
    }
    pub(super) fn engine(&self) -> crate::docker::Engine {
        crate::docker::Engine::Podman {
            root: self.root.clone(),
            port: self.ssh,
        }
    }
    // Match both the private instance token and exact disk path, never a reused PID.
    fn pid(&self) -> Result<Option<u32>, Error> {
        let disk = format!(
            "file={},format=qcow2,if=virtio",
            self.root
                .join("disk.qcow2")
                .display()
                .to_string()
                .replace(',', ",,")
        );
        for entry in fs::read_dir("/proc").map_err(io)? {
            let entry = entry.map_err(io)?;
            let Some(pid) = entry
                .file_name()
                .to_str()
                .and_then(|v| v.parse::<u32>().ok())
            else {
                continue;
            };
            let Ok(bytes) = fs::read(entry.path().join("cmdline")) else {
                continue;
            };
            let args = bytes.split(|b| *b == 0).collect::<Vec<_>>();
            if args
                .windows(2)
                .any(|v| v[0] == b"-name" && v[1] == self.identity.as_bytes())
                && args
                    .windows(2)
                    .any(|v| v[0] == b"-drive" && v[1] == disk.as_bytes())
            {
                return Ok(Some(pid));
            }
        }
        Ok(None)
    }
    pub(super) async fn ensure(&self) -> Result<bool, Error> {
        let mut state = self.state.lock().await;
        if self.root.join("stopping").exists() {
            if self.pid()?.is_some() {
                self.monitor("system_powerdown", None).await?;
                return Ok(false);
            }
            fs::remove_file(self.root.join("stopping")).map_err(io)?;
            state.stopping = false;
        }
        if let Some(pid) = self.pid()? {
            if state.stopping {
                return Ok(false);
            }
            if state.ready == Some(pid) {
                return Ok(true);
            }
        } else {
            state.ready = None;
            state.stopping = false;
            state.forwarded.clear();
            state.credentials = None;
            state.registry = None;
            state.resources = resources::Routes::default();
            if state.ssh_listener.is_none() {
                state.ssh_listener = Some(TcpListener::bind(("127.0.0.1", self.ssh)).map_err(io)?);
            }
            if let Some(mut install) = state.install.take() {
                let _ = install.kill().await;
            }
            if let Some(mut install) = state.dns_install.take() {
                let _ = install.kill().await;
            }
            let disk = self.root.join("disk.qcow2");
            if !disk.exists() {
                if self.root.join("booted").exists() {
                    return Err(Error::internal(
                        "ECS VM disk is missing; refusing to replace task data",
                    ));
                }
                let pending = self.root.join("disk.new.qcow2");
                let mut command = Command::new(&self.image_tool);
                command
                    .args(["create", "-q", "-f", "qcow2", "-F", "qcow2", "-b"])
                    .arg(fs::canonicalize(&self.image).map_err(io)?)
                    .arg(&pending)
                    .arg("16G");
                output(command).await?;
                fs::rename(pending, &disk).map_err(io)?;
            }
            if !self.root.join("key").exists() {
                if self.root.join("booted").exists() {
                    return Err(Error::internal(
                        "ECS SSH key is missing; refusing to replace runtime identity",
                    ));
                }
                let mut command = Command::new("ssh-keygen");
                command
                    .args(["-q", "-t", "ed25519", "-N", "", "-f"])
                    .arg(self.root.join("key"));
                output(command).await?;
            }
        }
        if state.seed.as_ref().is_none_or(JoinHandle::is_finished) {
            let public_key = fs::read_to_string(self.root.join("key.pub")).map_err(io)?;
            let meta = json!({"instance-id":self.identity,"local-hostname":"aws-emulated-ecs"})
                .to_string();
            let user = format!(
                "#cloud-config\n{}",
                json!({"disable_root":false,"ssh_pwauth":false,"users":[{"name":"root","ssh_authorized_keys":[public_key.trim()]}]})
            );
            let router = axum::Router::new()
                .route(
                    &format!("/{}/meta-data", self.identity),
                    axum::routing::get(move || {
                        let value = meta.clone();
                        async move { value }
                    }),
                )
                .route(
                    &format!("/{}/user-data", self.identity),
                    axum::routing::get(move || {
                        let value = user.clone();
                        async move { value }
                    }),
                )
                .route(
                    &format!("/{}/vendor-data", self.identity),
                    axum::routing::get(|| async { "{}" }),
                );
            let listener = if let Some(listener) = state.seed_listener.take() {
                listener.set_nonblocking(true).map_err(io)?;
                tokio::net::TcpListener::from_std(listener).map_err(io)?
            } else {
                tokio::net::TcpListener::bind(("127.0.0.1", self.seed))
                    .await
                    .map_err(io)?
            };
            state.seed = Some(tokio::spawn(async move {
                let _ = axum::serve(listener, router).await;
            }));
        }
        if self.pid()?.is_none() {
            let kvm = fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open("/dev/kvm")
                .is_ok();
            let directory = fs::File::open(&self.root).map_err(io)?;
            let control = format!(
                "/proc/{}/fd/{}/qmp.sock",
                std::process::id(),
                directory.as_raw_fd()
            );
            let mut command = Command::new(&self.qemu);
            command
                .args([
                    "-accel",
                    if kvm { "kvm" } else { "tcg,thread=multi" },
                    "-machine",
                    "q35",
                    "-cpu",
                    if kvm { "host" } else { "max" },
                    "-m",
                    "2048",
                    "-smp",
                    "2",
                    "-nodefaults",
                    "-no-reboot",
                    "-display",
                    "none",
                    "-monitor",
                    "none",
                    "-daemonize",
                    "-name",
                    &self.identity,
                ])
                .arg("-drive")
                .arg(format!(
                    "file={},format=qcow2,if=virtio",
                    self.root
                        .join("disk.qcow2")
                        .display()
                        .to_string()
                        .replace(',', ",,")
                ))
                .arg("-serial")
                .arg(format!("file:{}", self.root.join("console.log").display()))
                .arg("-qmp")
                .arg(format!("unix:{control},server=on,wait=off"))
                .arg("-smbios")
                .arg(format!(
                    "type=1,serial=ds=nocloud-net;s=http://10.0.2.2:{}/{}/",
                    self.seed, self.identity
                ))
                .arg("-netdev")
                .arg(format!(
                    "user,id=management,hostfwd=tcp:127.0.0.1:{}-:22",
                    self.ssh
                ))
                .args(["-device", "virtio-net-pci,netdev=management,romfile="]);
            write(&self.root.join("booted"), b"")?;
            // Keep the lazy runtime's chosen SSH port reserved until QEMU takes it.
            drop(state.ssh_listener.take());
            output(command).await?;
        }
        if let Some(install) = &mut state.install {
            match install.try_wait().map_err(io)? {
                None => return Ok(false),
                Some(status) => {
                    state.install = None;
                    if !status.success() {
                        return Err(Error::internal(format!(
                            "ECS runtime installation failed; inspect {}",
                            self.root.join("install.log").display()
                        )));
                    }
                    // Existing channels keep running; new channels must use the
                    // reloaded guest's session capacity instead of the old master.
                    let _ = Command::new("ssh").current_dir(&self.root)
                        .args(["-S", "./control", "-O", "stop", "root@127.0.0.1"])
                        .output().await;
                }
            }
        }
        let mut check = crate::docker::ssh(&self.root, self.ssh);
        check.arg("test -f /var/lib/aws-emulated-ecs-ready && test -f /etc/systemd/system/podman.service.d/aws-emulated.conf && test -f /etc/ssh/sshd_config.d/00-aws-emulated.conf && test -S /run/podman/podman.sock");
        if output(check).await.is_ok() {
            state.ready = self.pid()?;
            return Ok(state.ready.is_some());
        }
        let mut connected = crate::docker::ssh(&self.root, self.ssh);
        connected.arg("true");
        if output(connected).await.is_err() {
            return Ok(false);
        }
        let mut install = crate::docker::ssh(&self.root, self.ssh);
        // Only the isolated guest is modified. Repeated bootstrap is idempotent.
        install.arg(r#"set -eu
export DEBIAN_FRONTEND=noninteractive
exec 9>/run/aws-emulated-ecs-install.lock
flock -w 300 9
if ! test -f /var/lib/aws-emulated-ecs-ready; then
    dpkg --configure -a || apt-get -y -f install
    apt-get -o Acquire::Retries=2 -o Acquire::http::Timeout=30 update
    apt-get -o Acquire::Retries=2 -o Acquire::http::Timeout=30 install -y --no-install-recommends podman socat iproute2
fi
mkdir -p /etc/containers/registries.conf.d
printf '%s\n' 'unqualified-search-registries = ["docker.io"]' 'short-name-mode = "permissive"' > /etc/containers/registries.conf.d/99-aws-emulated.conf
# Resource sockets and Engine requests share one SSH connection. The default
# ten-session ceiling forces busy stacks into repeated authentication handshakes.
mkdir -p /etc/ssh/sshd_config.d
printf '%s\n' 'MaxSessions 1024' > /etc/ssh/sshd_config.d/00-aws-emulated.conf
sshd -t
systemctl reload ssh
# Keep polling and log requests on a live API instead of racing its idle shutdown.
mkdir -p /etc/systemd/system/podman.service.d
printf '%s\n' '[Service]' 'ExecStart=' 'ExecStart=/usr/bin/podman system service --time=0' > /etc/systemd/system/podman.service.d/aws-emulated.conf
systemctl daemon-reload
systemctl enable --now podman.socket
systemctl restart podman.service
touch /var/lib/aws-emulated-ecs-ready
sync"#);
        let log = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .mode(0o600)
            .open(self.root.join("install.log"))
            .map_err(io)?;
        state.install = Some(
            install
                .stdin(Stdio::null())
                .stdout(Stdio::from(log.try_clone().map_err(io)?))
                .stderr(Stdio::from(log))
                .kill_on_drop(true)
                .spawn()
                .map_err(io)?,
        );
        Ok(false)
    }
    pub(super) fn forward(&self, namespace: &str, port: u16) -> Command {
        let mut command = crate::docker::ssh(&self.root, self.ssh);
        command.arg(format!(
            "exec nsenter --net='{}' socat -t 60 STDIO TCP:127.0.0.1:{port},connect-timeout=10",
            namespace.replace('\'', "'\"'\"'")
        ));
        command
    }
    pub(super) async fn dns_image(&self) -> Result<bool, Error> {
        let mut state = self.state.lock().await;
        if let Some(install) = &mut state.dns_install {
            match install.try_wait().map_err(io)? {
                None => return Ok(false),
                Some(status) => {
                    state.dns_install = None;
                    if !status.success() {
                        return Err(Error::internal(format!(
                            "ECS DNS runtime installation failed; inspect {}",
                            self.root.join("dns-install.log").display()
                        )));
                    }
                }
            }
        }
        let mut inspect = crate::docker::ssh(&self.root, self.ssh);
        inspect.arg(format!("podman image exists {DNS_IMAGE}"));
        if output(inspect).await.is_ok() {
            return Ok(true);
        }
        let dockerfile = include_str!("../../runtime/ecs-dns/Dockerfile")
            .replace("--server=127.0.0.11", "--server=10.0.2.3");
        let mut install = crate::docker::ssh(&self.root, self.ssh);
        // The guest lock also covers a build surviving an abrupt owner exit.
        install.arg(format!(
            r#"set -eu
exec 9>/run/aws-emulated-ecs-dns.lock
flock -w 300 9
if ! podman image exists {DNS_IMAGE}; then
podman build --network=host --tag {DNS_IMAGE} --file - <<'AWS_EMULATED_DNS_IMAGE'
{dockerfile}AWS_EMULATED_DNS_IMAGE
fi
sync"#
        ));
        let log = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .mode(0o600)
            .open(self.root.join("dns-install.log"))
            .map_err(io)?;
        state.dns_install = Some(
            install
                .stdin(Stdio::null())
                .stdout(Stdio::from(log.try_clone().map_err(io)?))
                .stderr(Stdio::from(log))
                .kill_on_drop(true)
                .spawn()
                .map_err(io)?,
        );
        Ok(false)
    }
    /// Keep AWS's container credential address reachable from every task network,
    /// including host mode, without giving application containers network privileges.
    pub(super) async fn credentials(&self, endpoint: &str) -> Result<(), Error> {
        let endpoint = url::Url::parse(endpoint).map_err(|_| invalid("Invalid ECS endpoint"))?;
        // The emulator API accepts HTTP alongside HTTPS on the same socket.
        // ECS metadata itself remains HTTP, including with an HTTPS API origin.
        if !matches!(endpoint.scheme(), "http" | "https") {
            return Err(Error::unsupported(
                "Native ECS credential routing requires an HTTP(S) emulator endpoint",
            ));
        }
        let ip = endpoint
            .host_str()
            .and_then(|v| v.parse::<std::net::Ipv4Addr>().ok())
            .ok_or_else(|| {
                Error::unsupported("Native ECS credential routing requires an IPv4 endpoint")
            })?;
        let target = format!(
            "{ip}:{}",
            endpoint
                .port_or_known_default()
                .ok_or_else(|| invalid("Invalid ECS endpoint port"))?
        );
        let mut state = self.state.lock().await;
        if state.credentials.as_ref() == Some(&target) {
            return Ok(());
        }
        let mut command = crate::docker::ssh(&self.root, self.ssh);
        // The chain belongs to this dedicated VM. Replace its destination atomically;
        // the ordinary ECS token and STS checks still authorize every credential read.
        command.arg(format!(r#"set -eu
iptables -w -t nat -N AWS_EMULATED_ECS 2>/dev/null || iptables -w -t nat -S AWS_EMULATED_ECS >/dev/null
if ! iptables -w -t nat -C AWS_EMULATED_ECS -p tcp -j DNAT --to-destination {target} 2>/dev/null; then
iptables-restore --wait --noflush <<'RULES'
*nat
-F AWS_EMULATED_ECS
-A AWS_EMULATED_ECS -p tcp -j DNAT --to-destination {target}
COMMIT
RULES
fi
for chain in PREROUTING OUTPUT; do
    iptables -w -t nat -C "$chain" -d 169.254.170.2/32 -p tcp --dport 80 -j AWS_EMULATED_ECS 2>/dev/null || iptables -w -t nat -A "$chain" -d 169.254.170.2/32 -p tcp --dport 80 -j AWS_EMULATED_ECS
done"#));
        output(command)
            .await
            .map_err(|error| Error::new("TaskCredentialStateUnavailable", error.message))?;
        state.credentials = Some(target);
        Ok(())
    }
    /// Expose the real Podman API to its remote client. The client and Buildah
    /// own Dockerfile and ignore-file semantics; the emulator only transports IO.
    pub(super) async fn engine_socket(&self, endpoint: &str, certificate: &str) -> Result<Option<PathBuf>, Error> {
        self.state.lock().await.engine_until = Some(std::time::Instant::now() + Duration::from_secs(60));
        if !self.ensure().await? { return Ok(None); }
        let mut state = self.state.lock().await;
        let url = url::Url::parse(endpoint).map_err(|_| invalid("Invalid registry endpoint"))?;
        let host = url.host_str().ok_or_else(|| invalid("Missing registry host"))?;
        let ip = if host == "localhost" { std::net::Ipv4Addr::LOCALHOST } else {
            host.parse::<std::net::Ipv4Addr>().map_err(|_| invalid("Native registry requires a local IPv4 endpoint"))?
        };
        if !ip.is_loopback() { return Err(invalid("Native registry requires a loopback endpoint")); }
        let port = url.port_or_known_default().ok_or_else(|| invalid("Missing registry port"))?;
        let key = format!("{endpoint}\n{certificate}");
        if state.registry.as_deref() != Some(&key) {
            use tokio::io::AsyncWriteExt;
            let mut command = crate::docker::ssh(&self.root, self.ssh);
            command.arg(format!(r#"set -eu
mkdir -p /etc/containers/certs.d/{host}:{port}
cat > /etc/containers/certs.d/{host}:{port}/ca.crt
sysctl -q -w net.ipv4.conf.all.route_localnet=1
iptables -w -t nat -N AWS_EMULATED_REGISTRY 2>/dev/null || iptables -w -t nat -S AWS_EMULATED_REGISTRY >/dev/null
iptables-restore --wait --noflush <<'RULES'
*nat
-F AWS_EMULATED_REGISTRY
-A AWS_EMULATED_REGISTRY -d {ip}/32 -p tcp --dport {port} -j DNAT --to-destination 10.0.2.2:{port}
COMMIT
RULES
iptables -w -t nat -C OUTPUT -j AWS_EMULATED_REGISTRY 2>/dev/null || iptables -w -t nat -A OUTPUT -j AWS_EMULATED_REGISTRY
iptables -w -t nat -C POSTROUTING -s 127.0.0.0/8 -d 10.0.2.2/32 -p tcp -j MASQUERADE 2>/dev/null || iptables -w -t nat -A POSTROUTING -s 127.0.0.0/8 -d 10.0.2.2/32 -p tcp -j MASQUERADE"#))
                .stdin(Stdio::piped()).stdout(Stdio::null()).stderr(Stdio::piped()).kill_on_drop(true);
            let mut child = command.spawn().map_err(io)?;
            child.stdin.take().expect("stdin").write_all(certificate.as_bytes()).await.map_err(io)?;
            let result = tokio::time::timeout(Duration::from_secs(30), child.wait_with_output()).await
                .map_err(|_| Error::internal("Native registry setup timed out"))?.map_err(io)?;
            if !result.status.success() { return Err(Error::internal(format!("Native registry setup failed: {}", String::from_utf8_lossy(&result.stderr)))); }
            state.registry = Some(key);
        }
        let path = self.root.join("engine.sock");
        if state.engine.as_ref().is_none_or(JoinHandle::is_finished) {
            use std::os::unix::fs::FileTypeExt;
            match fs::symlink_metadata(&path) {
                Ok(metadata) if metadata.file_type().is_socket() => fs::remove_file(&path).map_err(io)?,
                Ok(_) => return Err(Error::internal("Container engine socket path is occupied")),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {},
                Err(error) => return Err(io(error)),
            }
            // Unix socket paths are limited to 108 bytes. Keep the directory
            // descriptor alive and publish its short, process-scoped path.
            let directory = fs::File::open(&self.root).map_err(io)?;
            let short = format!("/proc/{}/fd/{}/engine.sock", std::process::id(), directory.as_raw_fd());
            let listener = tokio::net::UnixListener::bind(short).map_err(io)?;
            state.engine_directory = Some(directory);
            let root = self.root.clone();
            let port = self.ssh;
            let clients = state.engine_clients.clone();
            state.engine = Some(tokio::spawn(async move {
                let mut connections = tokio::task::JoinSet::new();
                loop {
                    tokio::select! {
                        _ = connections.join_next(), if !connections.is_empty() => {},
                        accepted = listener.accept() => {
                            let Ok((mut stream, _)) = accepted else { break };
                            let mut command = crate::docker::ssh(&root, port);
                            command.arg("exec socat STDIO UNIX-CONNECT:/run/podman/podman.sock")
                                .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::null()).kill_on_drop(true);
                            let Ok(mut child) = command.spawn() else { continue };
                            clients.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                            let guard = EngineClient(clients.clone());
                            connections.spawn(async move {
                                let _guard = guard;
                                let mut transport = tokio::io::join(child.stdout.take().expect("stdout"), child.stdin.take().expect("stdin"));
                                let _ = tokio::io::copy_bidirectional(&mut stream, &mut transport).await;
                                let _ = child.kill().await;
                                let _ = child.wait().await;
                            });
                        }
                    }
                }
            }));
        }
        Ok(Some(PathBuf::from(format!("/proc/{}/fd/{}/engine.sock", std::process::id(),
            state.engine_directory.as_ref().expect("engine directory").as_raw_fd()))))
    }
    pub(super) async fn close_engine(&self) {
        let engine = {
            let mut state = self.state.lock().await;
            state.engine_until = None;
            state.engine.take()
        };
        if let Some(engine) = engine {
            engine.abort();
            let _ = engine.await;
        }
    }

    pub(super) async fn shutdown_idle(&self) -> Result<(), Error> {
        self.stop_idle().await?;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while self.pid()?.is_some() {
            if tokio::time::Instant::now() >= deadline {
                // No ECS tasks remain. Address this VM through its private QMP
                // socket if guest shutdown cannot finish after builds are closed.
                self.monitor("quit", None).await?;
                let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
                while self.pid()?.is_some() {
                    if tokio::time::Instant::now() >= deadline {
                        return Err(Error::internal("Native ECS VM did not stop"));
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Ok(())
    }
    pub(super) async fn stop_idle(&self) -> Result<(), Error> {
        let mut state = self.state.lock().await;
        if state.engine_until.is_some_and(|until| until > std::time::Instant::now())
            || state.engine_clients.load(std::sync::atomic::Ordering::SeqCst) != 0 {
            return Ok(());
        }
        if let Some(mut install) = state.dns_install.take() {
            let _ = install.kill().await;
        }
        if self.pid()?.is_some() && !state.stopping {
            // QMP addresses this exact VM, without a PID-reuse signal race.
            write(&self.root.join("stopping"), b"")?;
            self.monitor("system_powerdown", None).await?;
            state.stopping = true;
        }
        state.ready = None;
        Ok(())
    }
    async fn human(&self, command: String) -> Result<String, Error> {
        let value = self
            .monitor(
                "human-monitor-command",
                Some(json!({"command-line":command})),
            )
            .await?;
        value
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| Error::internal("Invalid ECS monitor response"))
    }
    fn ports(&self) -> Result<serde_json::Map<String, Value>, Error> {
        match fs::read(self.root.join("ports.json")) {
            Ok(bytes) => serde_json::from_slice(&bytes).map_err(Error::from),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(serde_json::Map::new()),
            Err(e) => Err(io(e)),
        }
    }
    pub(super) async fn publish(&self, task: &str, container: &mut Value) -> Result<(), Error> {
        let running = container["State"]["Running"] == true;
        // Helpers publish ports only inside the guest (for example task credentials).
        let Some(definitions) = container["Config"]["Labels"]["aws-emulated.ecs.ports"].as_str()
        else {
            return Ok(());
        };
        let definitions: Vec<Value> = serde_json::from_str(definitions)?;
        let address = container["Config"]["Labels"]["aws-emulated.ecs.public-ip"]
            .as_str()
            .unwrap_or("127.0.0.1")
            .parse::<std::net::Ipv4Addr>()
            .ok()
            .filter(|ip| ip.is_loopback())
            .ok_or_else(|| {
                Error::internal("Native ECS public addresses must be local loopback addresses")
            })?;
        let bind = address.to_string();
        let id = required(container, "Id")?.to_owned();
        let mut state = self.state.lock().await;
        let mut saved = self.ports()?;
        for definition in definitions {
            let protocol = required(&definition, "protocol")?;
            if !matches!(protocol, "tcp" | "udp") {
                return Err(Error::internal("Invalid ECS forwarding protocol"));
            }
            let key = format!("{}/{}", definition["containerPort"], protocol);
            let host_mode = container["HostConfig"]["NetworkMode"] == "host";
            let guest = if host_mode {
                definition["containerPort"]
                    .as_u64()
                    .and_then(|v| u16::try_from(v).ok())
            } else {
                container["NetworkSettings"]["Ports"][&key][0]["HostPort"]
                    .as_str()
                    .and_then(|v| v.parse::<u16>().ok())
            };
            let Some(guest) = guest.filter(|v| *v > 0) else {
                continue;
            };
            let name = format!("{id}/{key}");
            let requested = definition["hostPort"].as_u64().unwrap_or(0);
            let entry = if let Some(entry) = saved.get(&name) {
                entry.clone()
            } else {
                if !running {
                    continue;
                }
                let port =
                    u16::try_from(requested).map_err(|_| Error::internal("Invalid host port"))?;
                let port = if protocol == "tcp" {
                    TcpListener::bind((address, port))
                        .and_then(|v| v.local_addr())
                        .map_err(io)?
                        .port()
                } else {
                    std::net::UdpSocket::bind((address, port))
                        .and_then(|v| v.local_addr())
                        .map_err(io)?
                        .port()
                };
                let entry =
                    json!({"task":task,"host":port,"guest":guest,"protocol":protocol,"ip":bind});
                saved.insert(name.clone(), entry.clone());
                // Intent precedes QMP, so lost responses and failed writes can be reconciled.
                write(
                    &self.root.join("ports.json"),
                    serde_json::to_vec(&saved)?.as_slice(),
                )?;
                entry
            };
            if entry["task"] != task
                || entry["guest"] != guest
                || entry["protocol"] != protocol
                || entry["ip"].as_str().unwrap_or("127.0.0.1") != bind
            {
                return Err(Error::internal("ECS published port ownership changed"));
            }
            let host = entry["host"]
                .as_u64()
                .and_then(|v| u16::try_from(v).ok())
                .filter(|v| *v > 0)
                .ok_or_else(|| Error::internal("Invalid saved host port"))?;
            if running && !state.forwarded.contains(&name) {
                let rules = self.human("info usernet".into()).await?;
                let present = rules.lines().any(|line| {
                    let fields = line.split_whitespace().collect::<Vec<_>>();
                    fields.len() >= 6
                        && fields[0] == format!("{}[HOST_FORWARD]", protocol.to_ascii_uppercase())
                        && fields[2] == bind
                        && fields[3] == host.to_string()
                        && fields[4] == "10.0.2.15"
                        && fields[5] == guest.to_string()
                });
                if !present {
                    let result = self
                        .human(format!(
                            "hostfwd_add management {protocol}:{bind}:{host}-10.0.2.15:{guest}"
                        ))
                        .await?;
                    if !result.trim().is_empty() {
                        return Err(Error::internal(format!("ECS port forwarding: {result}")));
                    }
                }
                state.forwarded.insert(name);
            }
            container["NetworkSettings"]["Ports"][&key] =
                json!([{"HostIp":bind,"HostPort":host.to_string()}]);
        }
        Ok(())
    }
    pub(super) async fn release(&self, task: &str) -> Result<(), Error> {
        let mut state = self.state.lock().await;
        state.resources.release(task);
        let mut saved = self.ports()?;
        let names = saved
            .iter()
            .filter(|(_, v)| v["task"] == task)
            .map(|(k, _)| k.clone())
            .collect::<Vec<_>>();
        for name in names {
            let entry = &saved[&name];
            let bind = entry["ip"]
                .as_str()
                .unwrap_or("127.0.0.1")
                .parse::<std::net::Ipv4Addr>()
                .ok()
                .filter(|ip| ip.is_loopback())
                .ok_or_else(|| Error::internal("Invalid saved native ECS public address"))?;
            let protocol = required(entry, "protocol")?;
            let host = entry["host"]
                .as_u64()
                .filter(|v| *v > 0 && *v <= 65535)
                .ok_or_else(|| Error::internal("Invalid saved host port"))?;
            if !matches!(protocol, "tcp" | "udp") {
                return Err(Error::internal("Invalid ECS forwarding protocol"));
            }
            let result = self
                .human(format!(
                    "hostfwd_remove management {protocol}:{bind}:{host}"
                ))
                .await?;
            if !result.contains("removed") && !result.contains("not found") {
                return Err(Error::internal(format!("ECS port cleanup: {result}")));
            }
            saved.remove(&name);
            write(
                &self.root.join("ports.json"),
                serde_json::to_vec(&saved)?.as_slice(),
            )?;
            state.forwarded.remove(&name);
        }
        Ok(())
    }
    async fn monitor(&self, command: &str, arguments: Option<Value>) -> Result<Value, Error> {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        let operation = async {
            // A directory descriptor avoids Unix socket path limits in deep workspaces.
            let directory = fs::File::open(&self.root).map_err(io)?;
            let stream = tokio::net::UnixStream::connect(format!(
                "/proc/self/fd/{}/qmp.sock",
                directory.as_raw_fd()
            ))
            .await
            .map_err(io)?;
            let (read, mut write) = stream.into_split();
            let mut lines = BufReader::new(read).lines();
            lines
                .next_line()
                .await
                .map_err(io)?
                .ok_or_else(|| Error::internal("ECS QMP greeting missing"))?;
            let mut result = Value::Null;
            let mut request = json!({"execute":command});
            if let Some(arguments) = arguments {
                request["arguments"] = arguments;
            }
            for request in [json!({"execute":"qmp_capabilities"}), request] {
                write
                    .write_all(format!("{request}\n").as_bytes())
                    .await
                    .map_err(io)?;
                loop {
                    let line = lines
                        .next_line()
                        .await
                        .map_err(io)?
                        .ok_or_else(|| Error::internal("ECS QMP closed"))?;
                    let value: Value = serde_json::from_str(&line)?;
                    if value.get("error").is_some() {
                        return Err(Error::internal(format!("ECS QMP: {}", value["error"])));
                    }
                    if let Some(returned) = value.get("return") {
                        result = returned.clone();
                        break;
                    }
                }
            }
            Ok(result)
        };
        tokio::time::timeout(Duration::from_secs(10), operation)
            .await
            .map_err(|_| Error::internal("ECS VM control timed out"))?
    }
}
