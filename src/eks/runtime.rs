use super::*;
use base64::engine::general_purpose::STANDARD;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    io::Read,
    path::{Path, PathBuf},
    process::Stdio,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    process::Command,
    task::{JoinHandle, JoinSet},
};

mod admission;
mod dns;
pub(crate) mod logs;
mod nodes;
#[cfg(any(feature = "logs", feature = "discovery"))]
mod pod_logs;
mod vm;

pub(super) use crate::ec2_catalog::eks_workers::IMAGE;
const SOCAT: &str =
    "alpine/socat@sha256:beb4a68d9e4fe6b0f21ea774a0fde6c31f580dde6368939ed70100c5385b015e";

pub struct Clusters {
    pub(super) store: Arc<Store>,
    docker: PathBuf,
    database: PathBuf,
    native: Option<vm::Machines>,
    owner: String,
    callback: String,
    #[cfg(feature = "discovery")]
    pub(super) services: Option<crate::discovery::Discovery>,
    forwarders: Mutex<BTreeMap<String, JoinHandle<()>>>,
    admissions: Mutex<BTreeMap<String, JoinHandle<()>>>,
    dns: Mutex<BTreeMap<String, (crate::dns::Server, String)>>,
    tick: tokio::sync::Mutex<()>,
}
impl Drop for Clusters {
    fn drop(&mut self) {
        for (_, task) in std::mem::take(
            self.admissions
                .get_mut()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        ) {
            task.abort();
        }
        for (_, task) in std::mem::take(
            self.forwarders
                .get_mut()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        ) {
            task.abort();
        }
    }
}
impl Clusters {
    pub fn new(
        store: Arc<Store>,
        docker: PathBuf,
        database: &Path,
        callback: String,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let path = std::fs::canonicalize(database)?;
        Ok(Self {
            store,
            docker,
            native: None,
            database: path.clone(),
            callback,
            #[cfg(feature = "discovery")]
            services: None,
            owner: format!("{:x}", Sha256::digest(path.as_os_str().as_encoded_bytes())),
            forwarders: Mutex::new(BTreeMap::new()),
            admissions: Mutex::new(BTreeMap::new()),
            dns: Mutex::new(BTreeMap::new()),
            tick: tokio::sync::Mutex::new(()),
        })
    }
    /// Select native VMs for newly created clusters. Existing clusters retain their backend.
    pub fn native(
        mut self,
        qemu: PathBuf,
        image_tool: PathBuf,
        image: PathBuf,
        runtime: PathBuf,
    ) -> Result<Self, Error> {
        self.native = Some(vm::Machines::new(
            &self.database,
            qemu,
            image_tool,
            image,
            runtime,
        )?);
        self.store
            .eks_native
            .store(true, std::sync::atomic::Ordering::Relaxed);
        Ok(self)
    }
    fn machines(&self, cluster: &Value) -> Result<Option<&vm::Machines>, Error> {
        if cluster["runtime"] != "native" {
            return Ok(None);
        }
        self.native.as_ref().map(Some).ok_or_else(|| {
            Error::new(
                "ServiceDisabled",
                "Restore the native EKS runtime for this cluster",
            )
        })
    }
    #[cfg(feature = "discovery")]
    pub fn discovered(mut self, services: crate::discovery::Discovery) -> Self {
        self.services = Some(services);
        self
    }
    fn container(&self, internal: &Value) -> String {
        format!(
            "aws-emulated-eks-{}-{}",
            &self.owner[..12],
            internal["id"].as_str().expect("cluster id")
        )
    }
    async fn command(&self, args: &[&str]) -> Result<Vec<u8>, Error> {
        let output = tokio::time::timeout(
            Duration::from_secs(180),
            Command::new(&self.docker)
                .args(args)
                .kill_on_drop(true)
                .output(),
        )
        .await
        .map_err(|_| Error::internal("EKS Docker command timed out"))?
        .map_err(|e| Error::internal(format!("EKS Docker command failed: {e}")))?;
        if !output.status.success() {
            return Err(Error::internal(format!(
                "EKS Docker command failed: {}",
                String::from_utf8_lossy(&output.stderr)
                    .chars()
                    .take(2000)
                    .collect::<String>()
            )));
        }
        Ok(output.stdout)
    }
    async fn copy_config(&self, name: &str, path: &str, config: &Value) -> Result<(), Error> {
        use tokio::io::AsyncWriteExt;
        let mut archive = tar::Builder::new(Vec::new());
        for path in ["rancher", "rancher/k3s"] {
            let mut header = tar::Header::new_gnu();
            header.set_entry_type(tar::EntryType::Directory);
            header.set_size(0);
            header.set_mode(0o755);
            header.set_cksum();
            archive
                .append_data(&mut header, path, std::io::empty())
                .map_err(|e| Error::internal(e.to_string()))?;
        }
        let data = config.to_string().into_bytes();
        let mut header = tar::Header::new_gnu();
        header.set_size(data.len() as u64);
        header.set_mode(0o600);
        header.set_cksum();
        archive
            .append_data(&mut header, path, data.as_slice())
            .map_err(|e| Error::internal(e.to_string()))?;
        let data = archive
            .into_inner()
            .map_err(|e| Error::internal(e.to_string()))?;
        tokio::time::timeout(Duration::from_secs(30), async {
            let mut child = Command::new(&self.docker)
                .args(["cp", "-", &format!("{name}:/etc")])
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .kill_on_drop(true)
                .spawn()
                .map_err(|e| Error::internal(e.to_string()))?;
            let mut stdin = child.stdin.take().expect("stdin");
            stdin
                .write_all(&data)
                .await
                .map_err(|e| Error::internal(e.to_string()))?;
            drop(stdin);
            let output = child
                .wait_with_output()
                .await
                .map_err(|e| Error::internal(e.to_string()))?;
            if !output.status.success() {
                return Err(Error::internal(format!(
                    "Cannot install EKS configuration: {}",
                    String::from_utf8_lossy(&output.stderr)
                )));
            }
            Ok(())
        })
        .await
        .map_err(|_| Error::internal("Copying EKS configuration timed out"))?
    }
    async fn inspect(&self, kind: &str, name: &str, id: &str) -> Result<Option<Value>, Error> {
        // List first to distinguish a missing object from an unavailable daemon.
        let bytes = if kind != "container" {
            self.command(&[
                kind,
                "ls",
                "--filter",
                &format!("name={name}"),
                "--format",
                "{{.Name}}",
            ])
            .await?
        } else {
            self.command(&[
                "ps",
                "-a",
                "--filter",
                &format!("name=^/{name}$"),
                "--format",
                "{{.Names}}",
            ])
            .await?
        };
        if !String::from_utf8_lossy(&bytes).lines().any(|n| n == name) {
            return Ok(None);
        }
        let raw = self.command(&[kind, "inspect", name]).await?;
        let value: Value = serde_json::from_slice(&raw)?;
        let value = value[0].clone();
        let labels = if kind == "container" {
            &value["Config"]["Labels"]
        } else {
            &value["Labels"]
        };
        if labels["aws-emulated.eks.owner"] != self.owner || labels["aws-emulated.eks.id"] != id {
            return Err(Error::new(
                "ContainerOwnershipConflict",
                "EKS runtime object is owned by another cluster or database",
            ));
        }
        Ok(Some(value))
    }
    fn labels(&self, id: &str) -> [String; 2] {
        [
            format!("aws-emulated.eks.owner={}", self.owner),
            format!("aws-emulated.eks.id={id}"),
        ]
    }
    async fn prepare(
        &self,
        account: &str,
        region: &str,
        doc: &Value,
        internal: &mut Value,
    ) -> Result<Option<(Value, Value)>, Error> {
        if self.machines(internal)?.is_some() {
            return self.prepare_native(account, region, doc, internal).await;
        }
        let name = self.container(internal);
        let volume = format!("{name}-data");
        let forward = format!("{name}-forward");
        let id = required(internal, "id")?;
        let labels = self.labels(id);
        let callback = format!(
            "{}/_aws/eks/auth/{id}/{}",
            self.callback.trim_end_matches('/'),
            required(internal, "authSecret")?
        );
        let config = json!({"apiVersion":"v1","kind":"Config","clusters":[{"name":"local","cluster":{"server":callback}}],"users":[],"contexts":[{"name":"local","context":{"cluster":"local"}}],"current-context":"local"});
        let audit = super::logging::enabled(&doc["logging"], "audit");
        let revision = format!(
            "{:x}",
            Sha256::digest(
                format!("oidc-v1:{config}{}", if audit { ":audit-v1" } else { "" }).as_bytes()
            )
        );
        let network = format!("{name}-network");
        self.ensure_network(&network, id).await?;
        if self.inspect("volume", &volume, id).await?.is_none() {
            if doc["status"] != "CREATING" {
                return Err(Error::internal(
                    "EKS data volume is missing; refusing to replace cluster data",
                ));
            }
            self.command(&[
                "volume", "create", "--label", &labels[0], "--label", &labels[1], &volume,
            ])
            .await?;
        }
        if let Some(server) = self.inspect("container", &name, id).await?
            && server["Config"]["Labels"]["aws-emulated.eks.auth"] != revision
        {
            // Updating webhook configuration or upgrading an older runtime
            // recreates only owned containers, retaining Kubernetes's volume.
            if self.inspect("container", &forward, id).await?.is_some() {
                self.command(&["rm", "-fv", &forward]).await?;
            }
            self.finish_logs(internal, &name, None).await?;
            self.command(&["rm", "-fv", &name]).await?;
            self.forget_logs(&name)?;
        }
        if self.inspect("container", &name, id).await?.is_none() {
            if self.inspect("container", &forward, id).await?.is_some() {
                self.command(&["rm", "-fv", &forward]).await?;
            }
            let cidr = required(&doc["kubernetesNetworkConfig"], "serviceIpv4Cidr")?;
            let net: ipnet::Ipv4Net = cidr
                .parse()
                .map_err(|_| Error::internal("Invalid saved service CIDR"))?;
            let dns = std::net::Ipv4Addr::from(u32::from(net.network()) + 10).to_string();
            let mut arguments: Vec<String> = [
                "create",
                "--name",
                &name,
                "--hostname",
                &format!("eks-{}", &id[..12]),
                "--privileged",
                "--log-driver",
                "local",
                "--log-opt",
                "max-size=1m",
                "--log-opt",
                "max-file=2",
                "--network",
                &network,
                "--network-alias",
                "control-plane",
                "--add-host",
                "host.docker.internal:host-gateway",
                "--label",
                &format!("aws-emulated.eks.auth={revision}"),
                "--label",
                &format!("aws-emulated.eks.audit={audit}"),
                "--label",
                &labels[0],
                "--label",
                &labels[1],
                "--mount",
                &format!("type=volume,src={volume},dst=/var/lib/rancher/k3s"),
                IMAGE,
                "server",
                "--kube-apiserver-arg",
                &format!(
                    "service-account-issuer-=https://{}",
                    required(internal, "address")?
                ),
                "--kube-apiserver-arg",
                &format!(
                    "service-account-jwks-uri=https://{}/openid/v1/jwks",
                    required(internal, "address")?
                ),
                "--kube-apiserver-arg",
                "authentication-config=/etc/rancher/k3s/aws-emulated-oidc.yaml",
                "--kube-apiserver-arg",
                "authentication-token-webhook-config-file=/etc/rancher/k3s/aws-emulated-auth.yaml",
                "--kube-apiserver-arg",
                "authentication-token-webhook-version=v1",
                "--kube-apiserver-arg",
                "authentication-token-webhook-cache-ttl=0s",
                "--kube-apiserver-arg",
                "authorization-mode=Node,RBAC,Webhook",
                "--kube-apiserver-arg",
                "authorization-webhook-config-file=/etc/rancher/k3s/aws-emulated-auth.yaml",
                "--kube-apiserver-arg",
                "authorization-webhook-version=v1",
                "--kube-apiserver-arg",
                "authorization-webhook-cache-authorized-ttl=0s",
                "--kube-apiserver-arg",
                "authorization-webhook-cache-unauthorized-ttl=0s",
                "--disable",
                "traefik",
                "--disable",
                "servicelb",
                "--service-cidr",
                cidr,
                "--cluster-dns",
                &dns,
                "--tls-san",
                "control-plane",
                "--tls-san",
                required(internal, "address")?
                    .split(':')
                    .next()
                    .expect("address"),
            ]
            .into_iter()
            .map(str::to_owned)
            .collect();
            if audit {
                arguments.extend(
                    [
                        "--kube-apiserver-arg",
                        "audit-policy-file=/etc/rancher/k3s/aws-emulated-audit.yaml",
                        "--kube-apiserver-arg",
                        "audit-log-path=-",
                        "--kube-apiserver-arg",
                        "audit-log-mode=blocking",
                        "--kube-apiserver-arg",
                        "audit-log-truncate-enabled=true",
                        "--kube-apiserver-arg",
                        "audit-log-truncate-max-event-size=245760",
                    ]
                    .into_iter()
                    .map(str::to_owned),
                );
            }
            self.command(&arguments.iter().map(String::as_str).collect::<Vec<_>>())
                .await?;
        }
        if self
            .inspect("container", &name, id)
            .await?
            .is_some_and(|v| v["State"]["Running"] != true)
        {
            self.copy_config(&name, "rancher/k3s/aws-emulated-auth.yaml", &config)
                .await?;
            self.copy_config(&name, "rancher/k3s/aws-emulated-oidc.yaml", &json!({
                "apiVersion":"apiserver.config.k8s.io/v1beta1",
                "kind":"AuthenticationConfiguration",
                "anonymous":{"enabled":true,"conditions":[{"path":"/.well-known/openid-configuration"},{"path":"/openid/v1/jwks"}]}
            })).await?;
            if audit {
                self.copy_config(
                    &name,
                    "rancher/k3s/aws-emulated-audit.yaml",
                    &super::logging::audit_policy(),
                )
                .await?;
            }
            self.command(&["start", &name]).await?;
            // A restarted server has a new network namespace. Recreate the
            // owned helper so it joins that namespace, including after a crash.
        }
        let server = self
            .inspect("container", &name, id)
            .await?
            .ok_or_else(|| Error::internal("EKS server disappeared"))?;
        if let Some(helper) = self.inspect("container", &forward, id).await?
            && helper["Config"]["Labels"]["aws-emulated.eks.server-start"]
                != server["State"]["StartedAt"]
        {
            self.command(&["rm", "-fv", &forward]).await?;
        }
        if self.inspect("container", &forward, id).await?.is_none() {
            self.command(&[
                "create",
                "--name",
                &forward,
                "--network",
                &format!("container:{name}"),
                "--label",
                &labels[0],
                "--label",
                &labels[1],
                "--label",
                &format!(
                    "aws-emulated.eks.server-start={}",
                    required(&server["State"], "StartedAt")?
                ),
                "--entrypoint",
                "/bin/sh",
                SOCAT,
                "-c",
                "exec sleep infinity",
            ])
            .await?;
        }
        if self
            .inspect("container", &forward, id)
            .await?
            .is_some_and(|v| v["State"]["Running"] != true)
        {
            self.command(&["start", &forward]).await?;
        }
        self.forward(internal, &forward)?;
        // Docker cp does not exec inside the k3s cgroup during its startup reorganization.
        let raw = match self
            .command(&["cp", &format!("{name}:/etc/rancher/k3s/k3s.yaml"), "-"])
            .await
        {
            Ok(raw) => raw,
            Err(_) if now() < internal["deadline"].as_f64().unwrap_or_default() => return Ok(None),
            Err(e) => return Err(e),
        };
        let mut archive = tar::Archive::new(raw.as_slice());
        let mut yaml = String::new();
        for file in archive
            .entries()
            .map_err(|e| Error::internal(e.to_string()))?
        {
            let mut file = file.map_err(|e| Error::internal(e.to_string()))?;
            if file
                .path()
                .map_err(|e| Error::internal(e.to_string()))?
                .file_name()
                == Some(std::ffi::OsStr::new("k3s.yaml"))
            {
                file.read_to_string(&mut yaml)
                    .map_err(|e| Error::internal(e.to_string()))?;
            }
        }
        self.activate(account, region, doc, internal, &yaml).await
    }
    async fn activate(
        &self,
        account: &str,
        region: &str,
        doc: &Value,
        internal: &mut Value,
        yaml: &str,
    ) -> Result<Option<(Value, Value)>, Error> {
        let admission = self.admission(internal).await?;
        let id = required(internal, "id")?;
        let mut config: Value = serde_yaml_ng::from_str(&yaml)
            .map_err(|_| Error::internal("Invalid k3s kubeconfig"))?;
        let endpoint = format!("https://{}", required(internal, "address")?);
        config["clusters"][0]["cluster"]["server"] = json!(endpoint);
        let client = client(&config)?;
        match client.get(format!("{endpoint}/readyz")).send().await {
            Ok(response) if response.status().is_success() => {
                // /readyz can become green before controllers create the default
                // service account. Do not advertise a cluster that rejects pods.
                match client
                    .get(format!(
                        "{endpoint}/api/v1/namespaces/default/serviceaccounts/default"
                    ))
                    .send()
                    .await
                {
                    Ok(response) if response.status().is_success() => {
                        let keys = super::oidc::publish(&client, &endpoint).await?;
                        // The callback needs authenticated Kubernetes access before registration.
                        self.store.lock()?.execute("UPDATE eks_clusters SET internal=json_set(internal,'$.kubeconfig',json(?1)) WHERE json_extract(internal,'$.id')=?2 AND json_extract(document,'$.status') IN ('CREATING','ACTIVE')",params![config.to_string(),id])?;
                        if !admission::register(&client, &endpoint, &admission, id).await? {
                            return Ok(None);
                        }
                        let upstream = self.dns_upstream(account, region, doc, internal).await?;
                        if !dns::configure(&client, &endpoint, &upstream, required(internal, "id")?)
                            .await?
                        {
                            return Ok(None);
                        }
                        Ok(Some((config, keys)))
                    }
                    _ if now() < internal["deadline"].as_f64().unwrap_or_default()
                        || doc["status"] == "ACTIVE" =>
                    {
                        Ok(None)
                    }
                    _ => Err(Error::internal(
                        "Kubernetes controllers did not become ready within 10 minutes",
                    )),
                }
            }
            _ if now() < internal["deadline"].as_f64().unwrap_or_default()
                || doc["status"] == "ACTIVE" =>
            {
                Ok(None)
            }
            _ => Err(Error::internal(
                "Kubernetes API did not become ready within 10 minutes",
            )),
        }
    }
    async fn prepare_native(
        &self,
        account: &str,
        region: &str,
        doc: &Value,
        internal: &mut Value,
    ) -> Result<Option<(Value, Value)>, Error> {
        let machines = self.machines(internal)?.expect("native backend");
        let name = self.container(internal);
        let id = required(internal, "id")?;
        let mut callback = self.pod_callback(internal).await?;
        callback.set_path(&format!(
            "/_aws/eks/auth/{id}/{}",
            required(internal, "authSecret")?
        ));
        let auth = json!({"apiVersion":"v1","kind":"Config","clusters":[{"name":"local","cluster":{"server":callback.as_str()}}],"users":[],"contexts":[{"name":"local","context":{"cluster":"local"}}],"current-context":"local"});
        let oidc = json!({"apiVersion":"apiserver.config.k8s.io/v1beta1","kind":"AuthenticationConfiguration","anonymous":{"enabled":true,"conditions":[{"path":"/.well-known/openid-configuration"},{"path":"/openid/v1/jwks"}]}});
        let mut args = vec![
            format!(
                "service-account-issuer-=https://{}",
                required(internal, "address")?
            ),
            format!(
                "service-account-jwks-uri=https://{}/openid/v1/jwks",
                required(internal, "address")?
            ),
            "authentication-config=/etc/rancher/k3s/aws-emulated-oidc.yaml".into(),
            "authentication-token-webhook-config-file=/etc/rancher/k3s/aws-emulated-auth.yaml"
                .into(),
            "authentication-token-webhook-version=v1".into(),
            "authentication-token-webhook-cache-ttl=0s".into(),
            "authorization-mode=Node,RBAC,Webhook".into(),
            "authorization-webhook-config-file=/etc/rancher/k3s/aws-emulated-auth.yaml".into(),
            "authorization-webhook-version=v1".into(),
            "authorization-webhook-cache-authorized-ttl=0s".into(),
            "authorization-webhook-cache-unauthorized-ttl=0s".into(),
        ];
        let audit = super::logging::enabled(&doc["logging"], "audit");
        let mut extra = vec![
            ("etc/rancher/k3s/aws-emulated-auth.yaml", auth),
            ("etc/rancher/k3s/aws-emulated-oidc.yaml", oidc),
        ];
        if audit {
            args.extend(
                [
                    "audit-policy-file=/etc/rancher/k3s/aws-emulated-audit.yaml",
                    "audit-log-path=-",
                    "audit-log-mode=blocking",
                    "audit-log-truncate-enabled=true",
                    "audit-log-truncate-max-event-size=245760",
                ]
                .map(str::to_owned),
            );
            extra.push((
                "etc/rancher/k3s/aws-emulated-audit.yaml",
                super::logging::audit_policy(),
            ));
        }
        let cidr = required(&doc["kubernetesNetworkConfig"], "serviceIpv4Cidr")?;
        let net: ipnet::Ipv4Net = cidr
            .parse()
            .map_err(|_| Error::internal("Invalid service CIDR"))?;
        let address: std::net::SocketAddr = required(internal, "address")?
            .parse()
            .map_err(|_| Error::internal("Invalid EKS address"))?;
        let config = json!({"datastore-endpoint":"sqlite:///var/lib/rancher/k3s/server/db/state.db?_journal=WAL&cache=shared&_busy_timeout=30000&_txlock=immediate&_synchronous=FULL","node-name":format!("eks-{}",&id[..12]),"disable":["traefik","servicelb"],"service-cidr":cidr,"cluster-dns":std::net::Ipv4Addr::from(u32::from(net.network())+10).to_string(),"tls-san":[address.ip().to_string(),"198.18.0.1"],"kube-apiserver-arg":args,"kubelet-arg":["container-log-max-size=1Mi","container-log-max-files=2"]});
        if !machines
            .ensure(
                &name,
                id,
                doc["status"] == "CREATING",
                Some(required(internal, "address")?),
                &config,
                &extra,
                true,
            )
            .await?
        {
            if doc["status"] == "CREATING"
                && now() > internal["deadline"].as_f64().unwrap_or_default()
            {
                return Err(Error::internal(
                    "Native EKS bootstrap did not become ready within 10 minutes",
                ));
            }
            return Ok(None);
        }
        let raw = match machines.read(&name, "cat /etc/rancher/k3s/k3s.yaml").await {
            Ok(raw) => raw,
            Err(_)
                if now() < internal["deadline"].as_f64().unwrap_or_default()
                    || doc["status"] == "ACTIVE" =>
            {
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        let yaml =
            std::str::from_utf8(&raw).map_err(|_| Error::internal("Invalid native kubeconfig"))?;
        self.activate(account, region, doc, internal, yaml).await
    }
    fn forward(&self, internal: &Value, container: &str) -> Result<(), Error> {
        let id = required(internal, "id")?;
        let mut forwards = self
            .forwarders
            .lock()
            .map_err(|_| Error::internal("EKS forwarders poisoned"))?;
        if forwards.get(id).is_some_and(|task| !task.is_finished()) {
            return Ok(());
        }
        let listener = std::net::TcpListener::bind(required(internal, "address")?)
            .map_err(|e| Error::internal(format!("Cannot bind EKS endpoint: {e}")))?;
        listener
            .set_nonblocking(true)
            .map_err(|e| Error::internal(e.to_string()))?;
        let listener = tokio::net::TcpListener::from_std(listener)
            .map_err(|e| Error::internal(e.to_string()))?;
        let docker = self.docker.clone();
        let container = container.to_owned();
        forwards.insert(id.to_owned(),tokio::spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    _ = connections.join_next(), if !connections.is_empty() => {},
                    accepted = listener.accept() => {
                        let Ok((mut stream,_)) = accepted else { break };
                        let docker = docker.clone(); let container = container.clone();
                        connections.spawn(async move {
                            let Ok(mut child) = Command::new(docker).args(["exec","-i",&container,"socat","STDIO","TCP:127.0.0.1:6443,connect-timeout=10"])
                                .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::null()).kill_on_drop(true).spawn() else { return };
                            let mut io = tokio::io::join(child.stdout.take().expect("stdout"),child.stdin.take().expect("stdin"));
                            let _ = tokio::io::copy_bidirectional(&mut stream,&mut io).await;
                            drop(io); let _ = child.kill().await;
                        });
                    }
                }
            }
        }));
        Ok(())
    }
    async fn ensure_network(&self, name: &str, id: &str) -> Result<(), Error> {
        if self.inspect("network", name, id).await?.is_some() {
            return Ok(());
        }
        // A dedicated transport network avoids overlapping the private Kubernetes
        // service/pod networks. Docker remains authoritative for subnet ownership.
        let seed = uuid::Uuid::parse_str(id).map_err(|_| Error::internal("Invalid cluster ID"))?;
        let start = u16::from_be_bytes([seed.as_bytes()[0], seed.as_bytes()[1]]) as usize;
        let labels = self.labels(id);
        for offset in 0..512 {
            let slot = (start + offset) % 512;
            let subnet = format!("198.{}.{}.0/24", 18 + slot / 256, slot % 256);
            match self
                .command(&[
                    "network", "create", "--subnet", &subnet, "--label", &labels[0], "--label",
                    &labels[1], name,
                ])
                .await
            {
                Ok(_) => return Ok(()),
                Err(e) if e.message.contains("Pool overlaps") => continue,
                Err(e) => return Err(e),
            }
        }
        Err(Error::internal("No free EKS transport subnet"))
    }
    async fn cleanup(&self, internal: &Value) -> Result<(), Error> {
        let id = required(internal, "id")?;
        self.dns
            .lock()
            .map_err(|_| Error::internal("EKS DNS listeners poisoned"))?
            .remove(id);
        if let Some(task) = self
            .admissions
            .lock()
            .map_err(|_| Error::internal("EKS admission listeners poisoned"))?
            .remove(id)
        {
            task.abort();
        }
        if let Some(task) = self
            .forwarders
            .lock()
            .map_err(|_| Error::internal("EKS forwarders poisoned"))?
            .remove(id)
        {
            task.abort();
        }
        if let Some(machines) = self.machines(internal)? {
            let name = self.container(internal);
            self.finish_logs(internal, &name, None).await?;
            machines.remove(&name).await?;
            self.forget_logs(&name)?;
            return Ok(());
        }
        let name = self.container(internal);
        for container in [format!("{name}-forward"), name.clone()] {
            if self.inspect("container", &container, id).await?.is_some() {
                if container == name {
                    self.finish_logs(internal, &container, None).await?;
                }
                self.command(&["rm", "-fv", &container]).await?;
            }
            self.forget_logs(&container)?;
        }
        let volume = format!("{name}-data");
        if self.inspect("volume", &volume, id).await?.is_some() {
            self.command(&["volume", "rm", &volume]).await?;
        }
        let network = format!("{name}-network");
        if self.inspect("network", &network, id).await?.is_some() {
            self.command(&["network", "rm", &network]).await?;
        }
        Ok(())
    }
    /// Reconcile persisted admission and recover owned runtimes after a process crash.
    pub async fn tick(&self) -> Result<(), Error> {
        let _tick = self.tick.lock().await;
        #[cfg(feature = "discovery")]
        {
            let _change = self.store.eks_scaling.lock().await;
            super::scaling::recover(&self.store, self.services.as_ref()).await?;
        }
        #[cfg(feature = "discovery")]
        super::compute_remote::cleanup(&self.store, self.services.as_ref()).await?;
        #[cfg(feature = "discovery")]
        super::roles::cleanup(&self.store, self.services.as_ref()).await?;
        #[cfg(feature = "discovery")]
        super::network::cleanup(&self.store, self.services.as_ref()).await?;
        let rows = {
            let db = self.store.lock()?;
            let mut statement =
                db.prepare("SELECT account,region,name,document,internal FROM eks_clusters")?;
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
        for (account, region, name, doc, internal) in rows {
            let doc: Value = serde_json::from_str(&doc)?;
            let mut internal: Value = serde_json::from_str(&internal)?;
            if internal.get("authSecret").is_none() {
                internal["authSecret"] = json!(uuid::Uuid::new_v4().simple().to_string());
                let ctx = Context {
                    account: account.clone(),
                    region: region.clone(),
                    endpoint: String::new(),
                    identity: None,
                    access_key: account.clone(),
                };
                internal["creator"] = json!({"arn":format!("arn:{}:iam::{account}:root",ctx.partition()),"id":account});
                self.store.lock()?.execute("UPDATE eks_clusters SET internal=json_set(internal,'$.authSecret',?1,'$.creator',json(?2)) WHERE account=?3 AND region=?4 AND name=?5 AND json_extract(internal,'$.id')=?6",params![internal["authSecret"].as_str(),internal["creator"].to_string(),account,region,name,internal["id"].as_str()])?;
            }
            if let Err(error) = self.collect_logs(&internal).await {
                tracing::warn!(%error,%name,"EKS runtime log capture will retry");
            }
            if doc["status"] == "FAILED" {
                continue;
            }
            if doc["status"] == "DELETING" {
                if let Err(error) = self.cleanup(&internal).await {
                    tracing::warn!(%error,%name,"EKS cleanup will retry");
                    continue;
                }
                let ctx = Context {
                    account: account.clone(),
                    region: region.clone(),
                    endpoint: String::new(),
                    identity: None,
                    access_key: account.clone(),
                };
                let remote = if let Some(owner) = internal["networkOwner"].as_str() {
                    #[cfg(feature = "discovery")]
                    {
                        match self.services.as_ref() {
                            Some(services) => super::network::release(services, &ctx, owner).await,
                            None => Err(Error::new(
                                "ServiceDisabled",
                                "Restore discovery to release the EKS network",
                            )),
                        }
                    }
                    #[cfg(not(feature = "discovery"))]
                    {
                        let _ = owner;
                        Err(Error::new(
                            "ServiceDisabled",
                            "Restore discovery to release the EKS network",
                        ))
                    }
                } else {
                    Ok(())
                };
                let mut db = self.store.lock()?;
                let tx = db.transaction()?;
                let removed = remote.and_then(|()| {
                    if internal.get("networkOwner").is_some() {
                        Ok(())
                    } else {
                        super::security::remove(&tx, &ctx, &doc, &internal)
                    }
                });
                if let Err(error) = removed {
                    tracing::warn!(%error,%name,"EKS security group cleanup will retry");
                    tx.rollback()?;
                    db.execute("UPDATE eks_clusters SET document=json_set(document,'$.health.issues',json(?1)) WHERE account=?2 AND region=?3 AND name=?4 AND json_extract(internal,'$.id')=?5",params![json!([{"code":if error.code == "DependencyViolation" {"ConfigurationConflict"} else {"InternalFailure"},"message":error.message,"resourceIds":[doc["resourcesVpcConfig"]["clusterSecurityGroupId"]]}]).to_string(),account,region,name,internal["id"].as_str()])?;
                    continue;
                }
                tx.execute(
                    "DELETE FROM eks_networks WHERE id=?1",
                    [internal["networkOwner"].as_str()],
                )?;
                tx.execute("DELETE FROM eks_clusters WHERE account=?1 AND region=?2 AND name=?3 AND json_extract(internal,'$.id')=?4 AND json_extract(document,'$.status')='DELETING'",params![account,region,name,internal["id"].as_str()])?;
                tx.commit()?;
                continue;
            }
            match self.prepare(&account, &region, &doc, &mut internal).await {
                Ok(Some((config, keys))) => {
                    let ctx = Context {
                        account: account.clone(),
                        region: region.clone(),
                        endpoint: String::new(),
                        identity: None,
                        access_key: account.clone(),
                    };
                    if let Err(error) = self.reconcile_nodegroups(&ctx, &internal, &config).await {
                        tracing::warn!(%error,%name,"EKS node groups will retry");
                    }
                    // Merge only runtime fields, preserving concurrent tags, deletion and updates.
                    self.store.lock()?.execute("UPDATE eks_clusters SET document=json_set(document,'$.status','ACTIVE','$.endpoint',?1,'$.certificateAuthority',json(?2),'$.health.issues',json('[]'),'$.identity.oidc.issuer',?1),internal=json_set(internal,'$.kubeconfig',json(?3),'$.oidcKeys',json(?8)) WHERE account=?4 AND region=?5 AND name=?6 AND json_extract(internal,'$.id')=?7 AND json_extract(document,'$.status') IN ('CREATING','ACTIVE')",params![config["clusters"][0]["cluster"]["server"].as_str(),json!({"data":config["clusters"][0]["cluster"]["certificate-authority-data"]}).to_string(),config.to_string(),account,region,name,internal["id"].as_str(),keys.to_string()])?;
                    let db = self.store.lock()?;
                    let current: String = db.query_row("SELECT document FROM eks_clusters WHERE account=?1 AND region=?2 AND name=?3 AND json_extract(internal,'$.id')=?4",params![account,region,name,internal["id"].as_str()],|r|r.get(0))?;
                    let current: Value = serde_json::from_str(&current)?;
                    if current["status"] == "ACTIVE" && current["logging"] == doc["logging"] {
                        db.execute("UPDATE eks_updates SET document=json_set(document,'$.status','Successful') WHERE account=?1 AND region=?2 AND cluster=?3 AND json_extract(document,'$.type')='LoggingUpdate' AND json_extract(document,'$.status')='InProgress'",params![account,region,name])?;
                    }
                }
                Ok(None) => {
                    self.store.lock()?.execute("UPDATE eks_clusters SET document=json_set(document,'$.health.issues',json(?1)) WHERE account=?2 AND region=?3 AND name=?4 AND json_extract(internal,'$.id')=?5 AND json_extract(document,'$.status')='ACTIVE'",params![json!([{"code":"ClusterUnreachable","message":"Kubernetes API or controllers are not ready"}]).to_string(),account,region,name,internal["id"].as_str()])?;
                }
                Err(error) => {
                    tracing::warn!(%error,%name,"EKS runtime reconciliation failed");
                    self.store.lock()?.execute("UPDATE eks_clusters SET document=json_set(document,'$.status',CASE WHEN json_extract(document,'$.status')='CREATING' THEN 'FAILED' ELSE 'ACTIVE' END,'$.health.issues',json(?1)) WHERE account=?2 AND region=?3 AND name=?4 AND json_extract(internal,'$.id')=?5 AND json_extract(document,'$.status') IN ('CREATING','ACTIVE')",params![json!([{"code":"InternalFailure","message":error.message}]).to_string(),account,region,name,internal["id"].as_str()])?;
                }
            }
        }
        Ok(())
    }
    /// Local-only admin kubeconfig, with the same account/region selection as AWS APIs.
    pub fn kubeconfig(&self, ctx: &Context, name: &str) -> Result<Value, Error> {
        let (doc, internal) = cluster(&*self.store.lock()?, ctx, name)?;
        if doc["status"] != "ACTIVE" {
            return Err(in_use("Cluster is not active"));
        }
        Ok(internal["kubeconfig"].clone())
    }
}

pub(super) fn client(config: &Value) -> Result<reqwest::Client, Error> {
    let pem = |key: &str| -> Result<Vec<u8>, Error> {
        STANDARD
            .decode(required(&config["users"][0]["user"], key)?)
            .map_err(|_| Error::internal("Invalid k3s client certificate"))
    };
    let mut identity = pem("client-certificate-data")?;
    identity.extend(pem("client-key-data")?);
    let ca = STANDARD
        .decode(required(
            &config["clusters"][0]["cluster"],
            "certificate-authority-data",
        )?)
        .map_err(|_| Error::internal("Invalid k3s CA"))?;
    reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .add_root_certificate(
            reqwest::Certificate::from_pem(&ca).map_err(|e| Error::internal(e.to_string()))?,
        )
        .identity(
            reqwest::Identity::from_pem(&identity).map_err(|e| Error::internal(e.to_string()))?,
        )
        .build()
        .map_err(|e| Error::internal(e.to_string()))
}
