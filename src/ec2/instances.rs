use super::*;
use aws_mock::ec2_catalog::{
    instance_attributes as attributes, qmp, save_instance_attributes as save_attributes,
};
pub(super) mod credits;
pub(super) mod hostnames;
mod images;
mod launch_data;
pub(super) mod maintenance;
mod requirements;
mod snapshots;
#[cfg(any(feature = "logs", feature = "discovery"))]
mod logging;
use aws_mock::ec2_catalog::types;
mod volumes;
use base64::Engine;
use sha2::Digest;
use std::{
    collections::{BTreeSet, HashMap},
    fs,
    io::Read,
    path::PathBuf,
    process::Stdio,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::{
    net::TcpStream,
    process::{Child, Command},
};

pub struct Instances {
    pub(super) generation: String,
    qemu: PathBuf,
    qemu_img: PathBuf,
    images: HashMap<String, PathBuf>,
    root: PathBuf,
    children: Mutex<HashMap<String, Vm>>,
    pub(super) network: super::network::Network,
    copies: Mutex<HashMap<String, Child>>,
}

struct Vm {
    child: Child,
    _network: super::network::Link,
}

impl Instances {
    pub fn new(
        qemu: PathBuf,
        qemu_img: PathBuf,
        images: Vec<String>,
        root: PathBuf,
        store: Arc<aws_mock::Store>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        fs::create_dir_all(&root)?;
        let mut mapped = HashMap::new();
        for image in images {
            let (id, path) = image
                .split_once('=')
                .ok_or("--ec2-image requires AMI_ID=PATH")?;
            if !id.strip_prefix("ami-").is_some_and(|suffix| {
                matches!(suffix.len(), 8 | 17) && suffix.bytes().all(|b| b.is_ascii_hexdigit())
            }) {
                return Err("Invalid AMI ID in --ec2-image".into());
            }
            let path = fs::canonicalize(path)?;
            if !path.is_file() {
                return Err("EC2 image must be a file".into());
            }
            if mapped.insert(id.to_owned(), path).is_some() {
                return Err("Duplicate EC2 image mapping".into());
            }
        }
        {
            // Runtime mappings are process configuration, not persistent AWS resources.
            // Share their IDs with SSM image validation and alias resolution.
            let db = store.lock()?;
            db.execute_batch("CREATE TEMP TABLE ec2_mapped_images(id TEXT PRIMARY KEY)")?;
            for id in mapped.keys() {
                db.execute("INSERT INTO temp.ec2_mapped_images(id) VALUES(?1)", [id])?;
            }
        }
        Ok(Self {
            generation: uuid::Uuid::new_v4().to_string(),
            qemu,
            qemu_img,
            images: mapped,
            root: fs::canonicalize(root)?,
            children: Mutex::new(HashMap::new()),
            network: super::network::Network::new(store),
            copies: Mutex::new(HashMap::new()),
        })
    }

    fn directory(&self, id: &str) -> PathBuf {
        self.root.join(id)
    }

    fn console_path(&self, id: &str) -> PathBuf {
        let current = self.directory(id).join("console.log");
        if current.exists() {
            current
        } else {
            self.root
                .with_extension("ec2-logs")
                .join(format!("{id}.log"))
        }
    }

    fn archive_console(&self, instance: &str) -> Result<(), Error> {
        let current = self.directory(instance).join("console.log");
        if current.exists() {
            let archive = self.root.with_extension("ec2-logs");
            fs::create_dir_all(&archive).map_err(runtime_error)?;
            fs::rename(current, archive.join(format!("{instance}.log"))).map_err(runtime_error)?;
        }
        Ok(())
    }

    async fn prepare_disk(&self, id: &str, image: &str, size: u64) -> Result<(), Error> {
        let root = self.directory(id);
        fs::create_dir_all(&root).map_err(runtime_error)?;
        let disk = root.join("root.qcow2");
        if disk.exists() {
            return Ok(());
        }
        let source = self.images.get(image).ok_or_else(|| {
            Error::new(
                "InvalidAMIID.NotFound",
                "Map the requested AMI to a local cloud image with --ec2-image AMI_ID=PATH",
            )
        })?;
        let info = Command::new(&self.qemu_img)
            .args(["info", "--output=json"])
            .arg(source)
            .output()
            .await
            .map_err(runtime_error)?;
        if !info.status.success() {
            return Err(runtime_error(String::from_utf8_lossy(&info.stderr)));
        }
        let info: Value = serde_json::from_slice(&info.stdout)?;
        if info["format"] != "qcow2" {
            return Err(invalid("The mapped image must use qcow2 format"));
        }
        if info["virtual-size"]
            .as_u64()
            .is_none_or(|bytes| bytes > size * 1024 * 1024 * 1024)
        {
            return Err(invalid("Root volume is smaller than the mapped image"));
        }
        let result = Command::new(&self.qemu_img)
            .args(["create", "-f", "qcow2", "-F", "qcow2", "-b"])
            .arg(source)
            .arg(disk)
            .arg(format!("{size}G"))
            .output()
            .await
            .map_err(runtime_error)?;
        if !result.status.success() {
            return Err(runtime_error(String::from_utf8_lossy(&result.stderr)));
        }
        Ok(())
    }

    async fn start(
        &self,
        app: &App,
        ctx: &Context,
        instance: &Value,
        attrs: &Value,
    ) -> Result<(), Error> {
        let api_address = app.api_address;
        let id = text(instance, "instanceId");
        let directory = self.directory(id);
        let port = attrs["qmpPort"]
            .as_u64()
            .ok_or_else(|| Error::internal("Missing VM control port"))? as u16;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        // A broker/VM parent-death signal is asynchronous: wait for an old VM to
        // release its control port before reusing the disk after an emulator crash.
        while TcpStream::connect(("127.0.0.1", port)).await.is_ok() {
            if tokio::time::Instant::now() >= deadline {
                return Err(runtime_error("Previous VM has not stopped"));
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let log = fs::File::options()
            .create(true)
            .append(true)
            .open(directory.join("qemu.log"))
            .map_err(runtime_error)?;
        let mut net = format!(
            "user,id=net0,ipv6=off,net={},host={},dns={},dhcpstart={}",
            text(attrs, "network"),
            text(attrs, "gateway"),
            text(attrs, "dns"),
            text(instance, "privateIpAddress")
        );
        for port in attrs["ports"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_u64)
        {
            net.push_str(&format!(
                ",hostfwd=tcp:{}:{port}-:{port}",
                text(attrs, "localAddress")
            ));
        }
        for rule in attrs["secondaryForwards"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
        {
            net.push_str(&format!(",hostfwd={rule}"));
        }
        // QEMU's virtual gateway aliases host loopback. With an explicit host
        // interface, fetch cloud-init from that interface instead.
        let seed_host = if api_address.ip().is_loopback() || api_address.ip().is_unspecified() {
            text(attrs, "gateway").parse().map_err(runtime_error)?
        } else {
            api_address.ip()
        };
        let seed_address = std::net::SocketAddr::new(seed_host, api_address.port());
        let block = json!({"driver":"qcow2","node-name":"root","file":{"driver":"file","filename":directory.join("root.qcow2")}});
        let kind = types::get(text(instance, "instanceType"))
            .ok_or_else(|| Error::unsupported("Instance type"))?;
        let cpu = types::options(
            &instance["cpuOptions"],
            &json!({}),
            "CpuOptions.",
            Some(kind),
        )?;
        let cores = cpu["coreCount"].as_u64().expect("validated cores");
        let threads = cpu["threadsPerCore"].as_u64().expect("validated threads");
        let mut command = Command::new(&self.qemu);
        command
            .kill_on_drop(true)
            .args([
                "-accel",
                "tcg,thread=multi",
                "-machine",
                "q35",
                "-cpu",
                // TCG cannot expose AMD topoext; Intel topology leaves describe SMT.
                "max,vendor=GenuineIntel",
                "-smp",
                &format!(
                    "{},sockets=1,cores={},threads={}",
                    cores * threads,
                    cores,
                    threads
                ),
                "-m",
                &kind.memory.to_string(),
                "-display",
                "none",
                "-vga",
                "none",
                "-monitor",
                "none",
                "-serial",
                "chardev:console",
                "-chardev",
            ])
            .arg(format!(
                "file,id=console,path={},append=on",
                directory
                    .join("console.log")
                    .display()
                    .to_string()
                    .replace(',', ",,")
            ))
            .arg("-qmp")
            .arg(format!("tcp:127.0.0.1:{port},server=on,wait=off"))
            .arg("-blockdev")
            .arg(block.to_string())
            .args([
                "-device",
                "virtio-blk-pci,drive=root,bootindex=1",
                "-netdev",
            ])
            .arg(net)
            .arg("-device")
            .arg(format!(
                "virtio-net-pci,netdev=net0,romfile=,mac={}",
                text(&instance["networkInterfaceSet"][0], "macAddress")
            ))
            .arg("-smbios")
            .arg(format!(
                "type=1,serial=ds=nocloud-net;s=http://{seed_address}/__aws_mock/ec2/{id}/{}/",
                text(attrs, "seedToken")
            ))
            .stdin(Stdio::null())
            .stdout(log.try_clone().map_err(runtime_error)?)
            .stderr(log);
        volumes::add_devices(app, ctx, instance, &mut command)?;
        #[cfg(target_os = "linux")]
        terminate_with_parent(&mut command);
        let vpc = load(
            &*app.store.lock()?,
            ctx,
            "vpc",
            required(instance, "vpcId")?,
        )?;
        let network = self
            .network
            .connect(ctx, instance, attrs, &vpc, seed_host, &mut command)
            .await?;
        let mut child = command.spawn().map_err(runtime_error)?;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        loop {
            if let Some(status) = child.try_wait().map_err(runtime_error)? {
                let mut diagnostic = Vec::new();
                if let Ok(log) = fs::File::open(directory.join("qemu.log")) {
                    let _ = log.take(4096).read_to_end(&mut diagnostic);
                }
                // Failed launches remove their directory; retain the reason in the API error.
                return Err(runtime_error(format!(
                    "QEMU exited ({status}): {}",
                    String::from_utf8_lossy(&diagnostic).trim()
                )));
            }
            if qmp(port, json!({"execute":"query-status"})).await.is_ok() {
                break;
            }
            if tokio::time::Instant::now() >= deadline {
                let _ = child.kill().await;
                return Err(runtime_error("QEMU control endpoint did not become ready"));
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        self.children
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(
                id.to_owned(),
                Vm {
                    child,
                    _network: network,
                },
            );
        Ok(())
    }

    async fn stop(&self, id: &str, attrs: &Value, graceful: bool) {
        let child = self
            .children
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(id);
        if let Some(mut vm) = child {
            let child = &mut vm.child;
            if graceful {
                let _ = qmp(
                    attrs["qmpPort"].as_u64().unwrap_or(0) as u16,
                    json!({"execute":"system_powerdown"}),
                )
                .await;
                if tokio::time::timeout(Duration::from_secs(30), child.wait())
                    .await
                    .is_ok()
                {
                    return;
                }
            }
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
    }

    pub async fn stop_all(&self) {
        let copies = std::mem::take(
            &mut *self
                .copies
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        for (_, mut child) in copies {
            let _ = child.kill().await;
        }
        let children = std::mem::take(
            &mut *self
                .children
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        for (_, mut vm) in children {
            let child = &mut vm.child;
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
    }
}

fn runtime_error(error: impl std::fmt::Display) -> Error {
    Error::internal(error.to_string())
}

#[cfg(target_os = "linux")]
fn terminate_with_parent(command: &mut Command) {
    use std::os::unix::process::CommandExt;
    let parent = nix::unistd::getpid();
    // Only async-signal-safe syscalls execute between fork and exec.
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

fn type_page(
    input: &Value,
    scope: String,
    limit: usize,
    key: &str,
    items: &[Value],
) -> Result<Value, Error> {
    let offset = if let Some(token) = input.get("NextToken") {
        let bad = || invalid("Invalid NextToken for these instance types");
        let token = token
            .as_str()
            .filter(|token| token.len() <= 4096)
            .ok_or_else(bad)?;
        let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(token)
            .map_err(|_| bad())?;
        let cursor: Value = serde_json::from_slice(&bytes).map_err(|_| bad())?;
        let offset = cursor["offset"]
            .as_u64()
            .and_then(|offset| usize::try_from(offset).ok())
            .ok_or_else(bad)?;
        if cursor["scope"] != scope || offset == 0 || offset >= items.len() {
            return Err(bad());
        }
        offset
    } else {
        0
    };
    let end = (offset + limit).min(items.len());
    let mut result = json!({(key):items[offset..end]});
    if end < items.len() {
        result["nextToken"] = json!(
            base64::engine::general_purpose::URL_SAFE_NO_PAD
                .encode(json!({"scope":scope,"offset":end}).to_string())
        );
    }
    Ok(result)
}

pub fn handles(action: &str) -> bool {
    super::metadata::handles(action)
        || volumes::handles(action)
        || snapshots::handles(action)
        || images::handles(action)
        || matches!(
            action,
            "RunInstances"
                | "DescribeInstances"
                | "StartInstances"
                | "StopInstances"
                | "RebootInstances"
                | "TerminateInstances"
                | "DescribeInstanceAttribute"
                | "ModifyInstanceAttribute"
                | "ModifyInstanceCapacityReservationAttributes"
                | "GetLaunchTemplateData"
                | "ModifyPrivateDnsNameOptions"
                | "ModifyInstanceMaintenanceOptions"
                | "ModifyInstanceEventStartTime"
                | "ModifyInstanceCpuOptions"
                | "MonitorInstances"
                | "UnmonitorInstances"
                | "DescribeInstanceStatus"
                | "DescribeInstanceCreditSpecifications"
                | "ModifyInstanceCreditSpecification"
                | "GetDefaultCreditSpecification"
                | "ModifyDefaultCreditSpecification"
                | "GetConsoleOutput"
                | "GetInstanceTypesFromInstanceRequirements"
                | "DescribeInstanceTypes"
                | "DescribeInstanceTypeOfferings"
                | "DescribeVolumes"
        )
}

fn state(code: u32, name: &str) -> Value {
    json!({"code":code,"name":name})
}

// Called inside the launch transaction: saving the instance reserves its address.
// Host forwards share one namespace across accounts, regions and private guests.
pub(super) fn allocate_local_address(db: &Connection, start: u32) -> Result<String, Error> {
    let mut statement = db.prepare("SELECT json_extract(attributes,'$.localAddress') FROM ec2_resources WHERE kind='instance' AND json_extract(document,'$.instanceState.name') IS NOT 'terminated' AND json_type(attributes,'$.localAddress')='text'")?;
    let used = statement
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<Result<std::collections::HashSet<_>, _>>()?;
    const CAPACITY: u32 = 64 * 256 * 254;
    let start = start % CAPACITY;
    for offset in 0..CAPACITY {
        let index = (start + offset) % CAPACITY;
        let address = format!(
            "127.{}.{}.{}",
            64 + index / (256 * 254),
            index / 254 % 256,
            1 + index % 254
        );
        if !used.contains(&address) {
            return Ok(address);
        }
    }
    Err(Error::new(
        "InsufficientAddressCapacity",
        "The local instance address pool is exhausted",
    ))
}

pub(super) fn public_ports(
    db: &Connection,
    ctx: &Context,
    interface: &Value,
) -> Result<BTreeSet<u64>, Error> {
    let mut ports = BTreeSet::new();
    for rule in list(db, ctx, "security-group-rule")? {
        if rule["isEgress"] != false
            || !interface["groupSet"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|g| g["groupId"] == rule["groupId"])
            || !matches!(text(&rule, "ipProtocol"), "tcp" | "6")
        {
            continue;
        }
        if let (Some(from), Some(to)) = (rule["fromPort"].as_u64(), rule["toPort"].as_u64()) {
            if from == 0 || to < from || to > 65535 || to - from > 127 {
                return Err(Error::unsupported(
                    "Publishing TCP port ranges larger than 128 ports",
                ));
            }
            ports.extend(from..=to);
        }
    }
    Ok(ports)
}

pub async fn handle(
    app: &Arc<App>,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "GetConsoleOutput" {
        let id = required(input, "InstanceId")?;
        let (instance,attrs) = {
            let db=app.store.lock()?;
            (load(&db,ctx,"instance",id)?,attributes(&db,ctx,id)?)
        };
        if attrs["runtime"] == "eks" && attrs["eksOwner"] == "remote" {
            let output=if instance["instanceState"]["name"]=="terminated" { json!("") } else {
                app.services.as_ref().ok_or_else(||Error::new("ServiceDisabled","Restore discovery for the EKS worker runtime"))?
                    .json(ctx,"eks","AwsEmulatedEks.GetWorkerConsole",&json!({"owner":attrs["groupId"],"node":attrs["nodeId"],"instanceId":id})).await?["output"].clone()
            };
            return Ok(json!({"instanceId":id,"timestamp":chrono::Utc::now().to_rfc3339(),"output":output}));
        }
        #[cfg(feature = "eks")]
        if attrs["runtime"] == "eks" {
            let content=app.clusters.worker_console(ctx,id).await?;
            return Ok(json!({"instanceId":id,"timestamp":chrono::Utc::now().to_rfc3339(),"output":base64::engine::general_purpose::STANDARD.encode(content)}));
        }
    }
    match action {
        action if images::handles(action) => images::handle(app, ctx, action, input).await,
        action if snapshots::handles(action) => snapshots::handle(app, ctx, action, input).await,
        action if volumes::handles(action) => volumes::handle(app, ctx, action, input).await,
        "RunInstances" => run(app, ctx, input).await,
        "ModifyInstanceCapacityReservationAttributes" => super::reservations::modify_instance(app, ctx, input).await,
        "AssociateIamInstanceProfile"
        | "ReplaceIamInstanceProfileAssociation"
        | "DisassociateIamInstanceProfile" => {
            super::metadata::control_discovered(app, ctx, action, input).await
        }
        "ModifyInstanceAttribute"
        | "ModifyPrivateDnsNameOptions"
        | "ModifyInstanceMaintenanceOptions"
        | "ModifyInstanceEventStartTime"
        | "ModifyInstanceCpuOptions"
        | "ModifyInstanceCreditSpecification"
        | "ModifyDefaultCreditSpecification"
        | "MonitorInstances"
        | "UnmonitorInstances" => {
            let _operation = app.store.ec2_operations.lock().await;
            read_or_modify(app, ctx, action, input)
        }
        "StartInstances" | "StopInstances" | "TerminateInstances" | "RebootInstances" => {
            transition(app, ctx, action, input).await
        }
        _ => read_or_modify(app, ctx, action, input),
    }
}

async fn run(app: &Arc<App>, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let _operation = app.store.ec2_operations.lock().await;
    {
        let mut db = app.store.lock()?;
        let tx = db.transaction()?;
        super::reservations::refresh(&tx, ctx)?;
        tx.commit()?;
    }
    let normalized = |input: &Value| -> Value {
        Value::Object(
            input
                .as_object()
                .into_iter()
                .flatten()
                .filter(|(key, _)| {
                    !matches!(
                        key.as_str(),
                        "Action"
                            | "Version"
                            | "Signature"
                            | "SignatureMethod"
                            | "SignatureVersion"
                            | "AWSAccessKeyId"
                            | "SecurityToken"
                            | "Timestamp"
                            | "Expires"
                    ) && !key.starts_with("X-Amz-")
                })
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect(),
        )
    };
    let request = normalized(input);
    let input = &request;
    let (resolved, template) = {
        let db = app.store.lock()?;
        if let Some(token) = input["ClientToken"].as_str() {
            let mut stmt = db.prepare("SELECT document,attributes FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='instance' AND json_extract(attributes,'$.clientToken')=?3 ORDER BY COALESCE(json_extract(document,'$.amiLaunchIndex'),0),id")?;
            let rows = stmt
                .query_map(params![ctx.account, ctx.region, token], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            let mut instances = Vec::new();
            for (document, attrs) in rows {
                let attrs: Value = serde_json::from_str(&attrs)?;
                if normalized(&attrs["request"]) != request {
                    return Err(Error::new(
                        "IdempotentParameterMismatch",
                        "Client token was used with different parameters",
                    ));
                }
                let mut instance: Value = serde_json::from_str(&document)?;
                instance["enclaveOptions"] = json!({"enabled":false});
                maintenance::defaults(&mut instance);
                aws_mock::ec2_catalog::refresh_dns(&db, ctx, "instance", &mut instance)?;
                aws_mock::ec2_catalog::ipv6::refresh_primary_ipv6(&mut instance);
                instances.push(instance);
            }
            if !instances.is_empty() {
                return Ok(
                    json!({"reservationId":instances[0]["reservationId"],"ownerId":ctx.account,"instancesSet":instances}),
                );
            }
        }
        super::templates::resolve(&db, ctx, input)?
    };
    launch(app, ctx, &request, resolved, template, None).await
}

// Fleet admission owns ec2_operations and persists member ownership with the instance.
pub(super) async fn run_fleet(
    app: &Arc<App>,
    ctx: &Context,
    fleet: &str,
    index: usize,
    plan: &Value,
) -> Result<Value, Error> {
    let existing = {
        let db = app.store.lock()?;
        db.query_row("SELECT document,attributes FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='instance' AND json_extract(attributes,'$.fleetId')=?3 AND json_extract(attributes,'$.fleetIndex')=?4",
            params![ctx.account,ctx.region,fleet,index as i64], |row| Ok((row.get::<_,String>(0)?,row.get::<_,String>(1)?))).optional()?
    };
    if let Some((instance, attrs)) = existing {
        let instance: Value = serde_json::from_str(&instance)?;
        let attrs: Value = serde_json::from_str(&attrs)?;
        if !matches!(
            instance["instanceState"]["name"].as_str(),
            Some("pending" | "running")
        ) {
            return Err(Error::new(
                "IncorrectInstanceState",
                "A fleet member failed during launch",
            ));
        }
        return complete_launch(app, ctx, instance, &attrs).await;
    }
    let result = launch(
        app,
        ctx,
        &plan["request"],
        plan["request"].clone(),
        Some(plan["template"].clone()),
        Some((
            fleet,
            index,
            plan["lifecycle"].as_str().unwrap_or("on-demand"),
        )),
    )
    .await?;
    Ok(result["instancesSet"][0].clone())
}

async fn launch(
    app: &Arc<App>,
    ctx: &Context,
    request: &Value,
    resolved: Value,
    template: Option<Value>,
    fleet: Option<(&str, usize, &str)>,
) -> Result<Value, Error> {
    let (resolved, image_settings) = images::launch(app, ctx, resolved).await?;
    let input = &resolved;
    let image = required(input, "ImageId")?;
    let count = |key: &str| -> Result<usize, Error> {
        input[key]
            .as_str()
            .unwrap_or("1")
            .parse::<usize>()
            .ok()
            .filter(|n| (1..=1000).contains(n))
            .ok_or_else(|| invalid(&format!("{key} must be between 1 and 1000")))
    };
    let minimum = count("MinCount")?;
    let maximum = count("MaxCount")?;
    if minimum > maximum {
        return Err(invalid("MinCount cannot exceed MaxCount"));
    }
    if maximum > 1
        && input.as_object().into_iter().flatten().any(|(key, _)| {
            key == "PrivateIpAddress"
                || key.ends_with(".PrivateIpAddress")
                || key.ends_with(".Ipv6Address")
                || key.ends_with(".Ipv6Prefix")
                || key.ends_with(".NetworkInterfaceId")
        })
    {
        return Err(Error::new(
            "InvalidParameterCombination",
            "Explicit network interfaces and IP addresses require MaxCount=1",
        ));
    }
    let instance_type = input["InstanceType"].as_str().unwrap_or("t3.micro");
    let kind = types::get(instance_type).ok_or_else(|| {
        Error::unsupported("Instance type; use DescribeInstanceTypes for the local catalog")
    })?;
    let cpu = types::options(&Value::Null, input, "CpuOptions.", Some(kind))?;
    let credits = credits::launch(input, Some(instance_type))?;
    let maintenance = maintenance::launch(input)?;
    let capacity = super::reservations::specification(input)?;
    let capacity_group =
        super::reservations::group_members(app, ctx, &capacity, None, true).await?;
    let primary_ipv6 = input["EnablePrimaryIpv6"]
        .as_str()
        .map(boolean)
        .transpose()?;
    for field in ["Ipv6Prefix", "InstanceMarketOptions."] {
        if input
            .as_object()
            .into_iter()
            .flatten()
            .any(|(key, _)| key.starts_with(field))
        {
            return Err(Error::unsupported(field));
        }
    }
    for field in ["HibernationOptions.Configured", "EnclaveOptions.Enabled"] {
        if input[field] == "true" {
            return Err(Error::unsupported(field));
        }
    }
    if input["Placement.Tenancy"]
        .as_str()
        .is_some_and(|value| value != "default")
    {
        return Err(Error::unsupported("Dedicated instance tenancy"));
    }
    if input["InstanceInitiatedShutdownBehavior"]
        .as_str()
        .is_some_and(|value| !value.is_empty() && value != "stop")
    {
        return Err(Error::unsupported("Instance-initiated termination"));
    }
    if input
        .as_object()
        .expect("instance input")
        .keys()
        .any(|key| key.starts_with("Monitoring.") && key != "Monitoring.Enabled")
    {
        return Err(Error::unsupported("EC2 metric categories"));
    }
    let monitoring = input["Monitoring.Enabled"]
        .as_str()
        .map(boolean)
        .transpose()?
        .unwrap_or(false);
    let user_data = base64::engine::general_purpose::STANDARD
        .decode(input["UserData"].as_str().unwrap_or_default())
        .map_err(|_| invalid("Invalid base64 user data"))?;
    let user_data = String::from_utf8(user_data).map_err(|_| invalid("User data must be UTF-8"))?;
    let profile = super::metadata::prepare(app, ctx, input, None).await?;
    let admitted = {
        let mut db = app.store.lock()?;
        let mut transaction = db.transaction()?;
        let reservation = new_id("r");
        let mut admitted = Vec::new();
        // Keep the chosen QMP ports reserved throughout batch admission.
        let mut listeners = Vec::new();
        for index in 0..maximum {
            let tx = transaction.savepoint()?;
            let result = (|| -> Result<(Value, Value), Error> {
                let key_pair = input["KeyName"]
                    .as_str()
                    .map(|name| super::keypairs::by_name(&tx, ctx, name))
                    .transpose()?;
                let interfaces = indexed(input, "NetworkInterface");
                if interfaces.len() > 1 {
                    return Err(Error::unsupported("Multiple instance network interfaces"));
                }
                let spec = interfaces.first();
                if spec.is_some()
                    && (input.get("SubnetId").is_some()
                        || !values(input, "SecurityGroupId").is_empty()
                        || !values(input, "SecurityGroup").is_empty()
                        || input
                            .as_object()
                            .into_iter()
                            .flatten()
                            .any(|(key, _)| key.starts_with("Ipv6")))
                {
                    return Err(Error::new(
                        "InvalidParameterCombination",
                        "Specify subnet and security groups on the network interface",
                    ));
                }
                if spec.is_some_and(|s| text(s, "DeviceIndex") != "0") {
                    return Err(invalid(
                        "Primary network interface DeviceIndex must be zero",
                    ));
                }
                if spec.is_some_and(|spec| {
                    spec.get("NetworkInterfaceId").is_some()
                        && spec
                            .as_object()
                            .into_iter()
                            .flatten()
                            .any(|(key, _)| key.starts_with("ConnectionTracking"))
                }) {
                    return Err(Error::unsupported(
                        "Launch-time connection tracking changes to existing interfaces; use ModifyNetworkInterfaceAttribute",
                    ));
                }
                let (mut interface, created) = if let Some(id) =
                    spec.and_then(|s| s["NetworkInterfaceId"].as_str())
                {
                    if spec.is_some_and(|s| {
                        s.as_object()
                            .into_iter()
                            .flatten()
                            .any(|(key, _)| key.starts_with("Ipv6"))
                    }) {
                        return Err(Error::new(
                            "InvalidParameterCombination",
                            "Assign IPv6 addresses on the existing interface before launch",
                        ));
                    }
                    let mut interface = load(&tx, ctx, "network-interface", id)?;
                    if interface["status"] != "available" {
                        return Err(Error::new(
                            "InvalidNetworkInterface.InUse",
                            "Network interface is already attached",
                        ));
                    }
                    let enable = spec
                        .and_then(|s| s["PrimaryIpv6"].as_str())
                        .map(boolean)
                        .transpose()?;
                    aws_mock::ec2_catalog::ipv6::apply_primary_ipv6(
                        &mut interface,
                        primary_ipv6.or(enable),
                        None,
                    )?;
                    (interface, false)
                } else {
                    let mut interface_input = spec.cloned().unwrap_or_else(|| input.clone());
                    if let Some(value) = interface_input.as_object_mut().expect("interface").remove("PrimaryIpv6") {
                        interface_input["EnablePrimaryIpv6"] = value;
                    }
                    if let Some(value) = input.get("EnablePrimaryIpv6") {
                        interface_input["EnablePrimaryIpv6"] = value.clone();
                    }
                    for (key, value) in input.as_object().into_iter().flatten() {
                        if key.starts_with("TagSpecification.") {
                            interface_input[key] = value.clone();
                        }
                    }
                    if let Some(spec) = spec {
                        for (index, group) in values(spec, "SecurityGroupId").iter().enumerate() {
                            interface_input[format!("SecurityGroupId.{}", index + 1)] =
                                json!(group);
                        }
                    }
                    if interface_input.get("SubnetId").is_none() {
                        interface_input["SubnetId"] =
                            super::defaults::subnet(&tx, ctx, input)?["subnetId"].clone();
                    }
                    let names = values(input, "SecurityGroup");
                    if !names.is_empty() {
                        if !values(input, "SecurityGroupId").is_empty() {
                            return Err(Error::new(
                                "InvalidParameterCombination",
                                "Specify security group names or IDs, not both",
                            ));
                        }
                        let subnet =
                            load(&tx, ctx, "subnet", required(&interface_input, "SubnetId")?)?;
                        let vpc = load(&tx, ctx, "vpc", text(&subnet, "vpcId"))?;
                        if vpc["isDefault"] != true {
                            return Err(invalid("Security group names require a default VPC"));
                        }
                        for (index, name) in names.iter().enumerate() {
                            interface_input[format!("SecurityGroupId.{}", index + 1)] = json!(
                                super::defaults::group(&tx, ctx, &json!({"GroupName":name}))?
                            );
                        }
                    }
                    for field in [
                        "AssociatePublicIpAddress",
                        "DeviceIndex",
                        "DeleteOnTermination",
                    ] {
                        interface_input
                            .as_object_mut()
                            .expect("network interface request")
                            .remove(field);
                    }
                    (create_interface(&tx, ctx, &interface_input)?, true)
                };
                if !kind.supports_prefix_delegation()
                    && interface["ipv6PrefixSet"].as_array().is_some_and(|p| !p.is_empty())
                {
                    return Err(invalid("Prefix delegation requires a Nitro instance type"));
                }
                if interface["ipv6AddressesSet"].as_array().map_or(0, Vec::len)
                    + interface["ipv6PrefixSet"].as_array().map_or(0, Vec::len)
                    > kind.ipv4 as usize
                {
                    return Err(Error::new(
                        "Ipv6AddressLimitExceeded",
                        "Interface exceeds this instance type's IPv6 address limit",
                    ));
                }
                let subnet = load(&tx, ctx, "subnet", text(&interface, "subnetId"))?;
                if input["Placement.AvailabilityZone"]
                    .as_str()
                    .is_some_and(|zone| {
                        !zone.is_empty() && zone != text(&subnet, "availabilityZone")
                    })
                {
                    return Err(Error::new(
                        "InvalidParameterCombination",
                        "Instance placement differs from its subnet",
                    ));
                }
                if input["Placement.AvailabilityZoneId"]
                    .as_str()
                    .is_some_and(|zone| {
                        !zone.is_empty() && zone != text(&subnet, "availabilityZoneId")
                    })
                {
                    return Err(Error::new(
                        "InvalidParameterCombination",
                        "Instance placement differs from its subnet",
                    ));
                }
                let id = new_id("i");
                let local_address = allocate_local_address(&tx, rand::random())?;
                if !created && spec.is_some_and(|s| s["AssociatePublicIpAddress"] == "true") {
                    return Err(invalid(
                        "Cannot automatically assign a public address to an existing interface",
                    ));
                }
                let public = spec
                    .and_then(|s| s["AssociatePublicIpAddress"].as_str())
                    .map(boolean)
                    .transpose()?
                    .unwrap_or(created && subnet["mapPublicIpOnLaunch"] == true);
                let elastic = interface["association"]["allocationId"]
                    .as_str()
                    .map(str::to_owned);
                let local_address = if elastic.is_some() {
                    required(&interface["association"], "publicIp")?.to_owned()
                } else {
                    local_address
                };
                let ports = if public || elastic.is_some() {
                    public_ports(&tx, ctx, &interface)?
                } else {
                    BTreeSet::new()
                };
                let listener = std::net::TcpListener::bind("127.0.0.1:0").map_err(runtime_error)?;
                let qmp_port = listener.local_addr().map_err(runtime_error)?.port();
                let now = chrono::Utc::now().to_rfc3339();
                let mappings = volumes::launch_mappings(
                    &tx,
                    ctx,
                    input,
                    &id,
                    text(&subnet, "availabilityZone"),
                )?;
                interface["status"] = json!("in-use");
                interface["attachment"] = json!({"attachmentId":new_id("eni-attach"),"instanceId":id,"instanceOwnerId":ctx.account,"deviceIndex":0,"networkCardIndex":0,"status":"attached","attachTime":now,"deleteOnTermination":spec.and_then(|s|s["DeleteOnTermination"].as_str()).map(boolean).transpose()?.unwrap_or(created)});
                if public && elastic.is_none() {
                    interface["association"] = json!({"publicIp":local_address,"publicDnsName":"","ipOwnerId":ctx.account});
                    aws_mock::ec2_catalog::refresh_dns(
                        &tx,
                        ctx,
                        "network-interface",
                        &mut interface,
                    )?;
                }
                save(
                    &tx,
                    ctx,
                    "network-interface",
                    text(&interface, "networkInterfaceId"),
                    &interface,
                )?;
                let mut instance = json!({"instanceId":id,"reservationId":reservation,"amiLaunchIndex":index,"imageId":image,"instanceType":instance_type,"instanceState":state(0,"pending"),"launchTime":now,"architecture":"x86_64","virtualizationType":"hvm","hypervisor":"xen","rootDeviceType":"ebs","rootDeviceName":mappings[0]["deviceName"],"subnetId":interface["subnetId"],"vpcId":interface["vpcId"],"privateIpAddress":interface["privateIpAddress"],"privateDnsName":interface["privateDnsName"],"dnsName":"","sourceDestCheck":interface["sourceDestCheck"],"ebsOptimized":false,"enaSupport":true,"placement":{"availabilityZone":subnet["availabilityZone"],"tenancy":"default"},"monitoring":{"state":if monitoring {"enabled"}else{"disabled"}},"groupSet":interface["groupSet"],"networkInterfaceSet":[interface],"blockDeviceMapping":mappings,"maintenanceOptions":maintenance,"cpuOptions":cpu,"tagSet":tags(input,"instance")?});
                aws_mock::ec2_catalog::ipv6::refresh_primary_ipv6(&mut instance);
                let dns = hostnames::launch(&subnet["privateDnsNameOptionsOnLaunch"], input)?;
                hostnames::apply(&mut instance, &ctx.region, dns);
                if fleet.is_some_and(|(_, _, lifecycle)| lifecycle == "spot") {
                    instance["instanceLifecycle"] = json!("spot");
                }
                if let Some(token) = input.get("ClientToken") {
                    instance["clientToken"] = token.clone();
                }
                instance["enclaveOptions"] = json!({"enabled":false});
                instance["enaSupport"] = image_settings["enaSupport"].clone();
                for field in ["bootMode", "sriovNetSupport"] {
                    if let Some(value) = image_settings.get(field) {
                        instance[field] = value.clone();
                    }
                }
                if let Some(key) = &key_pair {
                    instance["keyName"] = key["keyName"].clone();
                }
                if let Some(template) = &template {
                    let tags = instance["tagSet"].as_array_mut().expect("tags");
                    tags.push(
                json!({"key":"aws:ec2launchtemplate:id","value":template["launchTemplateId"]}),
            );
                    tags.push(
                        json!({"key":"aws:ec2launchtemplate:version","value":template["version"]}),
                    );
                }
                instance["metadataOptions"] =
                    super::metadata::options(&Value::Null, input, "MetadataOptions.")?;
                super::metadata::validate_tags(&instance)?;
                super::metadata::attach(&tx, ctx, &mut instance, input, profile.as_ref())?;
                if public || elastic.is_some() {
                    instance["ipAddress"] = json!(local_address);
                    aws_mock::ec2_catalog::refresh_dns(&tx, ctx, "instance", &mut instance)?;
                }
                let mut attrs = json!({"cpuOptionsSpecified":input.get("CpuOptions.CoreCount").is_some(),"createdInterfaceId":if created {interface["networkInterfaceId"].clone()} else {Value::Null},"clientToken":input["ClientToken"],"request":request,"userData":user_data,"sshPublicKey":key_pair.as_ref().map(|key| key["publicKey"].clone()),"seedToken":uuid::Uuid::new_v4().simple().to_string(),"network":subnet["cidrBlock"],"gateway":std::net::Ipv4Addr::from(u32::from(cidr(text(&subnet,"cidrBlock"))?.network())+1).to_string(),"dns":std::net::Ipv4Addr::from(u32::from(cidr(text(&subnet,"cidrBlock"))?.network())+2).to_string(),"qmpPort":qmp_port,"localAddress":local_address,"ports":ports,"disableApiTermination":input["DisableApiTermination"].as_str().map(boolean).transpose()?.unwrap_or(false),"disableApiStop":input["DisableApiStop"].as_str().map(boolean).transpose()?.unwrap_or(false),"instanceInitiatedShutdownBehavior":"stop"});
                if let Some((fleet, index, _)) = fleet {
                    attrs["fleetId"] = json!(fleet);
                    attrs["fleetIndex"] = json!(index);
                    attrs["fleetVolumeIds"] = json!(
                        instance["blockDeviceMapping"]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .map(|mapping| mapping["ebs"]["volumeId"].clone())
                            .collect::<Vec<_>>()
                    );
                }
                if let Some(owner) =
                    aws_mock::ec2_metrics::default_owner(&tx, app.services.is_some())?
                {
                    attrs["metricsOwner"] = json!(owner);
                }
                attrs["autoPublicIp"] = json!(public);
                super::addresses::bind_instance(&tx, ctx, &interface)?;
                attrs["secondaryForwards"] =
                    json!(super::addresses::secondary_forwards(&tx, ctx, &interface)?);
                attrs["dnsResolver"] = json!(true);
                let vpc = load(&tx, ctx, "vpc", text(&subnet, "vpcId"))?;
                attrs["vpcDns"] = json!(
                    std::net::Ipv4Addr::from(
                        u32::from(cidr(text(&vpc, "cidrBlock"))?.network()) + 2
                    )
                    .to_string()
                );
                attrs["cpuCredits"] = match &credits {
                    Some(credits) => json!(credits),
                    None => match credits::family(instance_type) {
                        Some(family) => json!(credits::default(&tx, ctx, family)?),
                        None => Value::Null,
                    },
                };
                if maximum > 1
                    || input
                        .as_object()
                        .expect("instance input")
                        .keys()
                        .any(|key| {
                            key.starts_with("BlockDeviceMapping.")
                                && key.ends_with(".Ebs.SnapshotId")
                        })
                {
                    attrs["asyncLaunch"] = json!(true);
                }
                instance["capacityReservationSpecification"] = capacity.clone();
                if let Some((owner, _)) = &capacity_group {
                    attrs["capacityGroupOwner"] = json!(owner);
                }
                super::reservations::acquire(&tx, ctx, &mut instance, capacity_group.as_ref())?;
                save(&tx, ctx, "instance", &id, &instance)?;
                save_attributes(&tx, ctx, &id, &attrs)?;
                listeners.push(listener);
                Ok((instance, attrs))
            })();
            match result {
                Ok(member) => {
                    tx.commit()?;
                    admitted.push(member);
                }
                Err(error)
                    if index >= minimum
                        && matches!(
                            error.code.as_str(),
                            "ReservationCapacityExceeded"
                                | "InsufficientInstanceCapacity"
                                | "InsufficientFreeAddressesInSubnet"
                        ) =>
                {
                    // Rolling back this savepoint releases only the failed member's
                    // allocations. Earlier members meet the requested minimum.
                    break;
                }
                Err(error) => return Err(error),
            }
        }
        super::reservations::refresh(&transaction, ctx)?;
        transaction.commit()?;
        admitted
    };
    let mut instances = Vec::new();
    for (instance, attrs) in admitted {
        instances.push(if attrs["asyncLaunch"] == true {
            instance
        } else {
            complete_launch(app, ctx, instance, &attrs).await?
        });
    }
    Ok(
        json!({"reservationId":instances[0]["reservationId"],"ownerId":ctx.account,"instancesSet":instances}),
    )
}

async fn complete_launch(
    app: &Arc<App>,
    ctx: &Context,
    mut instance: Value,
    attrs: &Value,
) -> Result<Value, Error> {
    let id = text(&instance, "instanceId");
    let result = async {
        let size = {
            let db = app.store.lock()?;
            let volume = text(&instance["blockDeviceMapping"][0]["ebs"], "volumeId");
            load(&db, ctx, "volume", volume)?["size"]
                .as_u64()
                .ok_or_else(|| Error::internal("Missing root volume size"))?
        };
        let image = text(&instance, "imageId");
        // A failed running-state checkpoint must not start a second QEMU process.
        let running = app
            .instances
            .children
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get_mut(id)
            .is_some_and(|vm| matches!(vm.child.try_wait(), Ok(None)));
        if !running {
            if !volumes::prepare_launch_disks(app, ctx, &instance).await? {
                return Ok(false);
            }
            app.instances.prepare_disk(id, image, size).await?;
            app.instances.start(app, ctx, &instance, attrs).await?;
        }
        Ok::<bool, Error>(true)
    }
    .await;
    if matches!(result, Ok(false)) {
        return Ok(instance);
    }
    if result.is_err() && super::fleets::owns_recovery(&*app.store.lock()?, ctx, attrs)? {
        // The fleet persists rollback and checks snapshot/image ownership before
        // cleanup. Keep its member receipt even when native startup itself fails.
        return Err(result.unwrap_err());
    }
    if result.is_err() {
        volumes::cancel_launch_disks(app, &instance).await?;
    }
    let mut db = app.store.lock()?;
    if let Err(error) = result {
        let tx = db.transaction()?;
        let id = text(&instance, "instanceId").to_owned();
        instance["stateReason"] = json!({"code":"Server.InternalError","message":error.message});
        prepare_rollback(&tx, ctx, &id, &mut instance, attrs)?;
        // Persist cleanup intent before deleting disks: a failed checkpoint must
        // resume termination, not boot a replacement for a disk already removed.
        tx.commit()?;
        let tx = db.transaction()?;
        finish_termination(app, &tx, ctx, &id, &mut instance)?;
        if attrs["asyncLaunch"] != true {
            remove(&tx, ctx, "instance", &id)?;
        }
        tx.commit()?;
        return Err(error);
    }
    instance["instanceState"] = state(16, "running");
    let tx = db.transaction()?;
    save(&tx, ctx, "instance", text(&instance, "instanceId"), &instance)?;
    super::reservations::refresh(&tx, ctx)?;
    instance = load(&tx, ctx, "instance", text(&instance, "instanceId"))?;
    tx.commit()?;
    Ok(instance)
}

// Mark only resources allocated by this launch for deletion. Caller-owned ENIs
// must survive a failed fleet, even when their normal termination flag says delete.
fn prepare_rollback(
    db: &Connection,
    ctx: &Context,
    id: &str,
    instance: &mut Value,
    attrs: &Value,
) -> Result<(), Error> {
    for mapping in instance["blockDeviceMapping"]
        .as_array_mut()
        .into_iter()
        .flatten()
    {
        mapping["ebs"]["deleteOnTermination"] = json!(
            attrs["fleetId"].is_null()
                || attrs["fleetVolumeIds"]
                    .as_array()
                    .is_some_and(|ids| ids.contains(&mapping["ebs"]["volumeId"]))
        );
    }
    // Launch failure must retain caller-owned interfaces and remove interfaces
    // allocated by this request, regardless of successful-launch termination flags.
    for interface in instance["networkInterfaceSet"]
        .as_array()
        .into_iter()
        .flatten()
    {
        let mut interface = load(
            db,
            ctx,
            "network-interface",
            text(interface, "networkInterfaceId"),
        )?;
        interface["attachment"]["deleteOnTermination"] =
            json!(attrs["createdInterfaceId"] == interface["networkInterfaceId"]);
        save(
            db,
            ctx,
            "network-interface",
            text(&interface, "networkInterfaceId"),
            &interface,
        )?;
    }
    instance["instanceState"] = state(32, "shutting-down");
    save(db, ctx, "instance", id, instance)?;
    let mut failed_attrs = attrs.clone();
    failed_attrs["disableApiTermination"] = json!(false);
    save_attributes(db, ctx, id, &failed_attrs)?;
    Ok(())
}

pub(super) async fn rollback_launch(app: &Arc<App>, ctx: &Context, id: &str) -> Result<(), Error> {
    let (instance, attrs) = {
        let mut db = app.store.lock()?;
        let tx = db.transaction()?;
        let mut instance = load(&tx, ctx, "instance", id)?;
        if instance["instanceState"]["name"] == "terminated" {
            return Ok(());
        }
        let attrs = attributes(&tx, ctx, id)?;
        images::protect_instance(&tx, ctx, id)?;
        for mapping in instance["blockDeviceMapping"]
            .as_array()
            .into_iter()
            .flatten()
        {
            snapshots::protect_volume(&tx, ctx, required(&mapping["ebs"], "volumeId")?)?;
        }
        prepare_rollback(&tx, ctx, id, &mut instance, &attrs)?;
        tx.commit()?;
        (instance, attrs)
    };
    volumes::cancel_launch_disks(app, &instance).await?;
    app.instances.stop(id, &attrs, false).await;
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    let mut instance = load(&tx, ctx, "instance", id)?;
    finish_termination(app, &tx, ctx, id, &mut instance)?;
    super::reservations::refresh(&tx, ctx)?;
    tx.commit()?;
    Ok(())
}

// Restarting an existing disk must never enter failed-new-launch cleanup.
async fn complete_start(app: &Arc<App>, ctx: &Context, mut instance: Value, attrs: &Value) -> Result<Value, Error> {
    let id = required(&instance, "instanceId")?.to_owned();
    let running = app.instances.children.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
        .get_mut(&id).is_some_and(|vm| matches!(vm.child.try_wait(), Ok(None)));
    let result = if running { Ok(()) } else { app.instances.start(app, ctx, &instance, attrs).await };
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    let mut attrs = attributes(&tx, ctx, &id)?;
    attrs.as_object_mut().expect("attributes").remove("pendingStart");
    instance["instanceState"] = if result.is_ok() { state(16, "running") } else { state(80, "stopped") };
    if let Err(error) = &result {
        instance["stateReason"] = json!({"code":"Client.InternalError","message":error.message});
    } else { instance.as_object_mut().expect("instance").remove("stateReason"); }
    save(&tx, ctx, "instance", &id, &instance)?;
    save_attributes(&tx, ctx, &id, &attrs)?;
    super::reservations::refresh(&tx, ctx)?;
    instance = load(&tx, ctx, "instance", &id)?;
    tx.commit()?;
    result?;
    Ok(instance)
}

async fn transition(
    app: &Arc<App>,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let _operation = app.store.ec2_operations.lock().await;
    transition_locked(app, ctx, action, input).await
}

pub(super) async fn transition_locked(app: &Arc<App>, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    if input["Hibernate"] == "true" || input["SkipOsShutdown"] == "true" {
        return Err(Error::unsupported(
            "Hibernation and bypassing guest shutdown",
        ));
    }
    let mut ids = values(input, "InstanceId");
    let mut seen = std::collections::BTreeSet::new();
    ids.retain(|id| seen.insert(id.clone()));
    if ids.is_empty() {
        return Err(invalid("InstanceId is required"));
    }
    let instances = {
        let db = app.store.lock()?;
        ids.iter()
            .map(|id| Ok((load(&db, ctx, "instance", id)?, attributes(&db, ctx, id)?)))
            .collect::<Result<Vec<_>, Error>>()?
    };
    for (instance, attrs) in &instances {
        if action == "StartInstances" && !matches!(instance["instanceState"]["name"].as_str(), Some("stopped" | "pending" | "running")) {
            return Err(Error::new("IncorrectInstanceState", "Wait for the instance to stop before starting it"));
        }
        if attrs["runtime"] == "eks" && !cfg!(feature = "eks")
            && !aws_mock::ec2_catalog::eks_compute::owns(&*app.store.lock()?,ctx,text(instance,"instanceId"))? {
            return Err(Error::unsupported("EKS worker runtime is not enabled"));
        }
        if attrs["runtime"] == "eks"
            && !cfg!(feature = "eks")
            && !aws_mock::ec2_catalog::eks_compute::owns(
                &*app.store.lock()?,
                ctx,
                text(instance, "instanceId"),
            )?
        {
            return Err(Error::unsupported("EKS worker runtime is not enabled"));
        }
        if attrs["runtime"] == "eks"
            && matches!(action, "StartInstances" | "StopInstances")
            && matches!(
                instance["instanceState"]["name"].as_str(),
                Some("shutting-down" | "terminated")
            )
        {
            return Err(Error::new(
                "IncorrectInstanceState",
                "Instance is terminating or terminated",
            ));
        }
        if attrs["runtime"] == "eks"
            && action == "StartInstances"
            && instance["instanceState"]["name"] == "stopping"
        {
            return Err(Error::new(
                "IncorrectInstanceState",
                "Wait for the worker to stop",
            ));
        }
        if instance["instanceState"]["name"] == "pending"
            && attrs["asyncLaunch"] == true
            && action != "TerminateInstances"
        {
            return Err(Error::new(
                "IncorrectInstanceState",
                "Wait for the snapshot-backed instance to finish launching",
            ));
        }
        let db = app.store.lock()?;
        images::protect_instance(&db, ctx, required(instance, "instanceId")?)?;
        for mapping in instance["blockDeviceMapping"]
            .as_array()
            .into_iter()
            .flatten()
        {
            snapshots::protect_volume(&db, ctx, required(&mapping["ebs"], "volumeId")?)?;
        }
        if action == "TerminateInstances" && attrs["disableApiTermination"] == true {
            return Err(Error::new(
                "OperationNotPermitted",
                "Instance termination protection is enabled",
            ));
        }
        if action == "StopInstances" && attrs["disableApiStop"] == true {
            return Err(Error::new(
                "OperationNotPermitted",
                "Instance stop protection is enabled",
            ));
        }
        if matches!(
            action,
            "StartInstances" | "StopInstances" | "RebootInstances"
        ) && instance["instanceState"]["name"] == "terminated"
        {
            return Err(Error::new(
                "IncorrectInstanceState",
                "Instance is terminated",
            ));
        }
        if action == "RebootInstances" && instance["instanceState"]["name"] != "running" {
            return Err(Error::new(
                "IncorrectInstanceState",
                "Instance is not running",
            ));
        }
    }
    if matches!(action, "StopInstances" | "TerminateInstances") {
        let terminating = action == "TerminateInstances";
        // Persist the whole batch before waiting on any guest. A restart can
        // then complete every requested stop or termination.
        {
            let mut db = app.store.lock()?;
            let tx = db.transaction()?;
            for (instance, attrs) in &instances {
                // EKS can finish deletion independently of the QEMU operation
                // lock. Never resurrect its retired instance from our snapshot.
                let mut pending = load(&tx, ctx, "instance", text(instance, "instanceId"))?;
                if pending["instanceState"]["name"] != "terminated"
                    && !(attrs["runtime"] == "eks"
                        && !terminating
                        && matches!(
                            pending["instanceState"]["name"].as_str(),
                            Some("stopped" | "shutting-down")
                        ))
                {
                    pending["instanceState"] = if terminating {
                        state(32, "shutting-down")
                    } else {
                        state(64, "stopping")
                    };
                    save(&tx, ctx, "instance", text(instance, "instanceId"), &pending)?;
                }
            }
            tx.commit()?;
        }
        let mut shutdowns = tokio::task::JoinSet::new();
        for (instance, attrs) in &instances {
            if attrs["runtime"] == "eks" {
                continue;
            }
            volumes::cancel_launch_disks(app, instance).await?;
            if instance["instanceState"]["name"] != "terminated" {
                let app = Arc::clone(app);
                let id = text(instance, "instanceId").to_owned();
                let attrs = attrs.clone();
                let graceful = input["Force"] != "true";
                shutdowns.spawn(async move { app.instances.stop(&id, &attrs, graceful).await });
            }
        }
        while let Some(result) = shutdowns.join_next().await {
            result.map_err(runtime_error)?;
        }
        let mut db = app.store.lock()?;
        let tx = db.transaction()?;
        let mut results = vec![];
        for (previous, attrs) in &instances {
            let id = text(previous, "instanceId");
            // Tags and other control-plane fields may change during shutdown.
            let mut instance = load(&tx, ctx, "instance", id)?;
            if instance["instanceState"]["name"] != "terminated" && attrs["runtime"] != "eks" {
                if terminating {
                    finish_termination(app, &tx, ctx, id, &mut instance)?;
                } else {
                    super::metadata::retire(&tx, ctx, id)?;
                    instance["instanceState"] = state(80, "stopped");
                    save(&tx, ctx, "instance", id, &instance)?;
                }
            }
            results.push(json!({"instanceId":id,"previousState":previous["instanceState"],"currentState":instance["instanceState"]}));
        }
        tx.commit()?;
        drop(db);
        #[cfg(any(feature = "logs", feature = "discovery"))]
        for ((_, attrs), result) in instances.iter().zip(&results) {
            if attrs["runtime"] != "eks"
                && let Err(error) = logging::sync(
                    app, ctx, text(result, "instanceId"), text(&result["currentState"], "name"),
                )
            {
                tracing::warn!(%error, "EC2 console log delivery will retry");
            }
        }
        return Ok(json!({"instancesSet":results}));
    }
    if action == "StartInstances" {
        let mut capacity_groups = BTreeMap::new();
        for (instance, attrs) in &instances {
            if attrs["runtime"] == "eks" || instance["instanceState"]["name"] != "stopped" { continue; }
            if let Some(group) = super::reservations::group_members(app, ctx, &instance["capacityReservationSpecification"], attrs["capacityGroupOwner"].as_str(), false).await? {
                capacity_groups.insert(text(instance, "instanceId").to_owned(), group);
            }
        }
        let mut db = app.store.lock()?;
        let tx = db.transaction()?;
        for (instance, attrs) in &instances {
            if attrs["runtime"] == "eks" || instance["instanceState"]["name"] != "stopped" { continue; }
            let mut pending = instance.clone();
            pending["instanceState"] = state(0, "pending");
            super::reservations::acquire(&tx, ctx, &mut pending, capacity_groups.get(text(instance, "instanceId")))?;
            save(&tx, ctx, "instance", text(instance, "instanceId"), &pending)?;
            let mut attrs = attrs.clone();
            attrs["pendingStart"] = json!(true);
            save_attributes(&tx, ctx, text(instance, "instanceId"), &attrs)?;
        }
        tx.commit()?;
    }
    let mut results = vec![];
    for (mut instance, attrs) in instances {
        let id = text(&instance, "instanceId").to_owned();
        let previous = instance["instanceState"].clone();
        if attrs["runtime"] == "eks" {
            let mut db = app.store.lock()?;
            let tx = db.transaction()?;
            if action == "StartInstances" && previous["name"] != "running" {
                tx.execute("UPDATE ec2_resources SET document=json_set(document,'$.instanceState',json('{\"code\":0,\"name\":\"pending\"}')) WHERE account=?1 AND region=?2 AND kind='instance' AND id=?3 AND json_extract(document,'$.instanceState.name') IN ('stopped','pending')",params![ctx.account,ctx.region,id])?;
            } else if action == "RebootInstances" {
                tx.execute("UPDATE ec2_resources SET attributes=json_set(json_remove(attributes,'$.restartStartedAt'),'$.restartRequested',?1) WHERE account=?2 AND region=?3 AND kind='instance' AND id=?4",params![uuid::Uuid::new_v4().to_string(),ctx.account,ctx.region,id])?;
            }
            instance = load(&tx, ctx, "instance", &id)?;
            tx.commit()?;
            results.push(json!({"instanceId":id,"previousState":previous,"currentState":instance["instanceState"]}));
            continue;
        }
        match action {
            "StartInstances" => {
                if previous["name"] == "stopped" {
                    let attrs = attributes(&*app.store.lock()?, ctx, &id)?;
                    instance = load(&*app.store.lock()?, ctx, "instance", &id)?;
                    instance = complete_start(app, ctx, instance, &attrs).await?;
                } else { instance = load(&*app.store.lock()?, ctx, "instance", &id)?; }
            }
            "RebootInstances" => {
                qmp(
                    attrs["qmpPort"].as_u64().unwrap_or(0) as u16,
                    json!({"execute":"system_reset"}),
                )
                .await?;
            }
            _ => unreachable!(),
        }
        if action != "StartInstances" {
            let db = app.store.lock()?;
            save(&db, ctx, "instance", &id, &instance)?;
        }
        results.push(json!({"instanceId":id,"previousState":previous,"currentState":instance["instanceState"]}));
    }
    Ok(if action == "RebootInstances" {
        json!({"return":true})
    } else {
        json!({"instancesSet":results})
    })
}

fn finish_termination(
    app: &App,
    db: &Connection,
    ctx: &Context,
    id: &str,
    instance: &mut Value,
) -> Result<(), Error> {
    super::metadata::clear(db, ctx, id)?;
    for interface in instance["networkInterfaceSet"]
        .as_array()
        .into_iter()
        .flatten()
    {
        let mut interface = load(
            db,
            ctx,
            "network-interface",
            text(interface, "networkInterfaceId"),
        )?;
        if interface["attachment"]["deleteOnTermination"] == true {
            super::addresses::release_interface(db, ctx, &interface)?;
            remove(
                db,
                ctx,
                "network-interface",
                text(&interface, "networkInterfaceId"),
            )?;
            update_subnet_capacity(db, ctx, text(&interface, "subnetId"))?;
        } else {
            interface["status"] = json!("available");
            interface
                .as_object_mut()
                .expect("interface")
                .remove("attachment");
            if !interface["association"]["allocationId"].is_string()
                && interface["association"]["publicIp"] == instance["ipAddress"]
            {
                interface
                    .as_object_mut()
                    .expect("interface")
                    .remove("association");
            }
            super::addresses::bind_instance(db, ctx, &interface)?;
            save(
                db,
                ctx,
                "network-interface",
                text(&interface, "networkInterfaceId"),
                &interface,
            )?;
        }
    }
    for mapping in instance["blockDeviceMapping"]
        .as_array()
        .into_iter()
        .flatten()
    {
        volumes::terminate(app, db, ctx, mapping)?;
    }
    instance["networkInterfaceSet"] = json!([]);
    instance["blockDeviceMapping"] = json!([]);
    instance["instanceState"] = state(48, "terminated");
    instance
        .as_object_mut()
        .expect("instance")
        .remove("ipAddress");
    instance["dnsName"] = json!("");
    save(db, ctx, "instance", id, instance)?;
    Ok(())
}

fn read_or_modify(app: &App, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    let result = match action {
        action if super::metadata::handles(action) => {
            super::metadata::control(&tx, ctx, action, input, None)?
        }
        "MonitorInstances" | "UnmonitorInstances" => {
            if !values(input, "MetricCategoryId").is_empty() {
                return Err(Error::unsupported("EC2 metric categories"));
            }
            let ids = values(input, "InstanceId");
            if ids.is_empty() {
                return Err(invalid("InstanceId is required"));
            }
            let state = if action == "MonitorInstances" {
                "enabled"
            } else {
                "disabled"
            };
            let mut result = Vec::new();
            for id in ids.into_iter().collect::<BTreeSet<_>>() {
                let mut instance = load(&tx, ctx, "instance", &id)?;
                if !["pending", "running"].contains(&text(&instance["instanceState"], "name")) {
                    return Err(Error::new(
                        "InvalidState",
                        "Instance is not in a supported state.",
                    ));
                }
                instance["monitoring"] = json!({"state":state});
                save(&tx, ctx, "instance", &id, &instance)?;
                result.push(json!({"instanceId":id,"monitoring":instance["monitoring"]}));
            }
            json!({"instancesSet":result})
        }
        "DescribeInstances" => {
            super::reservations::refresh(&tx, ctx)?;
            let instances = selected(&tx, ctx, "instance", "InstanceId", input)?;
            let mut reservations: BTreeMap<String, Vec<Value>> = BTreeMap::new();
            for mut instance in instances {
                instance["enclaveOptions"] = json!({"enabled":false});
                maintenance::defaults(&mut instance);
                for interface in instance["networkInterfaceSet"]
                    .as_array_mut()
                    .into_iter()
                    .flatten()
                {
                    *interface = load(
                        &tx,
                        ctx,
                        "network-interface",
                        text(interface, "networkInterfaceId"),
                    )?;
                    aws_mock::ec2_catalog::refresh_dns(&tx, ctx, "network-interface", interface)?;
                }
                aws_mock::ec2_catalog::ipv6::refresh_primary_ipv6(&mut instance);
                if let Some(check) = instance["networkInterfaceSet"]
                    .as_array()
                    .and_then(|interfaces| interfaces.first())
                    .and_then(|interface| interface.get("sourceDestCheck"))
                    .cloned()
                {
                    instance["sourceDestCheck"] = check;
                }
                reservations
                    .entry(text(&instance, "reservationId").to_owned())
                    .or_default()
                    .push(instance);
            }
            json!({"reservationSet":reservations.into_iter().map(|(id,instances)|json!({"reservationId":id,"ownerId":ctx.account,"instancesSet":instances})).collect::<Vec<_>>()})
        }
        "DescribeInstanceAttribute" => {
            let id = required(input, "InstanceId")?;
            let instance = load(&tx, ctx, "instance", id)?;
            let attrs = attributes(&tx, ctx, id)?;
            let field = required(input, "Attribute")?;
            match field {
                "userData" => {
                    let data = text(&attrs, "userData");
                    let value = (!data.is_empty())
                        .then(|| base64::engine::general_purpose::STANDARD.encode(data));
                    json!({"instanceId":id,"userData":{"value":value}})
                }
                "disableApiTermination"
                | "disableApiStop"
                | "instanceInitiatedShutdownBehavior" => {
                    json!({"instanceId":id,field:{"value":attrs[field]}})
                }
                "sourceDestCheck" | "groupSet" => {
                    let interface = instance["networkInterfaceSet"]
                        .as_array()
                        .and_then(|interfaces| interfaces.first())
                        .map(|interface| {
                            load(
                                &tx,
                                ctx,
                                "network-interface",
                                text(interface, "networkInterfaceId"),
                            )
                        })
                        .transpose()?;
                    let value = interface
                        .as_ref()
                        .map_or(&instance[field], |interface| &interface[field]);
                    if field == "groupSet" {
                        json!({"instanceId":id,field:value})
                    } else {
                        json!({"instanceId":id,field:{"value":value}})
                    }
                }
                "instanceType" | "rootDeviceName" | "ebsOptimized" | "enaSupport" => {
                    json!({"instanceId":id,field:{"value":instance[field]}})
                }
                "blockDeviceMapping" => {
                    json!({"instanceId":id,field:instance[field]})
                }
                _ => return Err(Error::unsupported(field)),
            }
        }
        "ModifyInstanceCpuOptions" => {
            let id = required(input, "InstanceId")?;
            let mut instance = load(&tx, ctx, "instance", id)?;
            if instance["instanceState"]["name"] != "stopped" {
                return Err(Error::new(
                    "InvalidState",
                    "The instance must be stopped before changing CPU options",
                ));
            }
            if !["CoreCount", "ThreadsPerCore", "NestedVirtualization"]
                .iter()
                .any(|field| input.get(field).is_some())
            {
                return Err(invalid("Specify CPU options to change"));
            }
            let kind = types::get(text(&instance, "instanceType"))
                .ok_or_else(|| Error::unsupported("Instance type"))?;
            let cpu = types::options(&instance["cpuOptions"], input, "", Some(kind))?;
            images::protect_instance(&tx, ctx, id)?;
            instance["cpuOptions"] = cpu.clone();
            let mut attrs = attributes(&tx, ctx, id)?;
            if input.get("CoreCount").is_some() {
                attrs["cpuOptionsSpecified"] = json!(true);
            }
            save(&tx, ctx, "instance", id, &instance)?;
            save_attributes(&tx, ctx, id, &attrs)?;
            let mut result = cpu;
            result
                .as_object_mut()
                .expect("CPU options")
                .remove("amdSevSnp");
            result["instanceId"] = json!(id);
            result
        }
        "ModifyInstanceAttribute" => {
            let id = required(input, "InstanceId")?;
            let mut instance = load(&tx, ctx, "instance", id)?;
            if instance["instanceState"]["name"] == "terminated" {
                return Err(Error::new(
                    "IncorrectInstanceState",
                    "Instance is terminated",
                ));
            }
            let mut attrs = attributes(&tx, ctx, id)?;
            let mut changed = false;
            for (field, key) in [
                ("DisableApiTermination.Value", "disableApiTermination"),
                ("DisableApiStop.Value", "disableApiStop"),
            ] {
                if let Some(value) = input[field].as_str() {
                    attrs[key] = json!(boolean(value)?);
                    changed = true;
                }
            }
            if let Some(value) = input["SourceDestCheck.Value"].as_str() {
                instance["sourceDestCheck"] = json!(boolean(value)?);
                if let Some(interface) = instance["networkInterfaceSet"]
                    .as_array()
                    .and_then(|v| v.first())
                {
                    let mut interface = load(
                        &tx,
                        ctx,
                        "network-interface",
                        text(interface, "networkInterfaceId"),
                    )?;
                    interface["sourceDestCheck"] = instance["sourceDestCheck"].clone();
                    save(
                        &tx,
                        ctx,
                        "network-interface",
                        text(&interface, "networkInterfaceId"),
                        &interface,
                    )?;
                }
                changed = true;
            }
            if let Some(kind) = input["InstanceType.Value"].as_str() {
                if instance["instanceState"]["name"] != "stopped" {
                    return Err(Error::new(
                        "IncorrectInstanceState",
                        "Stop the instance before changing its type",
                    ));
                }
                let sizing = types::get(kind).ok_or_else(|| {
                    Error::unsupported(
                        "Instance type; use DescribeInstanceTypes for the local catalog",
                    )
                })?;
                for interface in instance["networkInterfaceSet"].as_array().into_iter().flatten() {
                    let prefixes = interface["ipv6PrefixSet"].as_array().map_or(0, Vec::len);
                    if prefixes > 0 && !sizing.supports_prefix_delegation() {
                        return Err(invalid("Prefix delegation requires a Nitro instance type"));
                    }
                    if interface["ipv6AddressesSet"].as_array().map_or(0, Vec::len) + prefixes > sizing.ipv4 as usize {
                        return Err(Error::new(
                            "Ipv6AddressLimitExceeded",
                            "Interface exceeds the new instance type's IPv6 address limit",
                        ));
                    }
                }
                images::protect_instance(&tx, ctx, id)?;
                let cores = instance["cpuOptions"]["coreCount"].as_u64().unwrap_or(0);
                let threads = instance["cpuOptions"]["threadsPerCore"]
                    .as_u64()
                    .unwrap_or(0);
                // Explicit choices remain explicit even when they equal the old type's defaults.
                if attrs["cpuOptionsSpecified"] != true || !sizing.accepts(cores, threads) {
                    instance["cpuOptions"]["coreCount"] = json!(sizing.cores());
                    instance["cpuOptions"]["threadsPerCore"] = json!(sizing.threads);
                    attrs["cpuOptionsSpecified"] = json!(false);
                }
                attrs["cpuCredits"] = match credits::stored(&instance, &attrs) {
                    Some(credits) => json!(credits),
                    None => match credits::family(kind) {
                        Some(family) => json!(credits::default(&tx, ctx, family)?),
                        None => Value::Null,
                    },
                };
                instance["instanceType"] = json!(kind);
                changed = true;
            }
            if let Some(data) = input["UserData.Value"].as_str() {
                if instance["instanceState"]["name"] != "stopped" {
                    return Err(Error::new(
                        "IncorrectInstanceState",
                        "Stop the instance before changing user data",
                    ));
                }
                attrs["userData"] = json!(
                    String::from_utf8(
                        base64::engine::general_purpose::STANDARD
                            .decode(data)
                            .map_err(|_| invalid("Invalid user data"))?
                    )
                    .map_err(|_| invalid("User data must be UTF-8"))?
                );
                changed = true;
            }
            for change in indexed(input, "BlockDeviceMapping") {
                let device = required(&change, "DeviceName")?;
                if change.get("NoDevice").is_some() || change.get("VirtualName").is_some() {
                    return Err(Error::unsupported(
                        "Changing instance virtual block devices",
                    ));
                }
                let delete = boolean(required(&change, "Ebs.DeleteOnTermination")?)?;
                let mapping = instance["blockDeviceMapping"]
                    .as_array_mut()
                    .into_iter()
                    .flatten()
                    .find(|mapping| mapping["deviceName"] == device)
                    .ok_or_else(|| invalid("The device is not attached to this instance"))?;
                let volume_id = required(&mapping["ebs"], "volumeId")?.to_owned();
                if change["Ebs.VolumeId"]
                    .as_str()
                    .is_some_and(|id| id != volume_id)
                {
                    return Err(invalid("The volume ID does not match the instance device"));
                }
                let mut volume = load(&tx, ctx, "volume", &volume_id)?;
                mapping["ebs"]["deleteOnTermination"] = json!(delete);
                volume["attachmentSet"][0]["deleteOnTermination"] = json!(delete);
                save(&tx, ctx, "volume", &volume_id, &volume)?;
                changed = true;
            }
            if !changed {
                return Err(Error::unsupported("Requested instance attribute update"));
            }
            save(&tx, ctx, "instance", id, &instance)?;
            save_attributes(&tx, ctx, id, &attrs)?;
            json!({"return":true})
        }
        "DescribeInstanceStatus" => maintenance::status(&tx, ctx, input)?,
        "GetLaunchTemplateData" => launch_data::get(&tx, ctx, input)?,
        "ModifyPrivateDnsNameOptions" => hostnames::modify(&tx, ctx, input)?,
        "ModifyInstanceMaintenanceOptions" => maintenance::modify(&tx, ctx, input)?,
        "ModifyInstanceEventStartTime" => maintenance::reschedule(&tx, ctx, input)?,
        "DescribeInstanceCreditSpecifications"
        | "ModifyInstanceCreditSpecification"
        | "GetDefaultCreditSpecification"
        | "ModifyDefaultCreditSpecification" => credits::control(&tx, ctx, action, input)?,
        "DescribeVolumes" => json!({"volumeSet":selected(&tx,ctx,"volume","VolumeId",input)?}),
        "GetConsoleOutput" => {
            let id = required(input, "InstanceId")?;
            load(&tx, ctx, "instance", id)?;
            if attributes(&tx, ctx, id)?["runtime"] == "eks" {
                return Err(Error::unsupported("EKS worker runtime is not enabled"));
            }
            let path = app.instances.console_path(id);
            let content = if path.exists() {
                use std::io::{Read, Seek, SeekFrom};
                let mut file = fs::File::open(path).map_err(runtime_error)?;
                let offset = file
                    .metadata()
                    .map_err(runtime_error)?
                    .len()
                    .saturating_sub(64 * 1024);
                file.seek(SeekFrom::Start(offset)).map_err(runtime_error)?;
                let mut bytes = vec![];
                file.take(64 * 1024)
                    .read_to_end(&mut bytes)
                    .map_err(runtime_error)?;
                bytes
            } else {
                vec![]
            };
            json!({"instanceId":id,"timestamp":chrono::Utc::now().to_rfc3339(),"output":base64::engine::general_purpose::STANDARD.encode(content)})
        }
        "GetInstanceTypesFromInstanceRequirements" => requirements::handle(ctx, input)?,
        "DescribeInstanceTypes" => {
            let limit = input["MaxResults"]
                .as_str()
                .unwrap_or("100")
                .parse::<usize>()
                .map_err(|_| invalid("Invalid MaxResults"))?;
            if !(5..=100).contains(&limit) {
                return Err(invalid("MaxResults must be between 5 and 100"));
            }
            let requested = values(input, "InstanceType");
            let filters = indexed(input, "Filter");
            let scope = format!(
                "{:x}",
                sha2::Sha256::digest(
                    json!([ctx.account, ctx.region, action, requested, filters]).to_string()
                )
            );
            let kinds = if requested.is_empty() {
                types::TYPES
                    .iter()
                    .map(|kind| kind.name.to_owned())
                    .collect()
            } else {
                requested
            };
            let mut types: Vec<Value> = vec![];
            for name in kinds {
                if types.iter().any(|item| item["instanceType"] == name) {
                    continue;
                }
                let kind = types::get(&name).ok_or_else(|| invalid("Unknown instance type"))?;
                types.push(json!({"instanceType":name,"currentGeneration":true,"freeTierEligible":matches!(name.as_str(),"t2.micro"|"t3.micro"),"supportedUsageClasses":["on-demand"],"supportedRootDeviceTypes":["ebs"],"supportedVirtualizationTypes":["hvm"],"burstablePerformanceSupported":kind.burstable(),"instanceStorageSupported":false,"bareMetal":false,"vCpuInfo":{"defaultVCpus":kind.cpus,"defaultCores":kind.cores(),"defaultThreadsPerCore":kind.threads,"validCores":kind.valid_cores,"validThreadsPerCore":kind.valid_threads()},"memoryInfo":{"sizeInMiB":kind.memory},"processorInfo":{"supportedArchitectures":["x86_64"],"manufacturer":if kind.manufacturer()=="amd" {"AMD"} else {"Intel"}},"ebsInfo":{"ebsOptimizedSupport":"unsupported","encryptionSupport":"unsupported","nvmeSupport":"unsupported"},"placementGroupInfo":{"supportedStrategies":[]},"networkInfo":{"maximumNetworkInterfaces":kind.interfaces,"ipv4AddressesPerInterface":kind.ipv4,"ipv6AddressesPerInterface":kind.ipv4,"ipv6Supported":true}}));
            }
            for filter in &filters {
                let name = required(filter, "Name")?;
                let path = match name {
                    "instance-type" => "/instanceType",
                    "current-generation" => "/currentGeneration",
                    "instance-storage-supported" => "/instanceStorageSupported",
                    "bare-metal" => "/bareMetal",
                    "free-tier-eligible" => "/freeTierEligible",
                    "burstable-performance-supported" => "/burstablePerformanceSupported",
                    "supported-usage-class" => "/supportedUsageClasses",
                    "supported-root-device-type" => "/supportedRootDeviceTypes",
                    "supported-virtualization-type" => "/supportedVirtualizationTypes",
                    "processor-info.supported-architecture" => {
                        "/processorInfo/supportedArchitectures"
                    }
                    "memory-info.size-in-mib" => "/memoryInfo/sizeInMiB",
                    "ebs-info.ebs-optimized-support" => "/ebsInfo/ebsOptimizedSupport",
                    "ebs-info.encryption-support" => "/ebsInfo/encryptionSupport",
                    "ebs-info.nvme-support" => "/ebsInfo/nvmeSupport",
                    "vcpu-info.default-vcpus" => "/vCpuInfo/defaultVCpus",
                    "vcpu-info.default-cores" => "/vCpuInfo/defaultCores",
                    "vcpu-info.default-threads-per-core" => "/vCpuInfo/defaultThreadsPerCore",
                    "network-info.maximum-network-interfaces" => {
                        "/networkInfo/maximumNetworkInterfaces"
                    }
                    "network-info.ipv4-addresses-per-interface" => {
                        "/networkInfo/ipv4AddressesPerInterface"
                    }
                    "network-info.ipv6-supported" => "/networkInfo/ipv6Supported",
                    _ => return Err(invalid(&format!("Unsupported filter {name}"))),
                };
                let patterns = values(filter, "Value")
                    .into_iter()
                    .map(|pattern| {
                        glob::Pattern::new(&pattern).map_err(|_| invalid("Invalid filter pattern"))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                types.retain(|item| {
                    item.pointer(path).is_some_and(|value| {
                        let matches = |value: &Value| {
                            let string = value
                                .as_str()
                                .map(str::to_owned)
                                .unwrap_or_else(|| value.to_string());
                            patterns.iter().any(|pattern| pattern.matches(&string))
                        };
                        match value {
                            Value::Array(items) => items.iter().any(matches),
                            value => matches(value),
                        }
                    })
                });
            }
            type_page(input, scope, limit, "instanceTypeSet", &types)?
        }
        "DescribeInstanceTypeOfferings" => {
            let location_type = input["LocationType"].as_str().unwrap_or("region");
            let locations = match location_type {
                "region" => vec![ctx.region.clone()],
                "availability-zone" | "availability-zone-id" => (b'a'..=b'f')
                    .map(|letter| {
                        let name = format!("{}{}", ctx.region, letter as char);
                        if location_type == "availability-zone-id" {
                            super::zone_id(&name)
                        } else {
                            name
                        }
                    })
                    .collect(),
                "outpost" => vec![],
                _ => return Err(invalid("Invalid LocationType")),
            };
            let filters = indexed(input, "Filter");
            let scope = format!(
                "{:x}",
                sha2::Sha256::digest(
                    json!([ctx.account, ctx.region, action, location_type, filters]).to_string()
                )
            );
            let mut offerings = locations
                .iter()
                .flat_map(|location| {
                    types::TYPES.iter().map(move |kind| {
                json!({"instanceType":kind.name,"location":location,"locationType":location_type})
            })
                })
                .collect::<Vec<_>>();
            for filter in &filters {
                let name = required(filter, "Name")?;
                let field = match name {
                    "instance-type" => "instanceType",
                    "location" => "location",
                    _ => return Err(invalid(&format!("Unsupported filter {name}"))),
                };
                let patterns = values(filter, "Value")
                    .into_iter()
                    .map(|pattern| {
                        glob::Pattern::new(&pattern).map_err(|_| invalid("Invalid filter pattern"))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                offerings.retain(|offering| {
                    patterns
                        .iter()
                        .any(|pattern| pattern.matches(text(offering, field)))
                });
            }
            let limit = input["MaxResults"]
                .as_str()
                .unwrap_or("1000")
                .parse::<usize>()
                .map_err(|_| invalid("Invalid MaxResults"))?;
            if !(5..=1000).contains(&limit) {
                return Err(invalid("MaxResults must be between 5 and 1000"));
            }
            type_page(input, scope, limit, "instanceTypeOfferingSet", &offerings)?
        }
        _ => return Err(Error::unsupported(action)),
    };
    tx.commit()?;
    Ok(result)
}

pub async fn seed(
    app: &App,
    method: &axum::http::Method,
    uri: &axum::http::Uri,
    _packet: &[u8],
) -> Option<Response> {
    let path = uri.path().strip_prefix("/__aws_mock/ec2/")?;
    let parts = path.split('/').collect::<Vec<_>>();
    let response = async {
        if parts.len() != 3 {
            return Err(invalid("Invalid cloud-init path"));
        }
        let (instance, attrs, account, region) = {
            let db = app.store.lock()?;
            let value: Option<(String, String, String, String)> = db
                .query_row(
                    "SELECT document,attributes,account,region FROM ec2_resources WHERE kind='instance' AND id=?1",
                    [parts[0]],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                )
                .optional()?;
            let (instance, attrs, account, region) =
                value.ok_or_else(|| missing("instance", parts[0]))?;
            let instance: Value = serde_json::from_str(&instance)?;
            let attrs: Value = serde_json::from_str(&attrs)?;
            (instance, attrs, account, region)
        };
        if attrs["seedToken"] != parts[1] || instance["instanceState"]["name"] == "terminated" {
            return Err(invalid("Invalid cloud-init token"));
        }
        if parts[2] == "dns" {
            if instance["instanceState"]["name"] != "running" {
                return Ok(StatusCode::SERVICE_UNAVAILABLE.into_response());
            }
            if *method != axum::http::Method::POST {
                return Ok(StatusCode::METHOD_NOT_ALLOWED.into_response());
            }
            if _packet.len() > 65535 {
                return Ok(StatusCode::PAYLOAD_TOO_LARGE.into_response());
            }
            let tcp = match uri.query() {
                None => false,
                Some("tcp=1") => true,
                _ => return Ok(StatusCode::BAD_REQUEST.into_response()),
            };
            let vpc = required(&instance, "vpcId")?;
            let attributes: String = app.store.lock()?.query_row(
                "SELECT attributes FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='vpc' AND id=?3",
                params![account, region, vpc], |r| r.get(0),
            )?;
            let attributes: Value = serde_json::from_str(&attributes)?;
            if attributes["enableDnsSupport"] != true {
                return Ok(StatusCode::SERVICE_UNAVAILABLE.into_response());
            }
            let scope = (region, vpc.to_owned());
            return Ok(
                match aws_mock::dns::resolve_discovered(
                    &app.store,
                    &account,
                    &scope,
                    attributes["enableDnsHostnames"] == true,
                    _packet,
                    tcp,
                    app.services.as_ref(),
                ).await {
                    Some(reply) => {
                        ([("content-type", "application/dns-message")], reply).into_response()
                    }
                    None => StatusCode::NO_CONTENT.into_response(),
                },
            );
        }
        if *method != axum::http::Method::GET {
            return Ok(StatusCode::METHOD_NOT_ALLOWED.into_response());
        }
        let db = app.store.lock()?;
        let body = match parts[2] {
            "meta-data" => {
                let keys = attrs["sshPublicKey"]
                    .as_str()
                    .map(|key| json!([key]))
                    .unwrap_or_else(|| json!([]));
                format!(
                    "instance-id: {}\nlocal-hostname: {}\npublic-keys: {}\n",
                    parts[0],
                    text(&instance, "privateDnsName").split('.').next().unwrap_or_default(),
                    keys
                )
            }
            "boot-ready" => {
                db.execute(
                    "UPDATE ec2_resources SET attributes=json_set(attributes,'$.rootDevicePinned',json('true')) WHERE kind='instance' AND id=?1",
                    [parts[0]],
                )?;
                String::new()
            }
            "user-data" => text(&attrs, "userData").to_owned(),
            "vendor-data" => super::metadata::vendor(app, &db, &instance, &attrs)?,
            "resolver-config" => {
                let addresses = if attrs["dnsResolver"] == true {
                    super::metadata::resolver_addresses(&attrs)
                } else { vec![] };
                json!({"addresses":addresses}).to_string()
            }
            "network-config" => {
                let ctx = Context {
                    account,
                    region,
                    endpoint: app.endpoint.clone(),
                    access_key: String::new(),
                    identity: None,
                };
                let amazon_dns = if attrs["dnsResolver"] == true {
                    "169.254.169.253"
                } else {
                    text(&attrs, "dns")
                };
                super::dhcp::network_config(&db, &ctx, &instance, amazon_dns)?.to_string()
            }
            _ => return Err(invalid("Unknown cloud-init resource")),
        };
        Ok::<_,Error>(([("content-type", "text/plain")], body).into_response())
    }.await;
    Some(response.unwrap_or_else(|_| (StatusCode::NOT_FOUND, "Not found").into_response()))
}

pub async fn restore(app: &Arc<App>) -> Result<(), Error> {
    let rows = {
        let db = app.store.lock()?;
        let mut statement = db.prepare(
            "SELECT account,region,id,document,attributes FROM ec2_resources WHERE kind='instance'",
        )?;
        statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    for (account, region, id, document, attrs) in rows {
        let ctx = Context {
            identity: None,
            access_key: String::new(),
            account,
            region,
            endpoint: app.endpoint.clone(),
        };
        let mut instance: Value = serde_json::from_str(&document)?;
        let mut attrs: Value = serde_json::from_str(&attrs)?;
        if attrs["runtime"] == "eks" || super::fleets::owns_recovery(&*app.store.lock()?, &ctx, &attrs)? {
            continue;
        }
        {
            let db = app.store.lock()?;
            if images::defer_restore(&db, &ctx, &id)? {
                continue;
            }
        }
        if attrs["pendingStart"] == true && instance["instanceState"]["name"] == "pending" {
            if let Err(error) = complete_start(app, &ctx, instance, &attrs).await {
                tracing::error!(%id,%error,"Could not resume EC2 start");
            }
            continue;
        }
        match text(&instance["instanceState"], "name") {
            // Resume copying after the API starts serving instance waiters.
            "pending" if attrs["asyncLaunch"] == true => {}
            "running" | "pending" => {
                let result = async {
                    let size = {
                        let db = app.store.lock()?;
                        let id = text(&instance["blockDeviceMapping"][0]["ebs"], "volumeId");
                        load(&db, &ctx, "volume", id)?["size"]
                            .as_u64()
                            .ok_or_else(|| Error::internal("Missing root volume size"))?
                    };
                    if !volumes::prepare_launch_disks(app, &ctx, &instance).await? {
                        return Ok(false);
                    }
                    app.instances
                        .prepare_disk(&id, text(&instance, "imageId"), size)
                        .await?;
                    app.instances.start(app, &ctx, &instance, &attrs).await?;
                    Ok::<bool, Error>(true)
                }
                .await;
                if let Err(error) = result {
                    tracing::error!(%id,%error,"Could not restore EC2 instance");
                    instance["instanceState"] = state(80, "stopped");
                    instance["stateReason"] =
                        json!({"code":"Client.InternalError","message":error.message});
                } else if matches!(result, Ok(false)) {
                    instance["instanceState"] = state(0, "pending");
                    attrs["asyncLaunch"] = json!(true);
                } else {
                    instance["instanceState"] = state(16, "running");
                }
                let db = app.store.lock()?;
                save_attributes(&db, &ctx, &id, &attrs)?;
                save(&db, &ctx, "instance", &id, &instance)?;
            }
            "stopping" => {
                instance["instanceState"] = state(80, "stopped");
                let mut connection = app.store.lock()?;
                let db = connection.transaction()?;
                super::metadata::retire(&db, &ctx, &id)?;
                save(&db, &ctx, "instance", &id, &instance)?;
                db.commit()?;
            }
            "shutting-down" => {
                transition(
                    app,
                    &ctx,
                    "TerminateInstances",
                    &json!({"InstanceId.1":id,"Force":"true"}),
                )
                .await?;
            }
            _ => {}
        }
    }
    // Recreate running sources before snapshot work so recovery uses their live
    // QMP backup path instead of racing an offline converter for the same disk.
    snapshots::reconcile(app).await?;
    volumes::reconcile(app).await?;
    images::reconcile(app).await?;
    Ok(())
}

async fn pending_launches(app: &Arc<App>) -> Result<(), Error> {
    let rows = {
        let db = app.store.lock()?;
        let mut stmt = db.prepare("SELECT account,region,document,attributes FROM ec2_resources WHERE kind='instance' AND json_extract(document,'$.instanceState.name')='pending' AND COALESCE(json_extract(attributes,'$.runtime'),'')!='eks'")?;
        stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for (account, region, document, attrs) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: app.endpoint.clone(),
            identity: None,
            access_key: String::new(),
        };
        let instance: Value = serde_json::from_str(&document)?;
        let attrs: Value = serde_json::from_str(&attrs)?;
        let id = text(&instance, "instanceId").to_owned();
        // A disconnected synchronous caller can leave an accepted launch pending.
        // The EC2 operation lock prevents competing with an in-flight launch.
        if super::fleets::owns_recovery(&*app.store.lock()?, &ctx, &attrs)? || images::defer_restore(&*app.store.lock()?, &ctx, &id)? {
            continue;
        }
        let result = if attrs["pendingStart"] == true {
            complete_start(app, &ctx, instance, &attrs).await
        } else { complete_launch(app, &ctx, instance, &attrs).await };
        if let Err(error) = result {
            tracing::error!(%id,%error,"Could not complete EC2 launch or start");
        }
    }
    Ok(())
}

pub async fn monitor(app: Weak<App>) {
    let mut interval = tokio::time::interval(Duration::from_secs(1));
    loop {
        interval.tick().await;
        let Some(app) = app.upgrade() else {
            return;
        };
        let _operation = app.store.ec2_operations.lock().await;
        if let Err(error) = images::reconcile(&app).await {
            tracing::error!(%error,"Cannot reconcile image captures");
        }
        if let Err(error) = snapshots::reconcile(&app).await {
            tracing::error!(%error,"Cannot reconcile EBS snapshots");
        }
        if let Err(error) = super::fleets::reconcile(&app).await {
            tracing::error!(%error,"Cannot reconcile EC2 fleets");
        }
        if let Err(error) = pending_launches(&app).await {
            tracing::error!(%error,"Cannot reconcile pending EC2 launches");
        }
        if let Err(error) = volumes::reconcile(&app).await {
            tracing::error!(%error,"Cannot reconcile EBS volume operations");
        }
        let exited = {
            // Keep clean-shutdown exit statuses until the capture checkpoint commits.
            let captures = (|| -> Result<std::collections::BTreeSet<String>, Error> {
                let db = app.store.lock()?;
                let mut stmt = db.prepare("SELECT json_extract(attributes,'$.instance') FROM ec2_resources WHERE kind='image' AND json_extract(attributes,'$.operation')='capture' AND json_extract(attributes,'$.stage') IN ('stop','stopping')")?;
                Ok(stmt
                    .query_map([], |r| r.get(0))?
                    .collect::<Result<_, _>>()?)
            })();
            let Ok(captures) = captures else {
                continue;
            };
            let mut children = app
                .instances
                .children
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let ids = children
                .iter_mut()
                .filter(|(id, _)| !captures.contains(*id))
                .filter_map(|(id, child)| {
                    child
                        .child
                        .try_wait()
                        .ok()
                        .flatten()
                        .map(|status| (id.clone(), status))
                })
                .collect::<Vec<_>>();
            for (id, _) in &ids {
                children.remove(id);
            }
            ids
        };
        for (id, status) in exited {
            let result = (|| -> Result<(), Error> {
                let mut connection = app.store.lock()?;
                let db = connection.transaction()?;
                let value:Option<(String,String,String)>=db.query_row("SELECT account,region,document FROM ec2_resources WHERE kind='instance' AND id=?1",[&id],|row|Ok((row.get(0)?,row.get(1)?,row.get(2)?))).optional()?;
                let Some((account, region, document)) = value else {
                    return Ok(());
                };
                let mut instance: Value = serde_json::from_str(&document)?;
                if instance["instanceState"]["name"] == "running" {
                    instance["instanceState"] = state(80, "stopped");
                    instance["stateReason"] = json!({"code":if status.success(){"Client.InstanceInitiatedShutdown"}else{"Client.InternalError"},"message":format!("QEMU exited: {status}")});
                    let ctx = Context {
                        identity: None,
                        access_key: String::new(),
                        account,
                        region,
                        endpoint: app.endpoint.clone(),
                    };
                    super::metadata::retire(&db, &ctx, &id)?;
                    save(&db, &ctx, "instance", &id, &instance)?;
                }
                db.commit()?;
                Ok(())
            })();
            if let Err(error) = result {
                tracing::error!(%id,%error,"Cannot record VM exit");
            }
        }
        #[cfg(any(feature = "logs", feature = "discovery"))]
        if let Err(error) = logging::tick(&app) {
            tracing::warn!(%error, "EC2 console log delivery will retry");
        }
        drop(_operation);
        if let Err(error) = super::metadata::cleanup(&app).await {
            tracing::warn!(%error,"EC2 credential cleanup will retry");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_address_reservations_cover_scopes_states_restart_and_rollback() {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join(".work/ec2-address-units")
            .join(uuid::Uuid::new_v4().to_string());
        let path = root.join("state.sqlite");
        let store = aws_mock::Store::open(&path).unwrap();
        let ctx = Context {
            account: "123456789012".into(),
            region: "us-east-1".into(),
            endpoint: String::new(),
            access_key: String::new(),
            identity: None,
        };
        {
            let mut db = store.lock().unwrap();
            assert_eq!(allocate_local_address(&db, 0).unwrap(), "127.64.0.1");
            // Even stopped and private instances retain host-forward addresses.
            for (index, name) in [
                "pending",
                "running",
                "stopping",
                "stopped",
                "shutting-down",
                "terminated",
            ]
            .iter()
            .enumerate()
            {
                let scope = Context {
                    account: format!("{:012}", index),
                    region: if index % 2 == 0 {
                        "us-west-2"
                    } else {
                        "us-east-1"
                    }
                    .into(),
                    ..ctx.clone()
                };
                save(
                    &db,
                    &scope,
                    "instance",
                    "i-same-id",
                    &json!({"instanceState":{"name":name}}),
                )
                .unwrap();
                save_attributes(
                    &db,
                    &scope,
                    "i-same-id",
                    &json!({"localAddress":format!("127.64.0.{}", index + 1)}),
                )
                .unwrap();
            }
            assert_eq!(allocate_local_address(&db, 0).unwrap(), "127.64.0.6");
            // Allocation wraps within the instance pool and skips live reservations.
            let last = 64 * 256 * 254 - 1;
            assert_eq!(
                allocate_local_address(&db, last).unwrap(),
                "127.127.255.254"
            );
            save(
                &db,
                &ctx,
                "instance",
                "i-last",
                &json!({"instanceState":{"name":"running"}}),
            )
            .unwrap();
            save_attributes(
                &db,
                &ctx,
                "i-last",
                &json!({"localAddress":"127.127.255.254"}),
            )
            .unwrap();
            assert_eq!(allocate_local_address(&db, last).unwrap(), "127.64.0.6");
            let tx = db.transaction().unwrap();
            let address = allocate_local_address(&tx, 0).unwrap();
            save(
                &tx,
                &ctx,
                "instance",
                "i-rollback",
                &json!({"instanceState":{"name":"pending"}}),
            )
            .unwrap();
            save_attributes(&tx, &ctx, "i-rollback", &json!({"localAddress":address})).unwrap();
            assert_eq!(allocate_local_address(&tx, 0).unwrap(), "127.64.0.7");
            tx.rollback().unwrap();
            assert_eq!(allocate_local_address(&db, 0).unwrap(), "127.64.0.6");
        }
        drop(store);
        let store = aws_mock::Store::open(&path).unwrap();
        {
            let db = store.lock().unwrap();
            assert_eq!(allocate_local_address(&db, 0).unwrap(), "127.64.0.6");
            db.execute("UPDATE ec2_resources SET document=json_set(document,'$.instanceState.name','terminated') WHERE account='000000000000'", []).unwrap();
            assert_eq!(allocate_local_address(&db, 0).unwrap(), "127.64.0.1");
            db.execute("DROP TABLE ec2_resources", []).unwrap();
            assert!(allocate_local_address(&db, 0).is_err());
        }
        drop(store);
        fs::remove_dir_all(root).unwrap();
    }
}
