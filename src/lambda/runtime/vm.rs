//! Execute an image's own userspace in an unprivileged QEMU process.
use super::*;
use std::{
    fs,
    io::{Read, Write},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
};

struct Workspace(Option<PathBuf>);
impl Drop for Workspace {
    fn drop(&mut self) {
        if let Some(path) = &self.0 {
            let _ = fs::remove_dir_all(path);
        }
    }
}
fn io(error: std::io::Error) -> Error {
    Error::internal(format!("Lambda image VM: {error}"))
}

// Linux's newc initramfs format; only our known directories, runtime and config
// enter this archive. OCI files remain in the separate read-only image tree.
fn cpio(
    output: &mut fs::File,
    name: &str,
    mode: u32,
    mut data: impl Read,
    size: u64,
) -> Result<(), Error> {
    let size = u32::try_from(size).map_err(|_| invalid("Guest initramfs file is too large"))?;
    write!(output, "070701{:08x}{mode:08x}{:08x}{:08x}{:08x}{:08x}{size:08x}{:08x}{:08x}{:08x}{:08x}{:08x}{:08x}", 0, 0, 0, 1, 0, 0, 0, 0, 0, name.len()+1, 0).map_err(io)?;
    output.write_all(name.as_bytes()).map_err(io)?;
    output.write_all(&[0]).map_err(io)?;
    output
        .write_all(&[0; 3][..(4 - (110 + name.len() + 1) % 4) % 4])
        .map_err(io)?;
    let copied = std::io::copy(&mut data, output).map_err(io)?;
    if copied != u64::from(size) {
        return Err(Error::internal(
            "Guest runtime changed while preparing initramfs",
        ));
    }
    output
        .write_all(&[0; 3][..(4 - size as usize % 4) % 4])
        .map_err(io)
}

pub(super) async fn start(
    runtimes: &Runtimes,
    name: &str,
    config: &Value,
    image: &Value,
    environment: BTreeMap<String, String>,
) -> Result<native::Process, Error> {
    let (qemu, runtime) = runtimes.image_vm.as_ref().expect("image VM selected");
    let runtime = fs::canonicalize(runtime).map_err(|error| Error::internal(format!("Install the native image runtime with scripts/install-lambda-vm.sh or set --lambda-vm: {error}")))?;
    for file in ["vmlinuz", "init", "modules/order"] {
        if !runtime.join(file).is_file() {
            return Err(Error::internal(format!(
                "Missing guest runtime file {file}; run scripts/install-lambda-vm.sh"
            )));
        }
    }
    let manifest: Value = serde_json::from_str(
        image["Manifest"]
            .as_str()
            .ok_or_else(|| invalid("Missing image manifest"))?,
    )?;
    let compressed = manifest["layers"]
        .as_array()
        .ok_or_else(|| invalid("Missing image layers"))?
        .iter()
        .try_fold(0u64, |size, layer| {
            size.checked_add(layer["size"].as_u64()?)
        })
        .ok_or_else(|| invalid("Invalid image size"))?;
    if compressed > 10 * 1024 * 1024 * 1024 {
        return Err(invalid("Image exceeds 10 GiB"));
    }
    let directory = runtimes.native_root.join(name);
    fs::DirBuilder::new()
        .mode(0o700)
        .create(&directory)
        .map_err(io)?;
    let workspace = Workspace(Some(directory.clone()));
    let archive = directory.join("image.tar");
    let output = tokio::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&archive)
        .await
        .map_err(io)?;
    crate::container_image::archive(
        &runtimes.store,
        image,
        "native-image",
        output,
        #[cfg(feature = "discovery")]
        runtimes.services.as_ref(),
    )
    .await?;
    let deployment = image.clone();
    // The worker owns cleanup even if the initiating invocation is cancelled.
    let mut workspace = tokio::task::spawn_blocking(move || {
        let path = workspace.0.as_ref().expect("owned workspace");
        crate::container_image::filesystem::unpack(&archive, &deployment, &path.join("image"))?;
        fs::remove_file(archive).map_err(io)?;
        Ok::<_, Error>(workspace)
    })
    .await
    .map_err(|error| Error::internal(format!("Image preparation failed: {error}")))??;
    let defaults = &image["ImageConfiguration"]["config"];
    let mut env = BTreeMap::new();
    if let Some(values) = defaults["Env"].as_array() {
        for value in values {
            let (key, value) = value
                .as_str()
                .and_then(|v| v.split_once('='))
                .ok_or_else(|| invalid("Invalid image environment"))?;
            env.insert(key.to_string(), value.to_string());
        }
    }
    env.extend(environment);
    let (entry, mut command) = image::command(image, config)?;
    if !entry.is_empty() {
        command.insert(0, entry);
    }
    let directory_override = config["ImageConfigResponse"]["ImageConfig"]["WorkingDirectory"]
        .as_str()
        .filter(|v| !v.is_empty());
    let workdir = directory_override
        .or_else(|| defaults["WorkingDir"].as_str().filter(|v| !v.is_empty()))
        .unwrap_or("/");
    let memory = config["MemorySize"]
        .as_u64()
        .filter(|v| (128..=10240).contains(v))
        .ok_or_else(|| invalid("Invalid function memory"))?;
    let temp = config["EphemeralStorage"]["Size"]
        .as_u64()
        .filter(|v| (512..=10240).contains(v))
        .ok_or_else(|| invalid("Invalid function temporary storage"))?;
    let config = serde_json::to_vec(
        &json!({"command":command,"environment":env,"directory":workdir,"memoryMiB":memory}),
    )?;
    let initramfs = directory.join("initramfs.cpio");
    let mut output = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&initramfs)
        .map_err(io)?;
    for name in ["dev", "proc", "sys", "root", "modules"] {
        cpio(&mut output, name, 0o40755, &b""[..], 0)?;
    }
    let init = fs::File::open(runtime.join("init")).map_err(io)?;
    let size = init.metadata().map_err(io)?.len();
    cpio(&mut output, "init", 0o100755, init, size)?;
    let order = fs::read_to_string(runtime.join("modules/order")).map_err(io)?;
    for name in order.lines() {
        if name.contains('/') || !name.ends_with(".ko") {
            return Err(invalid("Invalid guest runtime module inventory"));
        }
        let file = fs::File::open(runtime.join("modules").join(name)).map_err(io)?;
        let size = file.metadata().map_err(io)?.len();
        cpio(
            &mut output,
            &format!("modules/{name}"),
            0o100644,
            file,
            size,
        )?;
    }
    cpio(
        &mut output,
        "modules/order",
        0o100644,
        order.as_bytes(),
        order.len() as u64,
    )?;
    cpio(
        &mut output,
        "config.json",
        0o100600,
        &config[..],
        config.len() as u64,
    )?;
    let dns = b"nameserver 10.0.2.3\n";
    cpio(
        &mut output,
        "resolv.conf",
        0o100644,
        &dns[..],
        dns.len() as u64,
    )?;
    cpio(&mut output, "TRAILER!!!", 0, &b""[..], 0)?;
    drop(output);
    let disk = directory.join("tmp.ext4");
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&disk)
        .map_err(io)?
        .set_len(temp * 1024 * 1024)
        .map_err(io)?;
    let format = tokio::time::timeout(
        Duration::from_secs(30),
        Command::new("mke2fs")
            .args(["-q", "-F", "-t", "ext4", "-m", "0"])
            .arg(&disk)
            .kill_on_drop(true)
            .output(),
    )
    .await
    .map_err(|_| Error::internal("Formatting Lambda temporary storage timed out"))?
    .map_err(|error| {
        Error::internal(format!(
            "Native image functions require mke2fs on PATH: {error}"
        ))
    })?;
    if !format.status.success() {
        return Err(Error::internal(format!(
            "Formatting Lambda temporary storage failed: {}",
            String::from_utf8_lossy(&format.stderr)
        )));
    }
    let metrics = directory.join("metrics.log");
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&metrics)
        .map_err(io)?;
    let option_path = |path: &Path| -> Result<String, Error> {
        path.to_str()
            .map(|v| v.replace(',', ",,"))
            .ok_or_else(|| invalid("Native VM paths must be UTF-8"))
    };
    let mut command = Command::new(qemu);
    // KVM when available; QEMU's second accelerator provides unprivileged TCG fallback.
    if fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/kvm")
        .is_ok()
    {
        command.args(["-accel", "kvm"]);
    }
    command
        .args([
            "-accel",
            "tcg,thread=multi",
            "-machine",
            "q35",
            "-cpu",
            "max",
            "-m",
        ])
        .arg((memory + 128).to_string())
        .arg("-smp")
        .arg(memory.div_ceil(1769).clamp(1, 6).to_string())
        .args([
            "-nodefaults",
            "-display",
            "none",
            "-monitor",
            "none",
            "-serial",
            "stdio",
            "-no-reboot",
            "-kernel",
        ])
        .arg(runtime.join("vmlinuz"))
        .arg("-initrd")
        .arg(initramfs)
        .args([
            "-append",
            "console=ttyS0 rdinit=/init quiet panic=1 net.ifnames=0 aws-emulated-guest=1",
            "-netdev",
            "user,id=network",
            "-device",
            "virtio-net-pci,netdev=network,romfile=",
            "-drive",
        ])
        .arg(format!("file={},format=raw,if=virtio", option_path(&disk)?))
        .arg("-fsdev")
        .arg(format!(
            "local,id=image,path={},security_model=mapped-xattr,readonly=on",
            option_path(&directory.join("image"))?
        ))
        .args([
            "-device",
            "virtio-9p-pci,fsdev=image,mount_tag=image",
            "-chardev",
        ])
        .arg(format!("file,id=metrics,path={}", option_path(&metrics)?))
        .args(["-device", "isa-serial,chardev=metrics,index=1"]);
    let process = native::Process::spawn(&mut command, &directory, true)?;
    workspace.0.take();
    Ok(process)
}
