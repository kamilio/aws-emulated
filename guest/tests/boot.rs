#![cfg(all(target_os = "linux", target_arch = "x86_64"))]

use serde_json::json;
use std::{
    ffi::CString,
    fs,
    io::{Read, Write},
    net::TcpListener,
    os::unix::{ffi::OsStrExt, fs::PermissionsExt},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::atomic::{AtomicUsize, Ordering},
    time::{Duration, Instant},
};

struct Workspace(PathBuf);
impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
struct Process(Child);
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .to_owned()
}
fn mapped(path: &Path, uid: u32, gid: u32, mode: u32) {
    let path = CString::new(path.as_os_str().as_bytes()).unwrap();
    for (name, value) in [
        (c"user.virtfs.uid", uid),
        (c"user.virtfs.gid", gid),
        (c"user.virtfs.mode", mode),
    ] {
        let bytes = value.to_le_bytes();
        assert_eq!(
            unsafe {
                libc::setxattr(
                    path.as_ptr(),
                    name.as_ptr(),
                    bytes.as_ptr().cast(),
                    bytes.len(),
                    0,
                )
            },
            0,
            "{}",
            std::io::Error::last_os_error()
        );
    }
}
fn directory(path: &Path) {
    fs::create_dir(path).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
    mapped(path, 0, 0, libc::S_IFDIR | 0o755);
}
fn file(path: &Path, bytes: &[u8], uid: u32, gid: u32, mode: u32) {
    fs::write(path, bytes).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
    mapped(path, uid, gid, mode);
}
fn boot(mode: &str) -> String {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let repo = root();
    let workspace = Workspace(repo.join(".work").join(format!(
        "guest-boot-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )));
    fs::create_dir_all(workspace.0.parent().unwrap()).unwrap();
    fs::create_dir(&workspace.0).unwrap();
    let runtime = std::env::var_os("AWS_MOCK_GUEST_RUNTIME")
        .map(PathBuf::from)
        .unwrap_or_else(|| repo.join(".tools/lambda-vm"));
    let qemu = std::env::var_os("AWS_MOCK_QEMU")
        .map(PathBuf::from)
        .unwrap_or_else(|| repo.join(".tools/qemu/run"));
    assert!(
        runtime.join("init").is_file(),
        "run scripts/install-lambda-vm.sh first"
    );
    let image = workspace.0.join("image");
    directory(&image);
    for name in ["app", "etc", "scratch", "run", "proc", "sys", "dev"] {
        directory(&image.join(name));
    }
    let output = Command::new("rustc")
        .args(["--edition=2024", "--target=x86_64-unknown-linux-musl", "-O"])
        .arg(repo.join("guest/tests/fixtures/workload.rs"))
        .arg("-o")
        .arg(image.join("workload"))
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    fs::set_permissions(image.join("workload"), fs::Permissions::from_mode(0o600)).unwrap();
    mapped(&image.join("workload"), 0, 0, libc::S_IFREG | 0o755);
    fs::copy(image.join("workload"), image.join("setuid-workload")).unwrap();
    mapped(&image.join("setuid-workload"), 0, 0, libc::S_IFREG | 0o4755);
    file(&image.join("tmp"), b"/scratch", 0, 0, libc::S_IFLNK | 0o777);
    file(
        &image.join("run/resolv.conf"),
        b"",
        0,
        0,
        libc::S_IFREG | 0o644,
    );
    file(
        &image.join("etc/resolv.conf"),
        b"/run/resolv.conf",
        0,
        0,
        libc::S_IFLNK | 0o777,
    );
    file(
        &image.join("app/data"),
        b"image data",
        123,
        456,
        libc::S_IFREG | 0o644,
    );
    file(
        &image.join("app/private"),
        b"private",
        0,
        0,
        libc::S_IFREG | 0o600,
    );
    file(
        &image.join("app/link"),
        b"data",
        0,
        0,
        libc::S_IFLNK | 0o777,
    );
    fs::hard_link(image.join("app/data"), image.join("app/hardlink")).unwrap();
    let callback = TcpListener::bind("127.0.0.1:0").unwrap();
    callback.set_nonblocking(true).unwrap();
    let config = json!({"memoryMiB":128,"directory":"/app","environment":{"IMAGE_ENV":"value with spaces and = equals", "CALLBACK":format!("10.0.2.2:{}",callback.local_addr().unwrap().port())},"command":[if mode=="missing" {"/missing"} else {"/workload"},mode]});
    let initrd = workspace.0.join("initrd");
    fs::create_dir(&initrd).unwrap();
    let mut paths = vec![".".to_owned()];
    for name in ["dev", "proc", "sys", "root", "modules"] {
        fs::create_dir(initrd.join(name)).unwrap();
        paths.push(name.into());
    }
    fs::copy(runtime.join("init"), initrd.join("init")).unwrap();
    fs::write(
        initrd.join("config.json"),
        serde_json::to_vec(&config).unwrap(),
    )
    .unwrap();
    fs::write(initrd.join("resolv.conf"), "nameserver 10.0.2.3\n").unwrap();
    paths.extend(["init".into(), "config.json".into(), "resolv.conf".into()]);
    for entry in fs::read_dir(runtime.join("modules")).unwrap() {
        let entry = entry.unwrap();
        fs::copy(entry.path(), initrd.join("modules").join(entry.file_name())).unwrap();
        paths.push(format!("modules/{}", entry.file_name().to_str().unwrap()));
    }
    let archive = workspace.0.join("initramfs.cpio");
    let mut cpio = Process(
        Command::new("cpio")
            .args(["-o", "-H", "newc", "--quiet"])
            .current_dir(&initrd)
            .stdin(Stdio::piped())
            .stdout(fs::File::create(&archive).unwrap())
            .spawn()
            .unwrap(),
    );
    cpio.0
        .stdin
        .take()
        .unwrap()
        .write_all((paths.join("\n") + "\n").as_bytes())
        .unwrap();
    assert!(cpio.0.wait().unwrap().success());
    let disk = workspace.0.join("tmp.ext4");
    fs::File::create(&disk)
        .unwrap()
        .set_len(256 * 1024 * 1024)
        .unwrap();
    let format = Command::new("mke2fs")
        .args(["-q", "-F", "-t", "ext4", "-m", "0"])
        .arg(&disk)
        .output()
        .unwrap();
    assert!(
        format.status.success(),
        "{}",
        String::from_utf8_lossy(&format.stderr)
    );
    let log = workspace.0.join("console.log");
    let output = fs::File::create(&log).unwrap();
    let mut process = Process(
        Command::new(qemu)
            .args([
                "-accel",
                "tcg,thread=multi",
                "-machine",
                "q35",
                "-cpu",
                "max",
                "-m",
                "256",
                "-smp",
                "1",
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
            .arg(archive)
            .args([
                "-append",
                "console=ttyS0 rdinit=/init quiet panic=1 net.ifnames=0 aws-emulated-guest=1",
                "-netdev",
                "user,id=network",
                "-device",
                "virtio-net-pci,netdev=network,romfile=",
                "-drive",
            ])
            .arg(format!("file={},format=raw,if=virtio", disk.display()))
            .arg("-fsdev")
            .arg(format!(
                "local,id=image,path={},security_model=mapped-xattr,readonly=on",
                image.display()
            ))
            .args(["-device", "virtio-9p-pci,fsdev=image,mount_tag=image"])
            .arg("-chardev")
            .arg(format!(
                "file,id=metrics,path={}",
                workspace.0.join("metrics.log").display()
            ))
            .args(["-device", "isa-serial,chardev=metrics,index=1"])
            .env("HOST_SECRET", "must-not-reach-the-image")
            .stdin(Stdio::null())
            .stdout(output.try_clone().unwrap())
            .stderr(output)
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut callbacks = 0;
    loop {
        if let Ok((mut socket, _)) = callback.accept() {
            socket
                .set_read_timeout(Some(Duration::from_secs(2)))
                .unwrap();
            socket
                .set_write_timeout(Some(Duration::from_secs(2)))
                .unwrap();
            let mut request = [0; 4096];
            let n = socket.read(&mut request).unwrap();
            assert!(request[..n].starts_with(b"GET /native HTTP/1.1"));
            socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 15\r\nConnection: close\r\n\r\nnative-callback").unwrap();
            callbacks += 1;
        }
        if let Some(status) = process.0.try_wait().unwrap() {
            assert!(status.success(), "{}", fs::read_to_string(&log).unwrap());
            break;
        }
        assert!(
            Instant::now() < deadline,
            "VM timeout: {}",
            fs::read_to_string(&log).unwrap()
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    if mode == "filesystem" {
        assert_eq!(callbacks, 1);
    }
    fs::read_to_string(log).unwrap()
}

#[test]
#[ignore = "requires the installed native VM runtime, QEMU, cpio, mke2fs and the musl Rust target"]
fn readonly_image_metadata_disk_and_host_callback() {
    let log = boot("filesystem");
    assert!(log.contains("filesystem-and-callback-ok"), "{log}");
    assert!(
        log.contains("AWS_EMULATED_GUEST_EXIT exit status: 0"),
        "{log}"
    );
    assert!(!log.contains("AWS_EMULATED_GUEST_ERROR"), "{log}");
}
#[test]
#[ignore = "requires the installed native VM runtime, QEMU, cpio, mke2fs and the musl Rust target"]
fn memory_limit_kills_the_workload_without_killing_init() {
    let log = boot("memory");
    assert!(log.contains("allocating-past-function-limit"), "{log}");
    assert!(log.contains("AWS_EMULATED_GUEST_EXIT signal: 9"), "{log}");
    assert!(!log.contains("memory-limit-not-enforced"), "{log}");
    let peak: u64 = log
        .lines()
        .find_map(|s| s.strip_prefix("AWS_EMULATED_GUEST_MEMORY "))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(
        (120 * 1024 * 1024..=128 * 1024 * 1024).contains(&peak),
        "{log}"
    );
}
#[test]
#[ignore = "requires the installed native VM runtime, QEMU, cpio, mke2fs and the musl Rust target"]
fn init_reaps_orphaned_descendants() {
    let log = boot("orphans");
    assert!(log.contains("orphans-reaped"), "{log}");
    assert!(
        log.contains("AWS_EMULATED_GUEST_EXIT exit status: 0"),
        "{log}"
    );
}
#[test]
#[ignore = "requires the installed native VM runtime, QEMU, cpio, mke2fs and the musl Rust target"]
fn command_exit_and_startup_errors_are_reported() {
    let log = boot("failure");
    assert!(
        log.contains("AWS_EMULATED_GUEST_EXIT exit status: 42"),
        "{log}"
    );
    let log = boot("missing");
    assert!(log.contains("AWS_EMULATED_GUEST_ERROR"), "{log}");
    assert!(!log.contains("AWS_EMULATED_GUEST_EXIT"), "{log}");
}

#[test]
fn init_refuses_to_run_as_a_host_process() {
    let output = Command::new(env!("CARGO_BIN_EXE_aws-emulated-guest"))
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&output.stderr).contains("only as the workload VM"));
}
