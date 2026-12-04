//! PID 1 for local workload VMs. The image runs with its own libraries and a read-only root.
use serde_json::Value;
use std::{
    ffi::CString,
    fs,
    io::{self, Read, Seek, Write},
    net::Ipv4Addr,
    os::{
        fd::{AsRawFd, FromRawFd, OwnedFd},
        unix::{
            fs::PermissionsExt,
            process::{CommandExt, ExitStatusExt},
        },
    },
    process::Command,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

fn mount(
    source: &str,
    target: &str,
    kind: &str,
    flags: libc::c_ulong,
    options: &str,
) -> Result<()> {
    let source = CString::new(source)?;
    let target = CString::new(target)?;
    let kind = CString::new(kind)?;
    let options = CString::new(options)?;
    if unsafe {
        libc::mount(
            source.as_ptr(),
            target.as_ptr(),
            kind.as_ptr(),
            flags,
            options.as_ptr().cast(),
        )
    } != 0
    {
        return Err(format!(
            "mount {}: {}",
            target.to_string_lossy(),
            io::Error::last_os_error()
        )
        .into());
    }
    Ok(())
}

fn sockaddr(ip: Ipv4Addr) -> libc::sockaddr {
    let address = libc::sockaddr_in {
        sin_family: libc::AF_INET as _,
        sin_port: 0,
        sin_addr: libc::in_addr {
            s_addr: u32::from_ne_bytes(ip.octets()),
        },
        sin_zero: [0; 8],
    };
    unsafe { std::mem::transmute(address) }
}

fn interface(
    socket: &OwnedFd,
    name: &str,
    operation: libc::Ioctl,
    ip: Option<Ipv4Addr>,
) -> Result<()> {
    let mut request: libc::ifreq = unsafe { std::mem::zeroed() };
    for (target, source) in request.ifr_name.iter_mut().zip(name.bytes()) {
        *target = source as _;
    }
    if let Some(ip) = ip {
        request.ifr_ifru.ifru_addr = sockaddr(ip);
    } else {
        request.ifr_ifru.ifru_flags = (libc::IFF_UP | libc::IFF_RUNNING) as _;
    }
    if unsafe { libc::ioctl(socket.as_raw_fd(), operation, &request) } != 0 {
        return Err(format!("configure {name}: {}", io::Error::last_os_error()).into());
    }
    Ok(())
}

fn network() -> Result<()> {
    let fd = unsafe { libc::socket(libc::AF_INET, libc::SOCK_DGRAM | libc::SOCK_CLOEXEC, 0) };
    if fd < 0 {
        return Err(io::Error::last_os_error().into());
    }
    let socket = unsafe { OwnedFd::from_raw_fd(fd) };
    interface(&socket, "lo", libc::SIOCSIFFLAGS as _, None)?;
    interface(
        &socket,
        "eth0",
        libc::SIOCSIFADDR as _,
        Some(Ipv4Addr::new(10, 0, 2, 15)),
    )?;
    interface(
        &socket,
        "eth0",
        libc::SIOCSIFNETMASK as _,
        Some(Ipv4Addr::new(255, 255, 255, 0)),
    )?;
    interface(&socket, "eth0", libc::SIOCSIFFLAGS as _, None)?;
    let mut route: libc::rtentry = unsafe { std::mem::zeroed() };
    route.rt_dst = sockaddr(Ipv4Addr::UNSPECIFIED);
    route.rt_genmask = sockaddr(Ipv4Addr::UNSPECIFIED);
    route.rt_gateway = sockaddr(Ipv4Addr::new(10, 0, 2, 2));
    route.rt_flags = (libc::RTF_UP | libc::RTF_GATEWAY) as _;
    if unsafe { libc::ioctl(socket.as_raw_fd(), libc::SIOCADDRT as _, &route) } != 0 {
        return Err(io::Error::last_os_error().into());
    }
    Ok(())
}

fn run() -> Result<()> {
    mount("devtmpfs", "/dev", "devtmpfs", 0, "")?;
    let console = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/console")?;
    for fd in 0..3 {
        if unsafe { libc::dup2(console.as_raw_fd(), fd) } < 0 {
            return Err(io::Error::last_os_error().into());
        }
    }
    mount("proc", "/proc", "proc", 0, "")?;
    if !fs::read_to_string("/proc/cmdline")?
        .split_whitespace()
        .any(|v| v == "aws-emulated-guest=1")
    {
        return Err("missing guest boot marker".into());
    }
    mount("sysfs", "/sys", "sysfs", 0, "")?;
    for name in fs::read_to_string("/modules/order")?.lines() {
        let bytes = fs::read(format!("/modules/{name}"))?;
        if unsafe {
            libc::syscall(
                libc::SYS_init_module,
                bytes.as_ptr(),
                bytes.len(),
                c"".as_ptr(),
            )
        } != 0
        {
            return Err(format!("module {name}: {}", io::Error::last_os_error()).into());
        }
    }
    network()?;
    let config: Value = serde_json::from_slice(&fs::read("/config.json")?)?;
    let memory = config["memoryMiB"]
        .as_u64()
        .filter(|v| (128..=10240).contains(v))
        .ok_or("invalid memory size")?;
    mount(
        "cgroup2",
        "/sys/fs/cgroup",
        "cgroup2",
        libc::MS_NOSUID | libc::MS_NODEV | libc::MS_NOEXEC,
        "",
    )?;
    fs::write("/sys/fs/cgroup/cgroup.subtree_control", "+memory")?;
    fs::create_dir("/sys/fs/cgroup/function")?;
    fs::write(
        "/sys/fs/cgroup/function/memory.max",
        (memory * 1024 * 1024).to_string(),
    )?;
    fs::write("/sys/fs/cgroup/function/memory.swap.max", "0")?;
    fs::write("/sys/fs/cgroup/function/memory.oom.group", "1")?;
    let group = fs::OpenOptions::new()
        .write(true)
        .open("/sys/fs/cgroup/function/cgroup.procs")?;
    let mut peak = fs::File::open("/sys/fs/cgroup/function/memory.peak")?;
    let metrics_peak = fs::File::open("/sys/fs/cgroup/function/memory.peak")?;
    let metrics_events = fs::File::open("/sys/fs/cgroup/function/memory.events")?;
    let metrics = fs::OpenOptions::new().write(true).open("/dev/ttyS1")?;
    let metrics = std::sync::Arc::new(std::sync::Mutex::new((
        metrics_peak,
        metrics_events,
        metrics,
    )));
    mount(
        "image",
        "/root",
        "9p",
        libc::MS_RDONLY | libc::MS_NODEV,
        "trans=virtio,version=9p2000.L,cache=mmap,msize=262144",
    )?;
    // Resolve absolute image symlinks relative to the image for every mount.
    // Keep the initrd DNS file open so it remains bind-mountable after chroot.
    let resolver = fs::File::open("/resolv.conf")?;
    if unsafe { libc::chroot(c"/root".as_ptr()) } != 0 {
        return Err(io::Error::last_os_error().into());
    }
    std::env::set_current_dir("/")?;
    mount("devtmpfs", "/dev", "devtmpfs", libc::MS_NOSUID, "")?;
    mount(
        "/dev/vda",
        "/tmp",
        "ext4",
        libc::MS_NOSUID | libc::MS_NODEV,
        "",
    )?;
    fs::set_permissions("/tmp", fs::Permissions::from_mode(0o1777))?;
    mount(
        "proc",
        "/proc",
        "proc",
        libc::MS_NOSUID | libc::MS_NODEV | libc::MS_NOEXEC,
        "",
    )?;
    mount(
        "sysfs",
        "/sys",
        "sysfs",
        libc::MS_RDONLY | libc::MS_NOSUID | libc::MS_NODEV | libc::MS_NOEXEC,
        "",
    )?;
    mount(
        &format!("/proc/self/fd/{}", resolver.as_raw_fd()),
        "/etc/resolv.conf",
        "",
        libc::MS_BIND,
        "",
    )?;
    for (name, target) in [
        ("fd", "/proc/self/fd"),
        ("stdin", "/proc/self/fd/0"),
        ("stdout", "/proc/self/fd/1"),
        ("stderr", "/proc/self/fd/2"),
    ] {
        std::os::unix::fs::symlink(target, format!("/dev/{name}"))?;
    }
    let command = config["command"]
        .as_array()
        .ok_or("missing image command")?
        .iter()
        .map(|v| v.as_str().ok_or("invalid image command"))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let (executable, arguments) = command.split_first().ok_or("empty image command")?;
    let environment = config["environment"]
        .as_object()
        .ok_or("missing image environment")?
        .iter()
        .map(|(k, v)| Ok((k, v.as_str().ok_or("invalid environment value")?)))
        .collect::<std::result::Result<Vec<_>, &str>>()?;
    let workdir = config["directory"]
        .as_str()
        .ok_or("missing working directory")?;
    let mut process = Command::new(executable);
    process
        .args(arguments)
        .env_clear()
        .envs(environment)
        .current_dir(workdir);
    unsafe {
        process.pre_exec(move || {
            if libc::write(group.as_raw_fd(), b"0".as_ptr().cast(), 1) != 1
                || libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != 0
            {
                return Err(io::Error::last_os_error());
            }
            if libc::setgroups(0, std::ptr::null()) != 0
                || libc::setgid(1000) != 0
                || libc::setuid(1000) != 0
            {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let child = process.spawn()?;
    let reporting = metrics.clone();
    std::thread::spawn(move || {
        loop {
            if let Err(error) = report_memory(&reporting) {
                eprintln!("AWS_EMULATED_GUEST_METRICS_ERROR {error}");
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
    });
    // PID 1 must also reap descendants orphaned by the image command.
    let status = loop {
        let mut status = 0;
        let pid = unsafe { libc::waitpid(-1, &mut status, 0) };
        if pid < 0 {
            let error = io::Error::last_os_error();
            if error.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(error.into());
        }
        if pid as u32 == child.id() {
            break std::process::ExitStatus::from_raw(status);
        }
    };
    report_memory(&metrics)?;
    let mut bytes = String::new();
    peak.read_to_string(&mut bytes)?;
    eprintln!("AWS_EMULATED_GUEST_MEMORY {}", bytes.trim());
    eprintln!("AWS_EMULATED_GUEST_EXIT {status}");
    Ok(())
}

fn report_memory(metrics: &std::sync::Mutex<(fs::File, fs::File, fs::File)>) -> Result<()> {
    let mut metrics = metrics.lock().expect("guest metrics");
    let (peak, events, output) = &mut *metrics;
    peak.rewind()?;
    events.rewind()?;
    let mut bytes = String::new();
    peak.read_to_string(&mut bytes)?;
    let mut values = String::new();
    events.read_to_string(&mut values)?;
    let killed = values
        .lines()
        .find_map(|line| line.strip_prefix("oom_kill "))
        .unwrap_or("0");
    writeln!(output, "{} {}", bytes.trim(), killed)?;
    Ok(())
}

fn main() {
    if std::process::id() != 1 {
        eprintln!("This executable runs only as the workload VM's init process.");
        std::process::exit(2);
    }
    if let Err(error) = run() {
        eprintln!("AWS_EMULATED_GUEST_ERROR {error}");
    }
    unsafe {
        libc::sync();
        libc::reboot(libc::RB_POWER_OFF);
    }
    loop {
        std::thread::park();
    }
}
