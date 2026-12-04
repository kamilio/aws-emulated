//! A static image executable for real VM tests; no host interpreter or Docker needed.
use std::{
    fs,
    io::{Read, Write},
    net::TcpStream,
    os::unix::fs::MetadataExt,
    process::Command,
    time::{Duration, Instant},
};

fn identity() {
    let status = fs::read_to_string("/proc/self/status").unwrap();
    assert!(
        status.lines().any(|s| s == "Uid:\t1000\t1000\t1000\t1000"),
        "{status}"
    );
    assert!(
        status.lines().any(|s| s == "Gid:\t1000\t1000\t1000\t1000"),
        "{status}"
    );
    assert!(status.lines().any(|s| s == "NoNewPrivs:\t1"), "{status}");
}

fn main() {
    let mode = std::env::args().nth(1).unwrap();
    match mode.as_str() {
        "filesystem" => {
            identity();
            assert_eq!(
                fs::read_to_string("/etc/resolv.conf").unwrap(),
                "nameserver 10.0.2.3\n"
            );
            assert_eq!(std::env::current_dir().unwrap().to_str(), Some("/app"));
            assert_eq!(
                std::env::var("IMAGE_ENV").unwrap(),
                "value with spaces and = equals"
            );
            assert!(std::env::var_os("HOST_SECRET").is_none());
            assert_eq!(fs::read_to_string("link").unwrap(), "image data");
            assert_eq!(fs::read_link("link").unwrap().to_str(), Some("data"));
            let data = fs::metadata("data").unwrap();
            assert_eq!(
                (data.uid(), data.gid(), data.mode() & 0o7777),
                (123, 456, 0o644)
            );
            assert_eq!(data.ino(), fs::metadata("hardlink").unwrap().ino());
            assert_eq!(
                fs::read("private").unwrap_err().kind(),
                std::io::ErrorKind::PermissionDenied
            );
            assert_eq!(
                fs::write("/outside", b"no").unwrap_err().raw_os_error(),
                Some(30)
            );
            assert_eq!(fs::metadata("/tmp").unwrap().mode() & 0o7777, 0o1777);
            let mut disk = fs::File::create("/tmp/large").unwrap();
            let chunk = vec![0x7b; 1024 * 1024];
            // More than the function's 128 MiB allowance: disk storage must be reclaimable.
            for _ in 0..192 {
                disk.write_all(&chunk).unwrap();
            }
            disk.sync_all().unwrap();
            assert_eq!(disk.metadata().unwrap().len(), 192 * 1024 * 1024);
            fs::write("/tmp/executable", b"test").unwrap();
            assert!(
                Command::new("/setuid-workload")
                    .arg("identity")
                    .status()
                    .unwrap()
                    .success()
            );
            let callback = std::env::var("CALLBACK").unwrap();
            let mut socket = TcpStream::connect(callback).unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            socket
                .write_all(b"GET /native HTTP/1.1\r\nHost: local\r\nConnection: close\r\n\r\n")
                .unwrap();
            let mut response = String::new();
            socket.read_to_string(&mut response).unwrap();
            assert!(response.ends_with("native-callback"), "{response}");
            eprintln!("filesystem-and-callback-ok");
        }
        "identity" => identity(),
        "memory" => {
            println!("allocating-past-function-limit");
            let mut allocations = Vec::new();
            for _ in 0..48 {
                let mut bytes = vec![0u8; 8 * 1024 * 1024];
                for offset in (0..bytes.len()).step_by(4096) {
                    unsafe {
                        std::ptr::write_volatile(bytes.as_mut_ptr().add(offset), 1);
                    }
                }
                allocations.push(bytes);
            }
            println!(
                "memory-limit-not-enforced {}",
                std::hint::black_box(allocations).len()
            );
        }
        "orphans" => {
            for _ in 0..8 {
                assert!(
                    Command::new("/workload")
                        .arg("orphan-parent")
                        .status()
                        .unwrap()
                        .success()
                );
                let pid = fs::read_to_string("/tmp/orphan-pid").unwrap();
                let deadline = Instant::now() + Duration::from_secs(5);
                while fs::metadata(format!("/proc/{pid}")).is_ok() {
                    assert!(Instant::now() < deadline, "orphan {pid} was not reaped");
                    std::thread::sleep(Duration::from_millis(10));
                }
            }
            println!("orphans-reaped");
        }
        "orphan-parent" => {
            let child = Command::new("/workload")
                .arg("orphan-child")
                .spawn()
                .unwrap();
            fs::write("/tmp/orphan-pid", child.id().to_string()).unwrap();
        }
        "orphan-child" => std::thread::sleep(Duration::from_millis(100)),
        "failure" => std::process::exit(42),
        _ => panic!("unknown fixture mode"),
    }
}
