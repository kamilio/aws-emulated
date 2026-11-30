#![cfg(all(feature = "cli", unix))]

use serde_json::{Value, json};
use std::{
    fs,
    io::{Read, Write},
    net::TcpStream,
    path::PathBuf,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

struct Process {
    child: Child,
}
impl Process {
    fn stop(&mut self) {
        if self.child.try_wait().unwrap().is_none() {
            Command::new("kill")
                .args(["-TERM", &self.child.id().to_string()])
                .status()
                .unwrap();
            let deadline = Instant::now() + Duration::from_secs(10);
            while self.child.try_wait().unwrap().is_none() {
                assert!(Instant::now() < deadline, "process did not stop");
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    }
}
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
struct Workspace(PathBuf);
impl Workspace {
    fn new() -> Self {
        let path = std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("standalone-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }
    fn server(&self, database: &str) -> Process {
        Process {
            child: Command::new(env!("CARGO_BIN_EXE_aws-mock"))
                .args(["--bind", "127.0.0.1:0", "--data"])
                .arg(self.0.join(database))
                .arg("--endpoint-file")
                .arg(self.0.join("endpoint.json"))
                .env_remove("AWS_MOCK_ENDPOINT")
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap(),
        }
    }
}
impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn announcement(path: &std::path::Path, process: &mut Process) -> Value {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        assert!(
            process.child.try_wait().unwrap().is_none(),
            "process exited before publishing endpoints"
        );
        if let Ok(bytes) = fs::read(path) {
            let document: Value = serde_json::from_slice(&bytes).unwrap();
            if document["pid"] == json!(process.child.id()) {
                return document;
            }
        }
        assert!(Instant::now() < deadline, "endpoints not published");
        std::thread::sleep(Duration::from_millis(20));
    }
}
fn health(endpoint: &str) -> Value {
    let mut socket = TcpStream::connect(endpoint.strip_prefix("http://").unwrap()).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    socket
        .write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .unwrap();
    let mut response = String::new();
    socket.read_to_string(&mut response).unwrap();
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    serde_json::from_str(response.split_once("\r\n\r\n").unwrap().1).unwrap()
}

#[test]
fn endpoint_publication_has_assigned_ports_exclusive_ownership_and_crash_recovery() {
    let workspace = Workspace::new();
    let path = workspace.0.join("endpoint.json");
    let mut first = workspace.server("first.sqlite");
    let document = announcement(&path, &mut first);
    for endpoint in document["services"].as_object().unwrap().values() {
        let endpoint = endpoint.as_str().unwrap();
        assert!(!endpoint.ends_with(":0"));
        let result = health(endpoint);
        assert_eq!(result["status"], "running");
        assert_eq!(
            result["services"]
                .as_object()
                .unwrap()
                .keys()
                .collect::<Vec<_>>(),
            document["services"]
                .as_object()
                .unwrap()
                .keys()
                .collect::<Vec<_>>()
        );
    }
    let mut duplicate = workspace.server("second.sqlite");
    assert!(!duplicate.child.wait().unwrap().success());
    assert_eq!(
        serde_json::from_slice::<Value>(&fs::read(&path).unwrap()).unwrap(),
        document
    );
    assert!(!workspace.0.join("second.sqlite").exists());
    first.child.kill().unwrap();
    first.child.wait().unwrap();
    assert!(path.exists());
    let mut restarted = workspace.server("first.sqlite");
    let replacement = announcement(&path, &mut restarted);
    assert_ne!(replacement["pid"], document["pid"]);
    restarted.stop();
    assert!(!path.exists());
    assert!(workspace.0.join("first.sqlite").exists());
}
