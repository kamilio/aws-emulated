//! A local process supervisor. Each service owns its database and API listener.
use crate::endpoints::Publication;
use serde_json::{Value, json};
use std::{collections::BTreeMap, net::SocketAddr, path::PathBuf, process::Stdio, time::Duration};
use tokio::process::{Child, Command};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(clap::Args)]
pub(crate) struct Args {
    /// Standalone service name and executable, e.g. s3=./bin/s3 (repeatable).
    #[arg(long = "service", required = true, value_parser = parse_service)]
    services: Vec<Service>,
    /// Directory for each service's state and the combined endpoints.json.
    #[arg(long, default_value = "data/stack")]
    data_dir: PathBuf,
}

#[derive(Clone)]
struct Service {
    name: String,
    executable: PathBuf,
}

fn parse_service(value: &str) -> std::result::Result<Service, String> {
    let (name, executable) = value
        .split_once('=')
        .ok_or("Use --service NAME=EXECUTABLE")?;
    if name.is_empty()
        || !name
            .bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-')
    {
        return Err("Service names must contain only lowercase letters, digits and hyphens".into());
    }
    let executable =
        std::fs::canonicalize(executable).map_err(|error| format!("{executable}: {error}"))?;
    if !executable.is_file() {
        return Err("The service executable must be a file".into());
    }
    Ok(Service {
        name: name.into(),
        executable,
    })
}

pub(crate) async fn run(args: Args, mut bind: SocketAddr, tls: bool) -> Result<()> {
    bind.set_port(0);
    let mut names = std::collections::BTreeSet::new();
    for service in &args.services {
        if !names.insert(&service.name) {
            return Err(format!("Duplicate service: {}", service.name).into());
        }
    }
    let publication = Publication::new(&args.data_dir.join("endpoints.json"))?;
    let mut children = Vec::new();
    let result = tokio::select! {
        result = serve(&args, bind, tls, &publication, &mut children) => result,
        _ = crate::shutdown() => Ok(()),
    };
    // Stop advertising the stack before draining it, but retain exclusive ownership.
    publication.clear();
    stop(&mut children).await;
    result
}

async fn serve(
    args: &Args,
    bind: SocketAddr,
    tls: bool,
    publication: &Publication,
    children: &mut Vec<Child>,
) -> Result<()> {
    for service in &args.services {
        let directory = args.data_dir.join(&service.name);
        let mut command = Command::new(&service.executable);
        if tls { command.arg("--tls"); }
        command
            .arg("--bind")
            .arg(bind.to_string())
            .arg("--data")
            .arg(directory.join("state.sqlite"))
            .arg("--endpoint-file")
            .arg(directory.join("endpoint.json"))
            .arg("--service-endpoints")
            .arg(args.data_dir.join("endpoints.json"))
            .env_remove("AWS_MOCK_ENDPOINT")
            .stdin(Stdio::null())
            .kill_on_drop(true);
        #[cfg(target_os = "linux")]
        {
            let parent = nix::unistd::getpid();
            // Only async-signal-safe system calls run between fork and exec.
            unsafe {
                command.pre_exec(move || {
                    nix::sys::prctl::set_pdeathsig(nix::sys::signal::Signal::SIGTERM)?;
                    if nix::unistd::getppid() != parent {
                        return Err(std::io::Error::from_raw_os_error(nix::libc::ECHILD));
                    }
                    Ok(())
                });
            }
        }
        children.push(
            command
                .spawn()
                .map_err(|error| format!("Cannot start {}: {error}", service.name))?,
        );
    }
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(1))
        .build()?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
    let mut endpoints = BTreeMap::new();
    for (index, service) in args.services.iter().enumerate() {
        let path = args.data_dir.join(&service.name).join("endpoint.json");
        loop {
            for (candidate, child) in args.services.iter().zip(children.iter_mut()) {
                if let Some(status) = child.try_wait()? {
                    return Err(
                        format!("{} exited during startup: {status}", candidate.name).into(),
                    );
                }
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(
                    format!("{} did not become ready within 90 seconds", service.name).into(),
                );
            }
            match std::fs::read(&path) {
                Ok(bytes) => {
                    let document: Value = serde_json::from_slice(&bytes)?;
                    // Never reuse a stale announcement from the previous owner.
                    if document["pid"] == json!(children[index].id()) {
                        let services = document["services"]
                            .as_object()
                            .ok_or("Invalid service announcement")?;
                        if services.len() != 1 || !services.contains_key(&service.name) {
                            return Err(format!("{} must enable exactly that service; build a standalone executable with --no-default-features and the matching Cargo service feature", service.name).into());
                        }
                        let endpoint = services[&service.name]
                            .as_str()
                            .ok_or("Invalid service endpoint")?;
                        if let Ok(response) = client.get(format!("{endpoint}/health")).send().await
                            && response.status().is_success()
                            && let Ok(health) = response.json::<Value>().await
                            && health["status"] == "running"
                            && health["services"][&service.name] == "running"
                        {
                            endpoints.insert(service.name.clone(), endpoint.to_owned());
                            break;
                        }
                    }
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    publication.write(&json!({"pid": std::process::id(), "services": endpoints}))?;
    tracing::info!(path = %args.data_dir.join("endpoints.json").display(), "Local stack ready");
    loop {
        for (service, child) in args.services.iter().zip(children.iter_mut()) {
            if let Some(status) = child.try_wait()? {
                return Err(format!("{} exited: {status}", service.name).into());
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn stop(children: &mut [Child]) {
    for child in children.iter_mut() {
        if let Ok(None) = child.try_wait() {
            #[cfg(unix)]
            if let Some(pid) = child.id() {
                let _ = nix::sys::signal::kill(
                    nix::unistd::Pid::from_raw(pid as i32),
                    nix::sys::signal::Signal::SIGTERM,
                );
            }
            #[cfg(not(unix))]
            let _ = child.start_kill();
        }
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    for child in children {
        if tokio::time::timeout_at(deadline, child.wait())
            .await
            .is_err()
        {
            tracing::warn!(
                pid = child.id(),
                "Service did not stop within 15 seconds; terminating it"
            );
            let _ = child.kill().await;
        }
    }
}
