//! A local process supervisor. Each service owns its database and API listener.
use crate::endpoints::Publication;
use serde_json::{Value, json};
use std::{collections::BTreeMap, ffi::OsString, net::SocketAddr, path::PathBuf, process::Stdio, time::Duration};
use tokio::process::{Child, Command};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(clap::Args)]
pub(crate) struct Args {
    /// Standalone NAME=EXECUTABLE; aws=EXECUTABLE accepts a combined build.
    /// Defaults to this executable's AWS services.
    #[arg(long = "service", value_parser = parse_service)]
    services: Vec<Service>,
    /// Bootstrap account and region for setup, dependencies and applications.
    #[arg(long, default_value = "000000000000")]
    account: String,
    #[arg(long, default_value = "us-east-1")]
    region: String,
    /// Start an HTTP fixture listener alongside AWS services.
    #[arg(long)]
    mocks: Option<PathBuf>,
    /// External dependency process argv as JSON; supervised before setup until applications stop.
    /// Setup commands can wait for dependency readiness before provisioning.
    #[arg(long = "dependency", value_parser = parse_command)]
    dependencies: Vec<Vec<String>>,
    /// Setup argv as a JSON array; runs in order after services are ready.
    #[arg(long = "setup", value_parser = parse_command)]
    setup: Vec<Vec<String>>,
    /// Application argv as a JSON array; supervised until shutdown (repeatable).
    #[arg(long = "application", value_parser = parse_command)]
    applications: Vec<Vec<String>>,
    /// Directory for each service's state and the combined endpoints.json.
    #[arg(long, default_value = "data/stack")]
    data_dir: PathBuf,
}

#[derive(Clone)]
struct Service {
    name: String,
    executable: PathBuf,
    mocks: Option<PathBuf>,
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
        mocks: None,
    })
}

fn parse_command(value: &str) -> std::result::Result<Vec<String>, String> {
    let command: Vec<String> = serde_json::from_str(value).map_err(|e| e.to_string())?;
    if command.first().is_none_or(String::is_empty) {
        return Err("Commands must be nonempty JSON argv arrays".into());
    }
    Ok(command)
}

// Reuse Clap's environment bindings so standalone children receive only options
// their builds support. The supervisor owns listeners, state and discovery.
pub(crate) fn runtime_environment(specification: &clap::Command, matches: &clap::ArgMatches) -> Result<Vec<(OsString, OsString)>> {
    let mut environment = Vec::new();
    for argument in specification.get_arguments() {
        let id = argument.get_id().as_str();
        if matches!(id, "bind" | "tls" | "data" | "endpoint" | "endpoint_file" | "service_endpoints")
            || matches.value_source(id) != Some(clap::parser::ValueSource::CommandLine)
        {
            continue;
        }
        if let (Some(name), Some(values)) = (argument.get_env(), matches.get_raw(id)) {
            let mut value = OsString::new();
            for (index, raw) in values.enumerate() {
                if index != 0 {
                    value.push(argument.get_value_delimiter().ok_or("Repeated runtime options require an environment delimiter")?.to_string());
                }
                value.push(raw);
            }
            environment.push((name.to_owned(), value));
        }
    }
    Ok(environment)
}

pub(crate) async fn run(mut args: Args, mut bind: SocketAddr, tls: bool, runtime: Vec<(OsString, OsString)>) -> Result<()> {
    bind.set_port(0);
    if args.services.is_empty() {
        args.services.push(Service { name: "aws".into(), executable: std::env::current_exe()?, mocks: None });
    }
    if let Some(fixtures) = &args.mocks {
        args.services.push(Service {
            name: "http".into(),
            executable: std::env::current_exe()?,
            mocks: Some(fixtures.canonicalize()?),
        });
    }
    let mut names = std::collections::BTreeSet::new();
    for service in &args.services {
        if !names.insert(&service.name) {
            return Err(format!("Duplicate service: {}", service.name).into());
        }
    }
    let publication = Publication::new(&args.data_dir.join("endpoints.json"))?;
    let mut children = Vec::new();
    let mut applications = Vec::new();
    let mut dependencies = Vec::new();
    let result = tokio::select! {
        result = serve(&args, bind, tls, &runtime, &publication, &mut children, &mut applications, &mut dependencies) => result,
        _ = crate::shutdown() => Ok(()),
    };
    // Draining applications still need their dependencies and AWS services.
    let applications_stopped = stop_applications(&mut applications, 630).await;
    let dependencies_stopped = stop_applications(&mut dependencies, 15).await;
    stop(&mut children, 15).await;
    publication.clear();
    result.and(applications_stopped).and(dependencies_stopped)
}

async fn serve(
    args: &Args,
    bind: SocketAddr,
    tls: bool,
    runtime: &[(OsString, OsString)],
    publication: &Publication,
    children: &mut Vec<Child>,
    applications: &mut Vec<Application>,
    dependencies: &mut Vec<Application>,
) -> Result<()> {
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(1))
        .build()?;
    let mut endpoints = BTreeMap::new();
    // AWS services recover concurrently; mocks bind only after those saved
    // listeners are restored, so an ephemeral mock port cannot steal one.
    for services in args.services.chunk_by(|left, right| left.mocks.is_some() == right.mocks.is_some()) {
        let first = children.len();
        for service in services {
            let directory = args.data_dir.join(&service.name);
            let mut command = Command::new(&service.executable);
            if let Some(fixtures) = &service.mocks {
                command.arg("mock").arg("--fixtures").arg(fixtures);
            } else {
                command.envs(runtime.iter().map(|(name, value)| (name, value)));
                if tls {
                    command.arg("--tls");
                }
                command
                    .arg("--data")
                    .arg(directory.join("state.sqlite"))
                    .arg("--service-endpoints")
                    .arg(args.data_dir.join("endpoints.json"));
            }
            command
                .arg("--bind")
                .arg(bind.to_string())
                .arg("--endpoint-file")
                .arg(directory.join("endpoint.json"))
                .env_remove("AWS_MOCK_ENDPOINT")
                .stdin(Stdio::null())
                .kill_on_drop(true);
            parent_death(&mut command);
            children.push(
                command
                    .spawn()
                    .map_err(|error| format!("Cannot start {}: {error}", service.name))?,
            );
        }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
        for (index, service) in services.iter().enumerate() {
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
                        if document["pid"] == json!(children[first + index].id()) {
                            let services = document["services"]
                                .as_object()
                                .ok_or("Invalid service announcement")?;
                            if services.is_empty()
                                || service.name != "aws"
                                    && (services.len() != 1 || !services.contains_key(&service.name))
                            {
                                return Err(format!("{} must enable exactly that service; build a standalone executable with --no-default-features and the matching Cargo service feature", service.name).into());
                            }
                            let endpoint = services
                                .values()
                                .next()
                                .and_then(Value::as_str)
                                .ok_or("Invalid service endpoint")?;
                            // The API supports HTTP and HTTPS on the same local socket.
                            let local = endpoint.replacen("https://", "http://", 1);
                            if let Ok(response) = client.get(format!("{local}/health")).send().await
                                && response.status().is_success()
                                && let Ok(health) = response.json::<Value>().await
                                && health["status"] == "running"
                                && (service.mocks.is_some()
                                    || services
                                        .keys()
                                        .all(|name| health["services"][name] == "running"))
                            {
                                for (name, endpoint) in services {
                                    if endpoints
                                        .insert(
                                            name.clone(),
                                            endpoint
                                                .as_str()
                                                .ok_or("Invalid service endpoint")?
                                                .to_owned(),
                                        )
                                        .is_some()
                                    {
                                        return Err(
                                            format!("Multiple executables provide {name}").into()
                                        );
                                    }
                                }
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
    }
    publication.write(&json!({"pid": std::process::id(), "services": endpoints}))?;
    tracing::info!(path = %args.data_dir.join("endpoints.json").display(), "Local AWS and mocks ready");
    let mut substitutions = endpoints;
    if tls {
        let ca = args.data_dir.canonicalize()?.join("ca.pem");
        refresh_certificates(&client, &substitutions, &ca).await?;
        for (name, endpoint) in &mut substitutions {
            if name != "http" {
                *endpoint = endpoint.replacen("http://", "https://", 1);
            }
        }
        substitutions.insert("ca".into(), ca.to_string_lossy().into_owned());
    }
    substitutions.insert(
        "data".into(),
        args.data_dir.canonicalize()?.to_string_lossy().into_owned(),
    );
    let endpoint = substitutions.iter().find(|(name, _)| !matches!(name.as_str(), "http" | "ca" | "data"))
        .ok_or("Stack has no AWS services")?.1;
    let mut environment = BTreeMap::new();
    for (service, address) in &substitutions {
        for id in aws_mock::discovery::endpoint_ids(service) {
            let endpoint = aws_mock::discovery::sdk_endpoint(service, url::Url::parse(address)?)?;
            environment.insert(format!("AWS_ENDPOINT_URL_{id}"), endpoint.as_str().trim_end_matches('/').to_owned());
        }
    }
    environment.extend([
        ("AWS_ENDPOINT_URL".into(), endpoint.clone()),
        ("AWS_ACCESS_KEY_ID".into(), args.account.clone()),
        ("AWS_SECRET_ACCESS_KEY".into(), "local-emulator-only".into()),
        ("AWS_MOCK_ACCOUNT".into(), args.account.clone()),
        ("AWS_REGION".into(), args.region.clone()),
        ("AWS_DEFAULT_REGION".into(), args.region.clone()),
        ("AWS_EC2_METADATA_DISABLED".into(), "true".into()),
        ("AWS_SHARED_CREDENTIALS_FILE".into(), "/dev/null".into()),
        ("AWS_CONFIG_FILE".into(), "/dev/null".into()),
        ("AWS_PAGER".into(), String::new()),
    ]);
    if let Some(ca) = substitutions.get("ca") {
        environment.insert("AWS_CA_BUNDLE".into(), ca.clone());
        environment.insert("NODE_EXTRA_CA_CERTS".into(), ca.clone());
    }
    for command in &args.dependencies {
        dependencies.push(application(command, &substitutions, &environment)?);
    }
    for command in &args.setup {
        applications.push(application(command, &substitutions, &environment)?);
        loop {
            for (command, dependency) in args.dependencies.iter().zip(dependencies.iter_mut()) {
                if let Some(status) = dependency.child.try_wait()? {
                    return Err(format!("Dependency {} exited during setup: {status}", command[0]).into());
                }
            }
            for (service, child) in args.services.iter().zip(children.iter_mut()) {
                if let Some(status) = child.try_wait()? {
                    return Err(format!("{} exited during setup: {status}", service.name).into());
                }
            }
            if let Some(status) = applications
                .last_mut()
                .expect("setup child")
                .child
                .try_wait()?
            {
                let _ = stop_applications(applications, 5).await;
                applications.pop();
                if !status.success() {
                    return Err(format!("Setup command {} exited: {status}", command[0]).into());
                }
                if tls {
                    refresh_certificates(&client, &substitutions, &args.data_dir.join("ca.pem")).await?;
                }
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    for command in &args.applications {
        applications.push(application(command, &substitutions, &environment)?);
    }
    loop {
        for (command, dependency) in args.dependencies.iter().zip(dependencies.iter_mut()) {
            if let Some(status) = dependency.child.try_wait()? {
                return Err(format!("Dependency {} exited: {status}", command[0]).into());
            }
        }
        for (command, app) in args.applications.iter().zip(applications.iter_mut()) {
            if let Some(status) = app.child.try_wait()? {
                return Err(format!("Application {} exited: {status}", command[0]).into());
            }
        }
        for (service, child) in args.services.iter().zip(children.iter_mut()) {
            if let Some(status) = child.try_wait()? {
                return Err(format!("{} exited: {status}", service.name).into());
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

// Setup can create new native TLS resources. Refresh their public CAs before
// the next setup/application, without requiring callers to know runtime paths.
async fn refresh_certificates(
    client: &reqwest::Client,
    endpoints: &BTreeMap<String, String>,
    path: &std::path::Path,
) -> Result<()> {
    let mut certificates = std::collections::BTreeSet::new();
    let addresses = endpoints.iter()
        .filter(|(name, value)| name.as_str() != "http" && (value.starts_with("http://") || value.starts_with("https://")))
        .map(|(_, value)| value.replacen("https://", "http://", 1))
        .collect::<std::collections::BTreeSet<_>>();
    for address in addresses {
        let bundle = client.get(format!("{address}/_aws/ca.pem")).send().await?
            .error_for_status()?.text().await?;
        for certificate in bundle.split_inclusive("-----END CERTIFICATE-----") {
            let certificate = certificate.trim();
            if certificate.is_empty() { continue; }
            if !certificate.starts_with("-----BEGIN CERTIFICATE-----") || !certificate.ends_with("-----END CERTIFICATE-----") {
                return Err("Invalid public certificate bundle".into());
            }
            certificates.insert(certificate.to_owned());
        }
    }
    let bundle = certificates.into_iter().collect::<Vec<_>>().join("\n") + "\n";
    let pending = path.with_added_extension("new");
    std::fs::write(&pending, bundle)?;
    std::fs::rename(pending, path)?;
    Ok(())
}

fn application(argv: &[String], substitutions: &BTreeMap<String, String>, environment: &BTreeMap<String, String>) -> Result<Application> {
    let argv = argv
        .iter()
        .map(|arg| {
            let mut arg = arg.clone();
            for (name, value) in substitutions {
                arg = arg.replace(&format!("${{{name}}}"), value);
            }
            arg
        })
        .collect::<Vec<_>>();
    let mut command = Command::new(&argv[0]);
    for (name, _) in std::env::vars_os() {
        let key = name.to_string_lossy();
        if key.starts_with("AWS_") && !key.starts_with("AWS_MOCK_") { command.env_remove(name); }
    }
    command.envs(environment);
    command
        .args(&argv[1..])
        .stdin(Stdio::null())
        .kill_on_drop(true);
    #[cfg(unix)]
    command.process_group(0);
    parent_death(&mut command);
    let child = command.spawn()?;
    let pid = child.id().expect("new child has a pid");
    Ok(Application { child, pid })
}

struct Application {
    child: Child,
    pid: u32,
}

fn parent_death(command: &mut Command) {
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
}

async fn stop_applications(applications: &mut [Application], seconds: u64) -> Result<()> {
    for app in applications.iter_mut() {
        #[cfg(unix)]
        let _ = nix::sys::signal::kill(
            nix::unistd::Pid::from_raw(-(app.pid as i32)),
            nix::sys::signal::Signal::SIGTERM,
        );
        #[cfg(not(unix))]
        let _ = app.child.start_kill();
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(seconds);
    let mut result = Ok(());
    for app in applications {
        match tokio::time::timeout_at(deadline, app.child.wait()).await {
            Ok(Ok(status)) if status.code().is_some_and(|code| code != 0) => {
                result = Err(format!("Application {} failed during shutdown: {status}", app.pid).into());
            }
            Ok(Err(error)) => result = Err(error.into()),
            Err(_) => {
                tracing::warn!(pid = app.pid, seconds, "Application exceeded the shutdown deadline");
                result = Err(format!("Application {} exceeded the shutdown deadline", app.pid).into());
                let _ = app.child.kill().await;
            }
            Ok(Ok(_)) => {}
        }
        // Retain the original group id even after try_wait reaped the leader.
        // A launcher that exits first must not leave background descendants.
        #[cfg(unix)]
        let _ = nix::sys::signal::kill(
            nix::unistd::Pid::from_raw(-(app.pid as i32)),
            nix::sys::signal::Signal::SIGKILL,
        );
    }
    result
}

async fn stop(children: &mut [Child], seconds: u64) {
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
    let deadline = tokio::time::Instant::now() + Duration::from_secs(seconds);
    for child in children {
        if tokio::time::timeout_at(deadline, child.wait())
            .await
            .is_err()
        {
            tracing::warn!(
                pid = child.id(),
                seconds,
                "Child did not stop before the shutdown deadline; terminating it"
            );
            let _ = child.kill().await;
        }
    }
}
