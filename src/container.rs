//! Hand Dockerfile/context handling to the established Podman/Buildah implementation.
use std::{path::PathBuf, process::Stdio, time::Duration};
use tokio::process::Command;

#[derive(clap::Args)]
pub(crate) struct Args {
    /// Local emulator HTTP(S) endpoint.
    #[arg(long, env = "AWS_ENDPOINT_URL")]
    endpoint: String,
    /// Public CA bundle for an HTTPS emulator endpoint.
    #[arg(long, env = "AWS_CA_BUNDLE")]
    ca_bundle: Option<PathBuf>,
    /// Arguments for Podman, for example: build -f Dockerfile -t app:local ./dist.
    #[arg(required = true, trailing_var_arg = true, allow_hyphen_values = true)]
    arguments: Vec<String>,
}

pub(crate) async fn run(args: Args) -> Result<(), Box<dyn std::error::Error>> {
    let version = Command::new("podman").arg("--version").stdout(Stdio::null()).status().await
        .map_err(|_| "Podman is required to handle Dockerfiles. Install it manually: sudo apt-get install podman")?;
    if !version.success() {
        return Err("podman --version failed".into());
    }
    let mut endpoint = url::Url::parse(&args.endpoint)?;
    if !matches!(
        endpoint.host_str(),
        Some("127.0.0.1" | "localhost" | "[::1]")
    ) || !matches!(endpoint.scheme(), "http" | "https")
        || !endpoint.username().is_empty()
        || endpoint.password().is_some()
        || endpoint.path() != "/"
        || endpoint.query().is_some()
        || endpoint.fragment().is_some()
    {
        return Err("Container commands require a local emulator origin".into());
    }
    endpoint.set_path("/_aws/ecs/engine");
    let mut client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(45));
    if let Some(path) = args.ca_bundle {
        for certificate in reqwest::Certificate::from_pem_bundle(&std::fs::read(path)?)? {
            client = client.add_root_certificate(certificate);
        }
    }
    let client = client.build()?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(900);
    eprintln!("Preparing the native container runtime...");
    let path = loop {
        let response = client.post(endpoint.clone()).send().await?;
        if !response.status().is_success() {
            return Err(format!(
                "Cannot start native container runtime: {}",
                response.text().await?
            )
            .into());
        }
        let result: serde_json::Value = response.json().await?;
        if let Some(path) = result["socket"].as_str() {
            break path.to_owned();
        }
        if tokio::time::Instant::now() > deadline {
            return Err("Native container runtime did not become ready".into());
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    };
    // Podman handles ignore files, stages, ARG/ENV, COPY/ADD, RUN, and the build
    // cache. Never translate Dockerfile instructions into host shell commands.
    let status = Command::new("podman")
        .args(["--remote", "--url", &format!("unix://{path}")])
        .args(args.arguments)
        .kill_on_drop(true)
        .status()
        .await?;
    if !status.success() {
        return Err(format!("Podman exited: {status}").into());
    }
    Ok(())
}
