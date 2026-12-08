//! Hand Dockerfile/context handling to the established Podman/Buildah implementation.
use base64::{Engine, engine::general_purpose::STANDARD};
use std::{process::Stdio, time::Duration};
use tokio::process::Command;

#[derive(clap::Args)]
pub(crate) struct Args {
    #[command(flatten)]
    local: crate::local::Args,
    /// Podman arguments, or publish IMAGE REPOSITORY:TAG to authenticate to ECR and print its digest.
    #[arg(required = true, trailing_var_arg = true, allow_hyphen_values = true)]
    arguments: Vec<String>,
}

pub(crate) async fn run(args: Args) -> Result<(), Box<dyn std::error::Error>> {
    let version = Command::new("podman").arg("--version").stdout(Stdio::null()).status().await
        .map_err(|_| "Podman is required to handle Dockerfiles. Install it manually: sudo apt-get install podman")?;
    if !version.success() {
        return Err("podman --version failed".into());
    }
    let client = args.local.clone().client("ecs")?;
    let endpoint = client.endpoint.join("/_aws/ecs/engine")?;
    let publish = args.arguments.first().is_some_and(|arg| arg == "publish");
    if publish && args.arguments.len() != 3 {
        return Err("Use container publish IMAGE REPOSITORY:TAG".into());
    }
    let registry = if publish {
        Some(args.local.client("ecr")?)
    } else {
        None
    };
    if let Some(registry) = &registry {
        let destination = url::Url::parse(&format!("https://{}", args.arguments[2]))?;
        if destination.host() != registry.endpoint.host()
            || destination.port_or_known_default() != registry.endpoint.port_or_known_default()
            || !destination.username().is_empty()
            || destination.password().is_some()
            || destination.query().is_some()
            || destination.fragment().is_some()
            || destination.path().rsplit_once(':').is_none()
        {
            return Err("Publish destination must be this emulator's ECR registry".into());
        }
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(900);
    eprintln!("Preparing the native container runtime...");
    let path = loop {
        let response = client.http.post(endpoint.clone()).send().await?;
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
    if let Some(registry) = registry {
        let auth = registry
            .json(
                "ecr",
                "AmazonEC2ContainerRegistry_V20150921.GetAuthorizationToken",
                serde_json::json!({}),
            )
            .await?;
        let token = auth["authorizationData"][0]["authorizationToken"]
            .as_str()
            .ok_or("Missing ECR authorization token")?;
        let credentials = String::from_utf8(STANDARD.decode(token)?)?;
        let status = Command::new("podman")
            .args([
                "--remote",
                "--url",
                &format!("unix://{path}"),
                "push",
                "--creds",
                &credentials,
            ])
            .args(&args.arguments[1..])
            .stdout(Stdio::from(std::io::stderr()))
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .status()
            .await?;
        if !status.success() {
            return Err(format!("Podman exited: {status}").into());
        }
        let destination = url::Url::parse(&format!("https://{}", args.arguments[2]))?;
        let (repository, tag) = destination
            .path()
            .rsplit_once(':')
            .ok_or("Publish requires REPOSITORY:TAG")?;
        // Remote Podman versions can leave --digestfile empty. The registry's
        // manifest HEAD is authoritative and does not download the image again.
        let manifest = registry
            .http
            .head(
                registry
                    .endpoint
                    .join(&format!("v2{repository}/manifests/{tag}"))?,
            )
            .header("authorization", format!("Basic {token}"))
            .send()
            .await?
            .error_for_status()?;
        let digest = manifest
            .headers()
            .get("docker-content-digest")
            .ok_or("ECR did not return a manifest digest")?
            .to_str()?;
        println!("{digest}");
        Ok(())
    } else {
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
}
