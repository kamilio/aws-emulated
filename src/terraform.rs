//! Run existing AWS Terraform configurations against a local emulator without touching source state.
use hcl::{Attribute, Body, Expression, Structure};
use serde_json::Value;
use std::{
    collections::BTreeSet,
    path::{Component, Path, PathBuf},
    process::Stdio,
};
use tokio::process::Command;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(clap::Args)]
pub(crate) struct Args {
    /// Configuration tree containing the root and its relative local modules.
    #[arg(long)]
    source: PathBuf,
    /// Root module, relative to --source.
    #[arg(long, default_value = ".")]
    module: PathBuf,
    /// Isolated working copies and local state; never use the production state directory.
    #[arg(long, default_value = "data/terraform")]
    data_dir: PathBuf,
    /// Local emulator API URL. Every AWS provider endpoint is overridden.
    #[arg(long, env = "AWS_ENDPOINT_URL")]
    endpoint: String,
    /// CA certificate for a local HTTPS endpoint.
    #[arg(long, env = "AWS_CA_BUNDLE")]
    ca_bundle: Option<PathBuf>,
    /// Emulated account; may match account IDs embedded in the configuration.
    #[arg(long, env = "AWS_MOCK_ACCOUNT", default_value = "000000000000")]
    account: String,
    /// Standard Terraform override file applied only to the disposable root module.
    #[arg(long = "override")]
    overrides: Option<PathBuf>,
    /// Terraform executable (the configuration still controls its version).
    #[arg(long, default_value = "terraform")]
    terraform: PathBuf,
    /// Terraform operation and arguments, e.g. -- apply -auto-approve.
    #[arg(last = true, required = true)]
    command: Vec<String>,
}

fn attr(body: &Body, name: &str) -> Option<Expression> {
    body.attributes()
        .find(|a| a.key.as_str() == name)
        .map(|a| a.expr.clone())
}
fn literal(body: &Body, name: &str) -> Result<String> {
    match attr(body, name) {
        Some(Expression::String(value)) if !value.contains("${") && !value.contains("%{") => {
            Ok(value)
        }
        _ => Err(format!("Local Terraform requires a literal {name}").into()),
    }
}
fn set(body: &mut Body, key: &str, value: Expression) {
    body.0
        .retain(|s| !matches!(s, Structure::Attribute(a) if a.key.as_str() == key));
    body.0.push(Attribute::new(key, value).into());
}
fn local_path(root: &Path, value: &str) -> Result<PathBuf> {
    let path = Path::new(value);
    if path.is_absolute()
        || path
            .components()
            .any(|c| !matches!(c, Component::Normal(_) | Component::CurDir))
    {
        return Err(format!("Invalid local state path: {value}").into());
    }
    Ok(root.join(path))
}
fn state_path(states: &Path, body: &Body) -> Result<PathBuf> {
    local_path(
        &local_path(states, &literal(body, "bucket")?)?,
        &literal(body, "key")?,
    )
}
fn check_blocks(body: &Body) -> Result<()> {
    for block in body.blocks() {
        if matches!(block.identifier(), "provisioner" | "connection" | "cloud") {
            return Err(format!(
                "{} is not supported by the isolated AWS runner",
                block.identifier()
            )
            .into());
        }
        if matches!(block.identifier(), "resource" | "data" | "ephemeral") {
            let kind = block.labels.first().map(|l| l.as_str()).unwrap_or("");
            if !kind.starts_with("aws_")
                && !(block.identifier() == "data" && kind == "terraform_remote_state")
            {
                return Err(format!(
                    "Only AWS resources and mapped remote state are supported: {kind}"
                )
                .into());
            }
        }
        check_blocks(&block.body)?;
    }
    Ok(())
}
fn copy_tree(source: &Path, target: &Path) -> Result<()> {
    std::fs::create_dir_all(target)?;
    for entry in std::fs::read_dir(source)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name
            .to_str()
            .ok_or("Configuration filenames must be UTF-8")?;
        if name.starts_with('.') && name != ".terraform.lock.hcl"
            || name.contains(".tfstate")
            || name == "crash.log"
            || name == "node_modules"
        {
            continue;
        }
        let kind = entry.file_type()?;
        if kind.is_symlink() {
            return Err(format!(
                "Configuration symlinks are not supported: {}",
                entry.path().display()
            )
            .into());
        }
        if kind.is_dir() {
            copy_tree(&entry.path(), &target.join(name))?;
        } else if kind.is_file() {
            std::fs::copy(entry.path(), target.join(name))?;
        }
    }
    Ok(())
}

// Rewrite a disposable configuration copy, retaining resource bodies and expressions.
fn prepare_module(
    root: &Path,
    module: &Path,
    states: &Path,
    account: &str,
    visited: &mut BTreeSet<PathBuf>,
) -> Result<()> {
    let module = module.canonicalize()?;
    if !module.starts_with(root) {
        return Err("Local modules must stay inside --source".into());
    }
    if !visited.insert(module.clone()) {
        return Ok(());
    }
    let mut children = Vec::new();
    for entry in std::fs::read_dir(&module)? {
        let path = entry?.path();
        if path.to_string_lossy().ends_with(".tf.json") {
            return Err("Use HCL .tf configuration with the isolated Terraform runner".into());
        }
        if path.extension().is_none_or(|e| e != "tf") {
            continue;
        }
        let mut syntax: hcl::edit::structure::Body = std::fs::read_to_string(&path)?.parse()?;
        let mut body: Body = syntax.clone().into();
        check_blocks(&body)?;
        for (block, syntax) in body.blocks_mut().zip(syntax.blocks_mut()) {
            match block.identifier() {
                "terraform" => {
                    for (nested, syntax) in block
                        .body
                        .blocks_mut()
                        .filter(|b| b.identifier() == "backend")
                        .zip(syntax.body.get_blocks_mut("backend"))
                    {
                        let state = match nested.labels.first().map(|l| l.as_str()) {
                            Some("s3") => state_path(states, &nested.body)?,
                            Some("local") => states
                                .join(module.strip_prefix(root)?)
                                .join("terraform.tfstate"),
                            _ => {
                                return Err(
                                    "Only S3 and local Terraform backends are supported".into()
                                );
                            }
                        };
                        std::fs::create_dir_all(state.parent().ok_or("Invalid state path")?)?;
                        nested.labels = vec!["local".into()];
                        nested.body = Body::builder()
                            .add_attribute(("path", state.to_string_lossy().to_string()))
                            .build();
                        syntax.labels = vec!["local".into()];
                        syntax.body = nested.body.clone().into();
                    }
                    if let Some(required) = block
                        .body
                        .blocks()
                        .find(|b| b.identifier() == "required_providers")
                    {
                        for provider in required.body.attributes() {
                            if provider.key.as_str() != "aws" {
                                return Err("Only the hashicorp/aws provider is supported".into());
                            }
                            let value = hcl::eval::Evaluate::evaluate(
                                &provider.expr,
                                &hcl::eval::Context::new(),
                            )?;
                            if value
                                .as_object()
                                .and_then(|v| v.get("source"))
                                .and_then(|v| v.as_str())
                                .is_some_and(|s| {
                                    !matches!(
                                        s,
                                        "hashicorp/aws" | "registry.terraform.io/hashicorp/aws"
                                    )
                                })
                            {
                                return Err("Only the hashicorp/aws provider is supported".into());
                            }
                        }
                    }
                }
                "provider" => {
                    if block.labels.first().map(|l| l.as_str()) != Some("aws") {
                        return Err("Only the hashicorp/aws provider is supported".into());
                    }
                    // Never carry credential sources, roles, proxies or existing endpoints through.
                    block.body.0.retain(|s| match s {
                        Structure::Attribute(a) => matches!(a.key.as_str(), "alias" | "region"),
                        Structure::Block(b) => b.identifier() == "default_tags",
                    });
                    set(&mut block.body, "access_key", account.into());
                    set(&mut block.body, "secret_key", "local-emulator-only".into());
                    set(&mut block.body, "skip_metadata_api_check", true.into());
                    set(&mut block.body, "skip_region_validation", true.into());
                    set(&mut block.body, "s3_use_path_style", true.into());
                    // Unsupported local APIs should fail immediately, without cloud backoff.
                    set(&mut block.body, "max_retries", 0.into());
                    set(
                        &mut block.body,
                        "allowed_account_ids",
                        Expression::Array(vec![account.into()]),
                    );
                    if attr(&block.body, "region").is_none() {
                        set(&mut block.body, "region", "us-east-1".into());
                    }
                    // Preserve region expressions and default tags verbatim, including
                    // template escapes. Remove every original credential source.
                    for index in (0..syntax.body.len()).rev() {
                        let keep = match syntax.body.get(index).expect("body item") {
                            hcl::edit::structure::Structure::Attribute(a) => matches!(a.key.as_str(), "alias" | "region"),
                            hcl::edit::structure::Structure::Block(b) => b.has_ident("default_tags"),
                        };
                        if !keep { syntax.body.remove(index); }
                    }
                    syntax.body.set_prefer_oneline(false);
                    for attribute in block.body.attributes() {
                        if !syntax.body.has_attribute(attribute.key.as_str()) {
                            syntax.body.push(hcl::edit::structure::Attribute::from(attribute.clone()));
                        }
                    }
                }
                "module" => {
                    let source = literal(&block.body, "source")?;
                    if !source.starts_with("./") && !source.starts_with("../") {
                        return Err(
                            "Only relative local modules are supported by the isolated runner"
                                .into(),
                        );
                    }
                    children.push(module.join(source));
                }
                "data"
                    if block.labels.first().map(|l| l.as_str())
                        == Some("terraform_remote_state") =>
                {
                    if literal(&block.body, "backend")? != "s3" {
                        return Err("Remote state must name a mapped S3 backend".into());
                    }
                    let config =
                        attr(&block.body, "config").ok_or("Missing remote state config")?;
                    let value = hcl::eval::Evaluate::evaluate(&config, &hcl::eval::Context::new())?;
                    let bucket = value
                        .as_object()
                        .and_then(|v| v.get("bucket"))
                        .and_then(|v| v.as_str())
                        .ok_or("Remote state bucket must be literal")?;
                    let key = value
                        .as_object()
                        .and_then(|v| v.get("key"))
                        .and_then(|v| v.as_str())
                        .ok_or("Remote state key must be literal")?;
                    let state = local_path(&local_path(states, bucket)?, key)?;
                    set(&mut block.body, "backend", "local".into());
                    let config: Expression =
                        hcl::from_str(&format!("path = {}", serde_json::to_string(&state)?))?;
                    set(&mut block.body, "config", config);
                    for key in ["backend", "config"] {
                        *syntax.body.get_attribute_mut(key).ok_or("Missing remote state attribute")?.value_mut() =
                            attr(&block.body, key).expect("mapped state").into();
                    }
                }
                _ => {}
            }
        }
        std::fs::write(path, syntax.to_string())?;
    }
    for child in children {
        prepare_module(root, &child, states, account, visited)?;
    }
    Ok(())
}

fn command(args: &Args, cwd: &Path) -> Command {
    let mut cmd = Command::new(&args.terraform);
    cmd.current_dir(cwd)
        .stdin(Stdio::inherit())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .kill_on_drop(true);
    for (name, _) in std::env::vars_os() {
        let key = name.to_string_lossy().to_uppercase();
        if key.starts_with("AWS_")
            || key.starts_with("TF_") && key != "TF_PLUGIN_CACHE_DIR"
            || matches!(key.as_str(), "HTTP_PROXY" | "HTTPS_PROXY" | "ALL_PROXY")
        {
            cmd.env_remove(name);
        }
    }
    cmd.env("AWS_ACCESS_KEY_ID", &args.account)
        .env("AWS_SECRET_ACCESS_KEY", "local-emulator-only")
        .env("AWS_ENDPOINT_URL", &args.endpoint)
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .env("AWS_SHARED_CREDENTIALS_FILE", "/dev/null")
        .env("AWS_CONFIG_FILE", "/dev/null")
        .env("TF_IN_AUTOMATION", "1")
        .env("TF_INPUT", "0")
        .env("NO_PROXY", "*")
        .env(
            "TF_DATA_DIR",
            args.data_dir
                .canonicalize()
                .expect("created data directory")
                .join("terraform-data")
                .join(&args.module),
        );
    if let Some(ca) = &args.ca_bundle {
        cmd.env(
            "AWS_CA_BUNDLE",
            ca.canonicalize().expect("validated CA path"),
        );
    }
    cmd
}
async fn checked(mut command: Command) -> Result<()> {
    let status = command.status().await?;
    if !status.success() {
        return Err(format!("Terraform exited with {status}").into());
    }
    Ok(())
}

// S3 Control prepends the account ID even to literal-IP custom endpoints.
// Resolve that request through a private proxy instead of depending on wildcard DNS.
async fn s3_control_proxy(
    endpoint: String,
    client: reqwest::Client,
) -> Result<(String, tokio::task::JoinHandle<()>)> {
    use axum::{
        Router,
        body::{Body, to_bytes},
        extract::Request,
        http::{StatusCode, header::HOST},
        response::IntoResponse,
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = format!("http://{}", listener.local_addr()?);
    let router = Router::new().fallback(move |request: Request| {
        let endpoint = endpoint.clone();
        let client = client.clone();
        async move {
            let host = request.uri().host().unwrap_or("");
            if !host
                .strip_suffix(".s3control.local.invalid")
                .is_some_and(|account| {
                    account.len() == 12 && account.bytes().all(|c| c.is_ascii_digit())
                })
            {
                return StatusCode::BAD_GATEWAY.into_response();
            }
            let uri = format!(
                "{}{}",
                endpoint.trim_end_matches('/'),
                request
                    .uri()
                    .path_and_query()
                    .map(|v| v.as_str())
                    .unwrap_or("/")
            );
            let (mut parts, body) = request.into_parts();
            if let Some(authority) = parts.uri.authority() {
                parts.headers.insert(
                    HOST,
                    authority.as_str().parse().expect("valid URI authority"),
                );
            }
            let Ok(body) = to_bytes(body, 2 * 1024 * 1024).await else {
                return StatusCode::PAYLOAD_TOO_LARGE.into_response();
            };
            let Ok(response) = client
                .request(parts.method, uri)
                .headers(parts.headers)
                .body(body)
                .send()
                .await
            else {
                return StatusCode::BAD_GATEWAY.into_response();
            };
            let status = response.status();
            let headers = response.headers().clone();
            match response.bytes().await {
                Ok(bytes) => (status, headers, Body::from(bytes)).into_response(),
                Err(_) => StatusCode::BAD_GATEWAY.into_response(),
            }
        }
    });
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    Ok((address, task))
}

pub(crate) async fn run(args: Args) -> Result<()> {
    let endpoint = url::Url::parse(&args.endpoint)?;
    if !matches!(endpoint.scheme(), "http" | "https")
        || endpoint
            .host_str()
            .and_then(|v| v.parse::<std::net::IpAddr>().ok())
            .is_none_or(|ip| !ip.is_loopback())
        || endpoint.path() != "/"
        || endpoint.query().is_some()
        || endpoint.fragment().is_some()
        || !endpoint.username().is_empty()
        || endpoint.password().is_some()
    {
        return Err(
            "Terraform endpoint must be a loopback IP URL with no path, credentials or query"
                .into(),
        );
    }
    if args.account.len() != 12 || !args.account.bytes().all(|b| b.is_ascii_digit()) {
        return Err("Account must contain 12 digits".into());
    }
    if !matches!(
        args.command.first().map(String::as_str),
        Some("apply" | "output" | "show" | "validate" | "destroy")
    ) || args.command.iter().skip(1).any(|a| {
        !a.starts_with('-')
            || [
                "-chdir",
                "-state",
                "-backup",
                "-var-file",
                "-out",
                "-backend",
            ]
            .iter()
            .any(|prefix| a.starts_with(prefix))
    }) {
        return Err("Use apply/output/show/validate/destroy with flags; saved plans, state paths and external var files are not accepted".into());
    }
    let source = args.source.canonicalize()?;
    std::fs::create_dir_all(&args.data_dir)?;
    let data = args.data_dir.canonicalize()?;
    if data.starts_with(&source) || source.starts_with(&data) {
        return Err("--data-dir and --source must be separate directory trees".into());
    }
    let _ownership = crate::endpoints::Publication::new(&data.join("owner.json"))?;
    let root = data.join("config");
    if root.exists() {
        std::fs::remove_dir_all(&root)?;
    }
    copy_tree(&source, &root)?;
    let root = root.canonicalize()?;
    let module = local_path(&root, &args.module.to_string_lossy())?.canonicalize()?;
    if let Some(overrides) = &args.overrides {
        let path = module.join("aws_emulated_override.tf");
        if path.exists() {
            return Err("aws_emulated_override.tf is reserved for the local runner".into());
        }
        std::fs::write(path, std::fs::read(overrides)?)?;
    }
    let states = data.join("state");
    std::fs::create_dir_all(&states)?;
    let mut has_backend = false;
    let mut has_default_provider = false;
    for entry in std::fs::read_dir(&module)? {
        let path = entry?.path();
        if path.extension().is_none_or(|e| e != "tf") {
            continue;
        }
        let body = hcl::parse(&std::fs::read_to_string(path)?)?;
        has_backend |= body.blocks().any(|b| {
            b.identifier() == "terraform" && b.body.blocks().any(|b| b.identifier() == "backend")
        });
        has_default_provider |= body.blocks().any(|b| {
            b.identifier() == "provider"
                && b.labels.first().map(|l| l.as_str()) == Some("aws")
                && attr(&b.body, "alias").is_none()
        });
    }
    let generated = module.join("aws_emulated.tf");
    if generated.exists() {
        return Err("aws_emulated.tf is reserved for the local runner".into());
    }
    let mut defaults = String::new();
    if !has_backend {
        defaults.push_str("terraform {\n backend \"local\" {}\n}\n");
    }
    if !has_default_provider {
        defaults.push_str("provider \"aws\" {}\n");
    }
    std::fs::write(generated, defaults)?;
    prepare_module(&root, &module, &states, &args.account, &mut BTreeSet::new())?;
    // Validate the endpoint before Terraform can make any resource requests.
    let mut client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(std::time::Duration::from_secs(30));
    if let Some(ca) = &args.ca_bundle {
        client = client.add_root_certificate(reqwest::Certificate::from_pem(&std::fs::read(ca)?)?);
    }
    let client = client.build()?;
    let health: Value = client
        .get(endpoint.join("health")?)
        .timeout(std::time::Duration::from_secs(5))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    if health["status"] != "running" {
        return Err("The local emulator is not ready".into());
    }
    let mut init = command(&args, &module);
    init.args(["init", "-reconfigure", "-input=false"])
        .stdout(Stdio::from(std::io::stderr()));
    checked(init).await?;
    // Provider 6 uses the SDK's global endpoint override for every AWS service.
    // Older providers are rejected rather than risking a default AWS endpoint.
    let output = command(&args, &module)
        .args(["version", "-json"])
        .stdout(Stdio::piped())
        .output()
        .await?;
    if !output.status.success() {
        return Err("Cannot read the installed AWS provider version".into());
    }
    let version: Value = serde_json::from_slice(&output.stdout)?;
    let major = version["provider_selections"]["registry.terraform.io/hashicorp/aws"]
        .as_str()
        .and_then(|v| v.split('.').next())
        .and_then(|v| v.parse::<u32>().ok());
    if major.is_none_or(|v| v < 6) {
        return Err("The local runner requires hashicorp/aws version 6 or later for global endpoint routing".into());
    }
    let (proxy, forwarding) = s3_control_proxy(args.endpoint.clone(), client).await?;
    let result = checked({
        let mut cmd = command(&args, &module);
        cmd.args(&args.command)
            .env(
                "AWS_ENDPOINT_URL_S3_CONTROL",
                "http://s3control.local.invalid",
            )
            .env("HTTP_PROXY", proxy)
            .env("NO_PROXY", "");
        cmd
    })
    .await;
    forwarding.abort();
    result
}
