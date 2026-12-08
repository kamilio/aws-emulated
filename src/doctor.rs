use crate::local::Result;
use std::{
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::process::Command;

#[derive(clap::Args)]
pub(crate) struct Args {
    /// Check only runtimes used by your stack; nothing is installed automatically.
    #[arg(required = true, value_enum)]
    runtimes: Vec<Runtime>,
}

#[derive(Clone, clap::ValueEnum)]
enum Runtime {
    #[cfg(feature = "ecs")]
    Ecs,
    #[cfg(feature = "rds")]
    Postgres,
    #[cfg(feature = "elasticache")]
    Valkey,
    #[cfg(any(feature = "elasticache", feature = "rds"))]
    EncryptedStorage,
}

async fn check(path: &Path, help: &str, missing: &mut Vec<String>) {
    let output = tokio::time::timeout(
        Duration::from_secs(10),
        Command::new(path)
            .arg("--version")
            .kill_on_drop(true)
            .output(),
    )
    .await;
    match output {
        Ok(Ok(output)) if output.status.success() => {
            eprintln!(
                "{}: {}",
                path.display(),
                String::from_utf8_lossy(&output.stdout)
                    .lines()
                    .next()
                    .unwrap_or("available")
            );
        }
        _ => missing.push(format!("{} could not run: {help}", path.display())),
    }
}

pub(crate) async fn run(args: Args, runtime: &crate::Args) -> Result<()> {
    let mut missing = Vec::new();
    for selected in args.runtimes {
        match selected {
            #[cfg(feature = "ecs")]
            Runtime::Ecs => {
                check(
                    Path::new("podman"),
                    "Install Podman (Ubuntu: sudo apt-get install podman).",
                    &mut missing,
                )
                .await;
                check(&runtime.qemu, "Install QEMU (Ubuntu: sudo apt-get install qemu-system-x86), or set AWS_MOCK_QEMU.", &mut missing).await;
                check(
                    &runtime.qemu_img,
                    "Install qemu-utils, or set AWS_MOCK_QEMU_IMG.",
                    &mut missing,
                )
                .await;
                if !runtime.ecs_image.is_file() {
                    missing.push(format!("{} is missing: run scripts/install-ec2-runtime.py from aws-emulated or set AWS_MOCK_ECS_IMAGE to a Debian 12 cloud image.", runtime.ecs_image.display()));
                }
            }
            #[cfg(feature = "rds")]
            Runtime::Postgres => {
                let bin = runtime.postgres_bin.clone().unwrap_or_default();
                for name in [
                    "postgres",
                    "initdb",
                    "pg_ctl",
                    "psql",
                    "pg_dump",
                    "pg_restore",
                ] {
                    check(&bin.join(name), "Install PostgreSQL matching your RDS engine version with client tools (https://www.postgresql.org/download/); set AWS_MOCK_POSTGRES_BIN to its bin directory.", &mut missing).await;
                }
            }
            #[cfg(feature = "elasticache")]
            Runtime::Valkey => {
                let paths = if runtime.cache_runtime.is_empty() {
                    vec![PathBuf::from("valkey-server")]
                } else {
                    runtime.cache_runtime.clone()
                };
                for path in paths {
                    check(&path, "Install the Valkey version matching your cache engine version, then set AWS_MOCK_CACHE_RUNTIMES to its valkey-server executable. You can run scripts/install-cache-runtime.py valkey8 manually.", &mut missing).await;
                }
            }
            #[cfg(any(feature = "elasticache", feature = "rds"))]
            Runtime::EncryptedStorage => {
                check(&runtime.cache_cryptfs, "Install gocryptfs (Ubuntu: sudo apt-get install gocryptfs), or set AWS_MOCK_CACHE_CRYPTFS.", &mut missing).await;
            }
        }
    }
    if !missing.is_empty() {
        return Err(format!("Missing native dependencies:\n{}", missing.join("\n")).into());
    }
    Ok(())
}
