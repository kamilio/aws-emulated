//! Local certificate generation shared by the native service runtimes.
use crate::Error;
use std::{
    fs::{self, OpenOptions},
    io::Write,
    net::IpAddr,
    path::Path,
    process::Stdio,
    time::Duration,
};
use tokio::process::Command;

/// Public trust material, available after the first TLS resource is provisioned.
pub fn certificate_authority(root: &Path) -> Result<Option<String>, Error> {
    match fs::read_to_string(root.join("ca.crt")) {
        Ok(value) => Ok(Some(value)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(failure(error)),
    }
}

/// Preserve a runtime's CA and issue a server certificate covering its advertised host.
/// The caller chooses the CA directory and certificate directory independently.
pub async fn ensure_certificate(root: &Path, directory: &Path, host: &str) -> Result<(), Error> {
    ensure_certificate_for_hosts(root, directory, &[host]).await
}

/// Issue one runtime identity covering every advertised address of its endpoints.
pub async fn ensure_certificate_for_hosts(
    root: &Path,
    directory: &Path,
    hosts: &[&str],
) -> Result<(), Error> {
    let hosts = hosts
        .iter()
        .map(|host| host.trim_matches(['[', ']']))
        .collect::<Vec<_>>();
    if hosts.is_empty()
        || hosts.iter().any(|host| {
            host.is_empty()
                || host
                    .chars()
                    .any(|c| c.is_control() || c.is_whitespace() || c == ',')
        })
    {
        return Err(failure("Invalid certificate hostname"));
    }
    fs::create_dir_all(root).map_err(failure)?;
    fs::create_dir_all(directory).map_err(failure)?;
    let mut options = OpenOptions::new();
    options.create(true).truncate(false).read(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let lock = options.open(root.join("ca.lock")).map_err(failure)?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        match lock.try_lock() {
            Ok(()) => break,
            Err(std::fs::TryLockError::WouldBlock) if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(20)).await
            }
            Err(error) => return Err(failure(error)),
        }
    }
    let ca = root.join("ca.crt");
    let key = root.join("ca.key");
    if !root.join("ca.identity.pem").exists() {
        if ca.exists() && key.exists() {
            save_identity(root, "ca", &key, &ca)?;
        } else if ca.exists() || key.exists() {
            return Err(failure(
                "Incomplete certificate authority; refusing to replace existing client trust",
            ));
        } else {
            let staged_key = root.join("ca.key.pending");
            let staged_cert = root.join("ca.crt.pending");
            run(Command::new("openssl")
                .args([
                    "req",
                    "-x509",
                    "-newkey",
                    "rsa:2048",
                    "-nodes",
                    "-days",
                    "3650",
                    "-subj",
                    "/CN=aws-emulated local services",
                    "-addext",
                    "basicConstraints=critical,CA:TRUE",
                    "-addext",
                    "keyUsage=critical,keyCertSign,cRLSign",
                ])
                .arg("-keyout")
                .arg(&staged_key)
                .arg("-out")
                .arg(&staged_cert))
            .await?;
            save_identity(root, "ca", &staged_key, &staged_cert)?;
        }
    }
    export_identity(root, "ca")?;
    let certificate = directory.join("server.crt");
    let server_key = directory.join("server.key");
    if !directory.join("server.identity.pem").exists()
        && certificate.exists()
        && server_key.exists()
    {
        save_identity(directory, "server", &server_key, &certificate)?;
    }
    if directory.join("server.identity.pem").exists() {
        export_identity(directory, "server")?;
        let mut valid = true;
        for host in &hosts {
            let mut verify = Command::new("openssl");
            verify
                .kill_on_drop(true)
                .args(["verify", "-CAfile"])
                .arg(&ca)
                .arg(if host.parse::<IpAddr>().is_ok() {
                    "-verify_ip"
                } else {
                    "-verify_hostname"
                })
                .arg(host)
                .arg(&certificate)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null());
            if !tokio::time::timeout(Duration::from_secs(30), verify.status())
                .await
                .map_err(|_| failure("OpenSSL verification timed out"))?
                .map_err(failure)?
                .success()
            {
                valid = false;
                break;
            }
        }
        if valid {
            return Ok(());
        }
        // Preserve client trust when the advertised host changes or a leaf expires.
        // The previous identity remains committed until its replacement is complete.
    }
    let staged_key = directory.join("server.key.pending");
    let staged_cert = directory.join("server.crt.pending");
    run(Command::new("openssl")
        .args([
            "req",
            "-new",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-subj",
            "/CN=aws-emulated local service",
        ])
        .arg("-keyout")
        .arg(&staged_key)
        .arg("-out")
        .arg(directory.join("server.csr")))
    .await?;
    let san = hosts
        .iter()
        .map(|host| {
            if host.parse::<IpAddr>().is_ok() {
                format!("IP:{host}")
            } else {
                format!("DNS:{host}")
            }
        })
        .collect::<Vec<_>>()
        .join(",");
    let extensions = directory.join("server.ext");
    let mut options = OpenOptions::new();
    options.create(true).truncate(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(&extensions).map_err(failure)?.write_all(format!("basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth,clientAuth\nsubjectAltName={san},DNS:localhost,IP:127.0.0.1,IP:::1\n").as_bytes()).map_err(failure)?;
    run(Command::new("openssl")
        .args(["x509", "-req", "-days", "825", "-sha256"])
        .arg("-in")
        .arg(directory.join("server.csr"))
        .arg("-CA")
        .arg(&ca)
        .arg("-CAkey")
        .arg(&key)
        .arg("-set_serial")
        .arg(format!("0x{}", uuid::Uuid::new_v4().simple()))
        .arg("-extfile")
        .arg(&extensions)
        .arg("-out")
        .arg(&staged_cert))
    .await?;
    save_identity(directory, "server", &staged_key, &staged_cert)?;
    export_identity(directory, "server")?;
    fs::remove_file(directory.join("server.csr")).map_err(failure)?;
    fs::remove_file(extensions).map_err(failure)?;
    Ok(())
}
async fn run(command: &mut Command) -> Result<(), Error> {
    command.kill_on_drop(true).stdin(Stdio::null());
    let result = tokio::time::timeout(Duration::from_secs(30), command.output())
        .await
        .map_err(|_| failure("OpenSSL timed out"))?
        .map_err(failure)?;
    if !result.status.success() {
        return Err(failure(String::from_utf8_lossy(&result.stderr)));
    }
    Ok(())
}
fn failure(message: impl std::fmt::Display) -> Error {
    Error::internal(format!("Local TLS configuration: {message}"))
}

// Commit the private key and certificate together before publishing either file.
// A cancelled cluster startup can leave staging files, but cannot publish half a CA.
fn save_identity(
    directory: &Path,
    name: &str,
    key: &Path,
    certificate: &Path,
) -> Result<(), Error> {
    let mut data = fs::read(key).map_err(failure)?;
    data.extend(fs::read(certificate).map_err(failure)?);
    atomic_write(
        &directory.join(format!("{name}.identity.pem")),
        &data,
        0o600,
    )
}
fn export_identity(directory: &Path, name: &str) -> Result<(), Error> {
    let identity =
        fs::read_to_string(directory.join(format!("{name}.identity.pem"))).map_err(failure)?;
    let split = identity
        .find("-----BEGIN CERTIFICATE-----")
        .ok_or_else(|| failure("Invalid saved TLS identity"))?;
    atomic_write(
        &directory.join(format!("{name}.key")),
        &identity.as_bytes()[..split],
        0o600,
    )?;
    atomic_write(
        &directory.join(format!("{name}.crt")),
        &identity.as_bytes()[split..],
        0o644,
    )?;
    for suffix in ["key.pending", "crt.pending"] {
        let path = directory.join(format!("{name}.{suffix}"));
        if path.exists() {
            fs::remove_file(path).map_err(failure)?;
        }
    }
    Ok(())
}
fn atomic_write(path: &Path, data: &[u8], mode: u32) -> Result<(), Error> {
    let staged = path.with_added_extension("next");
    let mut options = OpenOptions::new();
    options.create(true).truncate(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(mode);
    }
    let mut file = options.open(&staged).map_err(failure)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(fs::Permissions::from_mode(mode))
            .map_err(failure)?;
    }
    file.write_all(data).map_err(failure)?;
    file.sync_all().map_err(failure)?;
    fs::rename(staged, path).map_err(failure)?;
    if let Some(parent) = path.parent() {
        std::fs::File::open(parent)
            .map_err(failure)?
            .sync_all()
            .map_err(failure)?;
    }
    Ok(())
}
