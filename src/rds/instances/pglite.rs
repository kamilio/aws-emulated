//! Optional local PGlite transport. The supplied server owns an operation lease
//! across transactions; pretending its single session is a PostgreSQL pool would
//! break advisory locks and leak session state between clients.
use super::*;
use tokio::io::{AsyncBufReadExt, BufReader};

impl Databases {
    /// Select an executable accepting DATA_DIRECTORY SOCKET_PATH --owned and
    /// --version. SQL uses the documented line-delimited PGlite lease protocol.
    /// Existing instances retain their backend and cannot be converted in place.
    pub fn with_pglite(
        mut self,
        server: Option<PathBuf>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        if let Some(server) = server {
            if !self.bind.is_loopback() {
                return Err("PGlite RDS requires a loopback emulator".into());
            }
            self.pglite = Some(fs::canonicalize(server)?);
        }
        Ok(self)
    }

    pub(super) async fn pglite_request(
        &self,
        socket: &Path,
        request: &Value,
    ) -> Result<Value, Error> {
        tokio::time::timeout(Duration::from_secs(10), async {
            let mut stream = tokio::net::UnixStream::connect(socket)
                .await
                .map_err(runtime_error)?;
            stream
                .write_all(format!("{request}\n").as_bytes())
                .await
                .map_err(runtime_error)?;
            let mut reader = BufReader::new(stream);
            let mut line = String::new();
            reader.read_line(&mut line).await.map_err(runtime_error)?;
            if line.len() > 65536 {
                return Err(runtime_error("Invalid PGlite response"));
            }
            let result: Value = serde_json::from_str(&line)?;
            if result["ok"] != true || result["count"] != 0 {
                return Err(runtime_error("PGlite administrative request failed"));
            }
            Ok(result)
        })
        .await
        .map_err(|_| runtime_error("PGlite administrative request timed out"))?
    }

    pub(super) async fn start_pglite(
        &self,
        live: &mut HashMap<String, Child>,
        document: &Value,
    ) -> Result<(), Error> {
        let id = required(&document["Local"], "Id")?;
        if let Some(child) = live.get_mut(id) {
            if child.try_wait().map_err(runtime_error)?.is_none() {
                return Ok(());
            }
            live.remove(id);
        }
        let directory = self.directory(document)?;
        let data = directory.join("pgdata");
        if document["Local"]["Initialized"] == true && !data.join("PG_VERSION").exists() {
            return Err(runtime_error("Existing PGlite data is missing"));
        }
        private_directory(&directory).map_err(runtime_error)?;
        let socket = directory.join("socket");
        let log = OpenOptions::new()
            .create(true)
            .append(true)
            .open(directory.join("pglite.log"))
            .map_err(runtime_error)?;
        let mut child = Command::new(self.pglite.as_ref().expect("PGlite backend"))
            .arg(&data)
            .arg(&socket)
            .arg("--owned")
            .stdin(Stdio::piped())
            .stdout(log.try_clone().map_err(runtime_error)?)
            .stderr(log)
            .kill_on_drop(true)
            .spawn()
            .map_err(runtime_error)?;
        let ready = async {
            for _ in 0..200 {
                if child.try_wait().map_err(runtime_error)?.is_some() {
                    return Err(runtime_error(
                        "PGlite exited during startup; inspect its pglite.log",
                    ));
                }
                if self
                    .pglite_request(&socket, &json!({"op":"ping"}))
                    .await
                    .is_ok()
                {
                    let bootstrap = directory.join("bootstrap.sql");
                    if bootstrap.exists() {
                        let sql = fs::read_to_string(&bootstrap).map_err(runtime_error)?;
                        self.pglite_request(&socket, &json!({"op":"batch","sql":sql}))
                            .await?;
                        fs::remove_file(bootstrap).map_err(runtime_error)?;
                    }
                    return Ok(());
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(runtime_error("PGlite startup timed out"))
        }
        .await;
        if let Err(error) = ready {
            stop_child(&mut child).await;
            return Err(error);
        }
        live.insert(id.into(), child);
        Ok(())
    }
}

pub(super) fn validate(action: &str, input: &Value) -> Result<(), Error> {
    if matches!(
        action,
        "CreateDBSnapshot" | "CopyDBSnapshot" | "RestoreDBInstanceFromDBSnapshot"
    ) {
        return Err(Error::unsupported("PGlite RDS snapshots"));
    }
    if action == "DeleteDBInstance" && text(input, "SkipFinalSnapshot") != Some("true") {
        return Err(Error::unsupported(
            "PGlite final snapshots; set SkipFinalSnapshot=true",
        ));
    }
    if matches!(action, "CreateDBInstance" | "ModifyDBInstance") {
        if input.get("Port").is_some() || text(input, "DBName").is_some_and(|v| v != "postgres") {
            return Err(Error::unsupported(
                "PGlite uses the postgres database over a private Unix socket, without a TCP port",
            ));
        }
        if text(input, "ManageMasterUserPassword") == Some("true")
            || input.get("MasterUserSecretKmsKeyId").is_some()
            || text(input, "RotateMasterUserPassword") == Some("true")
        {
            return Err(Error::unsupported(
                "PGlite managed credentials; access is controlled by Unix socket permissions",
            ));
        }
        if text(input, "PubliclyAccessible") == Some("true")
            || input.as_object().is_some_and(|fields| {
                fields
                    .keys()
                    .any(|k| k.starts_with("VpcSecurityGroupIds") || k == "DBSubnetGroupName")
            })
        {
            return Err(Error::unsupported(
                "PGlite uses local Unix socket permissions, not VPC networking",
            ));
        }
    }
    Ok(())
}
