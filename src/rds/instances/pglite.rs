//! Optional local PGlite transport. The supplied server owns an operation lease
//! across transactions; pretending its single session is a PostgreSQL pool would
//! break advisory locks and leak session state between clients.
use super::*;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};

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
            let mut reader = BufReader::new(stream.take(65537));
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
        let socket = directory.join("socket");
        std::os::unix::net::SocketAddr::from_pathname(&socket).map_err(|error| {
            runtime_error(format!(
                "Invalid PGlite socket path: {error}; use a shorter --data path"
            ))
        })?;
        private_directory(&directory).map_err(runtime_error)?;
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
        let ready = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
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
        })
        .await
        .unwrap_or_else(|_| Err(runtime_error("PGlite startup timed out")));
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
        "CreateDBSnapshot" | "CopyDBSnapshot" | "RestoreDBInstanceFromDBSnapshot" | "RestoreDBInstanceToPointInTime"
    ) {
        return Err(Error::unsupported("PGlite RDS snapshots"));
    }
    if action == "DeleteDBInstance" && text(input, "SkipFinalSnapshot") != Some("true") {
        return Err(Error::unsupported(
            "PGlite final snapshots; set SkipFinalSnapshot=true",
        ));
    }
    if matches!(action, "CreateDBInstance" | "ModifyDBInstance") {
        if clusters::boolean(input,"MultiAZ",false)? { return Err(Error::unsupported("PGlite Multi-AZ requires native PostgreSQL")); }
        if crate::rds::backups::retention(input, 0)? > 0 {
            return Err(Error::unsupported("PGlite automated backups require native PostgreSQL"));
        }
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    use tokio::net::UnixListener;

    struct Directory(PathBuf);
    impl Directory {
        fn new() -> Self {
            let path = PathBuf::from(".work").join(format!(
                "pg-{}",
                &uuid::Uuid::new_v4().simple().to_string()[..8]
            ));
            fs::create_dir_all(&path).unwrap();
            Self(path)
        }
        fn databases(&self) -> Databases {
            let mut databases = Databases::new(
                PathBuf::new(),
                &self.0.join("state.sqlite"),
                "127.0.0.1".parse().unwrap(),
                "127.0.0.1".into(),
            )
            .unwrap();
            // Keep socket fixtures independent of the checkout's path length.
            databases.root = self.0.join("state.rds");
            databases
        }
    }
    impl Drop for Directory {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[tokio::test]
    async fn oversized_response_is_rejected_without_waiting_for_a_newline() {
        let directory = Directory::new();
        let socket = directory.0.join("socket");
        let listener = UnixListener::bind(&socket).unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            stream.write_all(&vec![b' '; 65537]).await.unwrap();
            std::future::pending::<()>().await;
        });
        let databases = directory.databases();
        let result = tokio::time::timeout(
            Duration::from_secs(1),
            databases.pglite_request(&socket, &json!({"op":"ping"})),
        )
        .await;
        server.abort();
        let error = result
            .expect("an oversized unterminated line must fail promptly")
            .unwrap_err();
        assert!(error.message.contains("Invalid PGlite response"), "{error}");
    }

    #[tokio::test]
    async fn oversized_socket_path_is_rejected_before_starting_the_server() {
        let directory = Directory::new();
        let mut databases = directory.databases();
        databases.root = directory.0.join("d".repeat(120));
        let document = json!({"Local":{"Id":uuid::Uuid::new_v4().to_string(),"Backend":"pglite"}});
        let data = databases.directory(&document).unwrap();
        let mut children = HashMap::new();
        let error = databases
            .start_pglite(&mut children, &document)
            .await
            .unwrap_err();
        assert!(error.message.contains("use a shorter --data path"), "{error}");
        assert!(children.is_empty());
        assert!(!data.exists());
    }

    #[tokio::test]
    async fn startup_has_one_deadline_even_when_the_server_accepts_but_never_replies() {
        let directory = Directory::new();
        let executable = directory.0.join("server");
        fs::write(
            &executable,
            "#!/bin/sh\necho $$ > \"${2%/*}/pid\"\nexec sleep 60\n",
        )
        .unwrap();
        fs::set_permissions(&executable, fs::Permissions::from_mode(0o700)).unwrap();
        let databases = directory.databases().with_pglite(Some(executable)).unwrap();
        let id = uuid::Uuid::new_v4().to_string();
        let document = json!({"Local":{"Id":id,"Backend":"pglite"}});
        let data = databases.directory(&document).unwrap();
        fs::create_dir_all(&data).unwrap();
        // Keep the fixture path short enough for the platform Unix socket limit.
        let socket = data.join("socket");
        let listener = UnixListener::bind(&socket).unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let _stream = stream;
            std::future::pending::<()>().await;
        });
        let mut children = HashMap::new();
        let result = tokio::time::timeout(
            Duration::from_secs(12),
            databases.start_pglite(&mut children, &document),
        )
        .await;
        server.abort();
        databases.stop_children(&mut children).await;
        let error = result
            .expect("startup must not multiply per-request timeouts by 200 retries")
            .unwrap_err();
        assert!(error.message.contains("startup timed out"), "{error}");
        assert!(children.is_empty());
        let pid = fs::read_to_string(data.join("pid"))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert_eq!(
            nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), None),
            Err(nix::errno::Errno::ESRCH)
        );
    }

    #[tokio::test]
    async fn a_complete_response_at_the_size_limit_is_accepted() {
        let directory = Directory::new();
        let socket = directory.0.join("socket");
        let listener = UnixListener::bind(&socket).unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut stream = BufReader::new(stream);
            let mut request = String::new();
            stream.read_line(&mut request).await.unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(&request).unwrap(),
                json!({"op":"ping"})
            );
            let mut response = br#"{"ok":true,"count":0}"#.to_vec();
            response.resize(65535, b' ');
            response.push(b'\n');
            stream.get_mut().write_all(&response).await.unwrap();
        });
        let response = directory
            .databases()
            .pglite_request(&socket, &json!({"op":"ping"}))
            .await
            .unwrap();
        assert_eq!(response, json!({"ok":true,"count":0}));
        server.await.unwrap();
    }
}
