//! Native MySQL processes and administrative SQL. Application sessions use MySQL itself.
use super::*;
pub(super) mod backups;
pub(super) mod import;
pub(super) mod history;
pub(super) mod replicas;
pub(super) mod options;
pub(super) mod transport;

pub(super) fn engine(document: &Value) -> bool {
    matches!(document["Engine"].as_str(), Some("mysql" | "aurora-mysql"))
}

pub(super) fn family(engine: &str, version: &str) -> String {
    if matches!(engine, "mysql" | "aurora-mysql") {
        format!(
            "{engine}{}",
            version.split('.').take(2).collect::<Vec<_>>().join(".")
        )
    } else {
        format!("{engine}{}", version.split('.').next().unwrap_or(version))
    }
}

pub(super) fn compatible_version(requested: &str, native: &str, aurora: bool) -> bool {
    if requested == native || native.starts_with(&format!("{requested}.")) {
        return true;
    }
    if aurora && let Some((base, release)) = requested.split_once(".mysql_aurora.") {
        return native.starts_with(&format!("{base}."))
            && release.split('.').count() == 3
            && release
                .split('.')
                .all(|part| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit()));
    }
    false
}

fn literal(value: &str) -> String {
    format!("'{}'", value.replace('\\', "\\\\").replace('\'', "''"))
}

pub(super) fn password(username: &str, password: &str) -> String {
    format!(
        "ALTER USER {}@'%' IDENTIFIED BY {};",
        literal(username),
        literal(password)
    )
}

pub(super) fn bootstrap(username: &str, database: &str, secret: &str) -> String {
    let create_database = if database.is_empty() {
        String::new()
    } else {
        format!(
            "CREATE DATABASE IF NOT EXISTS `{}`;",
            database.replace('`', "``")
        )
    };
    format!(
        "CREATE USER IF NOT EXISTS {user}@'%' IDENTIFIED BY {secret};\n{password}\n{create_database}\nGRANT SELECT,INSERT,UPDATE,DELETE,CREATE,DROP,REFERENCES,INDEX,ALTER,CREATE TEMPORARY TABLES,LOCK TABLES,EXECUTE,CREATE VIEW,SHOW VIEW,CREATE ROUTINE,ALTER ROUTINE,EVENT,TRIGGER ON *.* TO {user}@'%';\nREVOKE SELECT,INSERT,UPDATE,DELETE,CREATE,DROP,REFERENCES,INDEX,ALTER,CREATE TEMPORARY TABLES,LOCK TABLES,EXECUTE,CREATE VIEW,SHOW VIEW,CREATE ROUTINE,ALTER ROUTINE,EVENT,TRIGGER ON mysql.* FROM {user}@'%';\n",
        user = literal(username),
        secret = literal(secret),
        password = password(username, secret)
    )
}

fn command(binary: &Path) -> Command {
    let mut command = Command::new(binary);
    command.kill_on_drop(true);
    for (key, _) in std::env::vars_os() {
        if key.as_encoded_bytes().starts_with(b"MYSQL") {
            command.env_remove(key);
        }
    }
    command.env("MYSQL_TEST_LOGIN_FILE", "/dev/null");
    command
}

pub(super) async fn version(runtime: &Databases) -> Result<String, Error> {
    let result = output(command(&runtime.mysql_server).arg("--no-defaults").arg("--version")).await
        .map_err(|mut error| {
            error.message.push_str("; install MySQL 8 with its client tools manually, then set --mysql-server and --mysql-client (AWS_MOCK_MYSQL_SERVER and AWS_MOCK_MYSQL_CLIENT)");
            error
        })?;
    output(command(&runtime.mysql_client).arg("--no-defaults").arg("--version")).await.map_err(|_|runtime_error(
        "MySQL requires the matching mysql client tools; install them manually and set --mysql-client or AWS_MOCK_MYSQL_CLIENT"
    ))?;
    let version = result
        .split_whitespace()
        .find(|part| part.starts_with("8.0.") || part.starts_with("8.4."))
        .ok_or_else(|| invalid("The configured MySQL runtime must be MySQL 8.0 or 8.4"))?;
    Ok(version.split('-').next().unwrap().to_owned())
}

pub(super) async fn sql(
    runtime: &Databases,
    directory: &Path,
    statement: &str,
) -> Result<String, Error> {
    let mut child = command(&runtime.mysql_client)
        .arg(format!(
            "--defaults-file={}",
            directory.join("mysql-client.cnf").display()
        ))
        .args([
            "--batch",
            "--raw",
            "--skip-column-names",
            "--protocol=SOCKET",
            "--socket=/proc/self/cwd/mysql.sock",
            "--connect-timeout=2",
        ])
        .current_dir(directory.join("mysql-data"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(runtime_error)?;
    tokio::time::timeout(Duration::from_secs(30), async {
        let mut stdin = child
            .stdin
            .take()
            .ok_or_else(|| runtime_error("Missing MySQL admin input"))?;
        stdin
            .write_all(statement.as_bytes())
            .await
            .map_err(runtime_error)?;
        drop(stdin);
        let output = child.wait_with_output().await.map_err(runtime_error)?;
        if !output.status.success() {
            return Err(runtime_error("MySQL admin command failed"));
        }
        Ok(String::from_utf8_lossy(&output.stdout).into_owned())
    })
    .await
    .map_err(|_| runtime_error("MySQL admin command timed out"))?
}

fn initialize_admin(directory: &Path) -> Result<(), Error> {
    let secret = uuid::Uuid::new_v4().simple().to_string();
    private_write(
        &directory.join("mysql-client.cnf"),
        format!("[client]\nuser=root\npassword={secret}\n").as_bytes(),
    )?;
    private_write(
        &directory.join("mysql-init.sql"),
        format!("ALTER USER 'root'@'localhost' IDENTIFIED BY '{secret}';\n").as_bytes(),
    )?;
    Ok(())
}

pub(super) async fn start(
    runtime: &Databases,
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
    fence(runtime, document).await?;
    let directory = runtime.directory(document)?;
    private_directory(&directory).map_err(runtime_error)?;
    backups::seed(runtime, document).await?;
    let data = directory.join("mysql-data");
    let initialized = data.join("mysql").is_dir();
    if !initialized {
        if document["Local"]["Initialized"] == true || !directory.join("bootstrap.sql").exists() {
            return Err(runtime_error(
                "MySQL data directory is missing; refusing to initialize over a saved database",
            ));
        }
        private_directory(&data).map_err(runtime_error)?;
        output(
            command(&runtime.mysql_server)
                .args(["--no-defaults", "--initialize-insecure"])
                .arg(format!("--datadir={}", data.display())),
        )
        .await?;
        initialize_admin(&directory)?;
    }
    if !directory.join("mysql-client.cnf").is_file() {
        return Err(runtime_error(
            "MySQL administrator configuration is missing",
        ));
    }
    runtime.certificate(document).await?;
    let log = OpenOptions::new()
        .create(true)
        .append(true)
        .open(directory.join("mysql.log"))
        .map_err(runtime_error)?;
    let mut command = command(&runtime.mysql_server);
    command
        .args([
            "--no-defaults",
            "--offline-mode=ON",
            "--mysqlx=OFF",
            "--skip-name-resolve",
            "--partial-revokes=ON",
            "--local-infile=OFF",
            "--secure-file-priv=NULL",
            "--socket=/proc/self/cwd/mysql.sock",
            "--innodb-buffer-pool-size=32M",
            "--innodb-log-file-size=16M",
            "--tls-version=TLSv1.2,TLSv1.3",
        ])
        .args([
            "--gtid-mode=ON",
            "--enforce-gtid-consistency=ON",
            "--log-replica-updates=ON",
            "--binlog-format=ROW",
        ])
        .arg(format!(
            "--server-id={}",
            u32::from_le_bytes(
                uuid::Uuid::parse_str(id).map_err(runtime_error)?.as_bytes()[..4]
                    .try_into()
                    .unwrap()
            )
            .max(1)
        ))
        .arg(format!(
            "--binlog-expire-logs-seconds={}",
            if document["BackupRetentionPeriod"].as_u64().unwrap_or(0) > 0 || document["BacktrackWindow"].as_u64().unwrap_or(0) > 0 {
                0
            } else {
                86400
            }
        ))
        .arg(format!("--log-bin={}", directory.join("binlog").display()))
        .arg(format!("--datadir={}", data.display()))
        .arg(format!(
            "--pid-file={}",
            directory.join("mysql.pid").display()
        ))
        .arg(format!("--port={}", native_port(document)?))
        .arg(format!("--bind-address={}", runtime.bind))
        .arg(format!(
            "--ssl-ca={}",
            runtime.root.join("ca.crt").display()
        ))
        .arg(format!(
            "--ssl-cert={}",
            directory.join("server.crt").display()
        ))
        .arg(format!(
            "--ssl-key={}",
            directory.join("server.key").display()
        ))
        .current_dir(&directory)
        .stdin(Stdio::null())
        .stdout(log.try_clone().map_err(runtime_error)?)
        .stderr(log);
    for (name, parameter) in document["Local"]["Parameters"]
        .as_object()
        .into_iter()
        .flatten()
    {
        command.arg(format!(
            "--{}={}",
            name.replace('_', "-"),
            required(parameter, "ParameterValue")?
        ));
    }
    options::configure(runtime,document,&mut command)?;
    command.arg("--skip-replica-start");
    if document["Local"].get("StandbySource").is_some()
        || document["Local"]["Failover"]["Stage"] == "promote"
    {
        command.arg("--super-read-only=ON");
    }
    if directory.join("mysql-init.sql").exists() {
        command.arg(format!(
            "--init-file={}",
            directory.join("mysql-init.sql").display()
        ));
    }
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::process::CommandExt;
        let parent = nix::unistd::getpid();
        unsafe {
            command.as_std_mut().pre_exec(move || {
                // MySQL blocks termination signals on its main thread; a thread-directed
                // parent-death SIGTERM can remain pending forever. InnoDB recovers after SIGKILL.
                nix::sys::prctl::set_pdeathsig(nix::sys::signal::Signal::SIGKILL)
                    .map_err(std::io::Error::from)?;
                if nix::unistd::getppid() != parent {
                    return Err(std::io::Error::from(nix::errno::Errno::ECHILD));
                }
                Ok(())
            });
        }
    }
    let mut child = command.spawn().map_err(runtime_error)?;
    let startup_timeout = if document["Local"].get("RestoreTime").is_some() {
        120
    } else {
        30
    };
    let ready = tokio::time::timeout(Duration::from_secs(startup_timeout), async {
        loop {
            if child.try_wait().map_err(runtime_error)?.is_some() {
                return Err(runtime_error(
                    "MySQL exited during startup; inspect mysql.log",
                ));
            }
            if sql(runtime, &directory, "SELECT 1")
                .await
                .is_ok_and(|value| value.trim() == "1")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        history::replay(runtime, document).await?;
        let bootstrap = directory.join("bootstrap.sql");
        if bootstrap.exists() {
            sql(
                runtime,
                &directory,
                &fs::read_to_string(&bootstrap).map_err(runtime_error)?,
            )
            .await?;
            fs::remove_file(bootstrap).map_err(runtime_error)?;
        }
        if directory.join("mysql-init.sql").exists() {
            fs::remove_file(directory.join("mysql-init.sql")).map_err(runtime_error)?;
        }
        if read_replicas::is_replica(document)
            && document["Local"].get("Promotion").is_none()
            && sql(runtime, &directory, "SELECT count(*) FROM performance_schema.replication_connection_configuration").await?.trim() != "0"
        {
            // A clone of a reader can contain the donor's upstream channel.
            // Never start that channel before configuring the direct parent.
            if document["Local"]["Initialized"] == true {
                sql(runtime, &directory, "START REPLICA").await?;
            } else {
                sql(runtime, &directory, "RESET REPLICA ALL").await?;
            }
        }
        let options_prepared=options::prepare(runtime,document).await?;
        // Publish application sessions only after bootstrap or binlog recovery.
        if document["Local"]["BlueGreenFrozen"]==true || document["Local"]["BlueGreenOld"]==true {
            sql(runtime,&directory,"SET GLOBAL super_read_only=ON").await?;
        }
        sql(runtime, &directory, "SET GLOBAL offline_mode=OFF").await?;
        Ok(options_prepared)
    })
    .await
    .unwrap_or_else(|_| Err(runtime_error("MySQL startup timed out")));
    if let Err(error) = ready {
        stop_child(&mut child).await;
        return Err(error);
    }
    if matches!(ready,Ok(true)) {
        stop_child(&mut child).await;
        return Box::pin(start(runtime,live,document)).await;
    }
    live.insert(id.to_owned(), child);
    Ok(())
}

pub(super) async fn fence(runtime: &Databases, document: &Value) -> Result<(), Error> {
    let directory = runtime.directory(document)?;
    let Some(pid) = fs::read_to_string(directory.join("mysql.pid"))
        .ok()
        .and_then(|text| text.trim().parse::<i32>().ok())
        .filter(|pid| *pid > 0)
    else {
        return Ok(());
    };
    let process = nix::unistd::Pid::from_raw(pid);
    if nix::sys::signal::kill(process, None).is_err() {
        return Ok(());
    }
    let expected = fs::canonicalize(directory.join("mysql-data")).map_err(runtime_error)?;
    if fs::canonicalize(format!("/proc/{pid}/cwd")).ok() != Some(expected) {
        return Err(runtime_error(
            "Refusing to stop a MySQL PID belonging to another directory",
        ));
    }
    nix::sys::signal::kill(process, nix::sys::signal::Signal::SIGTERM).map_err(runtime_error)?;
    for _ in 0..300 {
        if !directory.join("mysql.pid").exists() || nix::sys::signal::kill(process, None).is_err() {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Err(runtime_error("Previous MySQL process has not stopped"))
}

pub(super) async fn reload(runtime: &Databases, document: &Value) -> Result<(), Error> {
    runtime.certificate(document).await?;
    let mut statements = format!(
        "ALTER INSTANCE RELOAD TLS;\nSET GLOBAL binlog_expire_logs_seconds={};\n",
        if document["BackupRetentionPeriod"].as_u64().unwrap_or(0) > 0 || document["BacktrackWindow"].as_u64().unwrap_or(0) > 0 {
            0
        } else {
            86400
        }
    );
    for (name, value) in document["Local"]["Parameters"]
        .as_object()
        .into_iter()
        .flatten()
    {
        if value["ApplyType"] == "dynamic" {
            let parameter = required(value, "ParameterValue")?;
            let setting = if matches!(value["DataType"].as_str(), Some("integer" | "boolean")) {
                parameter.parse::<i64>().map_err(runtime_error)?.to_string()
            } else {
                literal(parameter)
            };
            statements.push_str(&format!("SET GLOBAL `{name}`={setting};\n"));
        }
    }
    sql(runtime, &runtime.directory(document)?, &statements).await?;
    Ok(())
}
