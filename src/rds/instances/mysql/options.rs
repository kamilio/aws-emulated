//! Opt-in MySQL plugins, loaded only in emulator-owned loopback database processes.
use super::*;

fn memcached(doc: &Value) -> Option<&Value> {
    doc["Local"]["Options"]
        .as_array()?
        .iter()
        .find(|option| option["OptionName"] == "MEMCACHED")
}
fn setting<'a>(option: &'a Value, name: &str) -> &'a str {
    option["OptionSettings"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|s| s["Name"] == name)
        .and_then(|s| s["Value"].as_str())
        .unwrap_or(if name == "BINDING_PROTOCOL" {
            "auto"
        } else {
            "1"
        })
}
fn dependencies(directory: &Path) -> Result<(), Error> {
    for name in ["libmemcached.so", "innodb_engine.so"] {
        if !directory.join(name).is_file() {
            return Err(runtime_error(format!(
                "MEMCACHED requires {name} in {}; install the matching MySQL 8.0 plugin package manually",
                directory.display()
            )));
        }
    }
    Ok(())
}
pub(in crate::rds::instances) fn configure(
    runtime: &Databases,
    doc: &Value,
    command: &mut Command,
) -> Result<(), Error> {
    let directory = runtime.directory(doc)?;
    let marker = directory.join("mysql-memcached-plugin-dir");
    let Some(option) = memcached(doc).filter(|_| marker.exists()) else {
        // Do not activate a plugin inherited from external snapshots or older local data.
        command.arg("--loose-daemon-memcached=OFF");
        return Ok(());
    };
    let plugins = fs::read_to_string(&marker).map_err(runtime_error)?;
    dependencies(Path::new(plugins.trim()))?;
    let address = required(&doc["Endpoint"], "Address")?
        .parse::<IpAddr>()
        .map_err(runtime_error)?;
    if !address.is_loopback() {
        return Err(Error::unsupported("MEMCACHED requires a loopback endpoint"));
    }
    let port = option["Port"]
        .as_u64()
        .ok_or_else(|| invalid("Missing MEMCACHED port"))? as u16;
    drop(TcpListener::bind((address, port)).map_err(|e| {
        runtime_error(format!(
            "MEMCACHED endpoint {address}:{port} is unavailable: {e}"
        ))
    })?);
    command
        .arg("--daemon-memcached=ON")
        .arg("--plugin-load-add=daemon_memcached=libmemcached.so")
        .arg(format!(
            "--daemon-memcached-option=-l{address} -p{port} -U0 -B{}",
            setting(option, "BINDING_PROTOCOL")
        ))
        .arg(format!(
            "--daemon-memcached-r-batch-size={}",
            setting(option, "DAEMON_MEMCACHED_R_BATCH_SIZE")
        ))
        .arg(format!(
            "--daemon-memcached-w-batch-size={}",
            setting(option, "DAEMON_MEMCACHED_W_BATCH_SIZE")
        ));
    Ok(())
}
// Bootstrap packaged native configuration once, preserving user-created container mappings.
// Return true when startup must repeat to load the plugin with its loopback options.
pub(in crate::rds::instances) async fn prepare(
    runtime: &Databases,
    doc: &Value,
) -> Result<bool, Error> {
    if memcached(doc).is_none() {
        return Ok(false);
    }
    let directory = runtime.directory(doc)?;
    let marker = directory.join("mysql-memcached-plugin-dir");
    let plugins = sql(runtime, &directory, "SELECT @@plugin_dir").await?;
    dependencies(Path::new(plugins.trim()))?;
    let option = memcached(doc).expect("enabled option");
    let port = option["Port"]
        .as_u64()
        .ok_or_else(|| invalid("Missing MEMCACHED port"))? as u16;
    let active=sql(runtime,&directory,"SELECT count(*) FROM information_schema.plugins WHERE plugin_name='daemon_memcached' AND plugin_status='ACTIVE'").await?.trim()=="1";
    let owns_port = if active {
        sql(runtime, &directory, "SELECT @@daemon_memcached_option")
            .await?
            .split_whitespace()
            .any(|arg| arg == format!("-p{port}"))
    } else {
        false
    };
    if !owns_port {
        let address = required(&doc["Endpoint"], "Address")?
            .parse::<IpAddr>()
            .map_err(runtime_error)?;
        if !address.is_loopback() {
            return Err(Error::unsupported("MEMCACHED requires a loopback endpoint"));
        }
        drop(TcpListener::bind((address, port)).map_err(|e| {
            runtime_error(format!(
                "MEMCACHED endpoint {address}:{port} is unavailable: {e}"
            ))
        })?);
    }
    if marker.exists() {
        return Ok(false);
    }
    if sql(runtime,&directory,"SELECT count(*) FROM information_schema.tables WHERE table_schema='innodb_memcache' AND table_name='containers'").await?.trim()=="0" {
        let basedir=sql(runtime,&directory,"SELECT @@basedir").await?;
        let script=Path::new(basedir.trim()).join("share/mysql/innodb_memcached_config.sql");
        let config=fs::read_to_string(&script).map_err(|_|runtime_error(format!("MEMCACHED requires {}; install the matching MySQL 8.0 shared files manually",script.display())))?;
        sql(runtime,&directory,&format!("SET SESSION sql_log_bin=0;\n{config}")).await?;
    }
    private_write(&marker, plugins.trim().as_bytes())?;
    Ok(true)
}
pub(in crate::rds::instances) async fn apply(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    live: &mut HashMap<String, Child>,
    doc: &mut Value,
) -> Result<(), Error> {
    // Check installed dependencies and bootstrap while the existing SQL server is healthy.
    prepare(runtime, doc).await?;
    doc["DBInstanceStatus"] = json!("modifying");
    save_database(store, ctx, doc)?;
    if let Some(mut child) = live.remove(required(&doc["Local"], "Id")?) {
        stop_child(&mut child).await;
    }
    if let Err(error) = runtime.start(live, doc).await {
        doc["DBInstanceStatus"] = json!("failed");
        save_database(store, ctx, doc)?;
        return Err(error);
    }
    doc["DBInstanceStatus"] = json!("available");
    crate::rds::options::applied(doc);
    save_database(store, ctx, doc)
}
