//! A native hot standby enforces Aurora reader semantics without interpreting SQL.
use super::*;

pub(super) fn writer(cluster: &Value, member: &Value) -> bool {
    cluster["DBClusterMembers"]
        .as_array()
        .is_some_and(|members| {
            members.iter().any(|entry| {
                entry["DBInstanceIdentifier"] == member["DBInstanceIdentifier"]
                    && entry["IsClusterWriter"] == true
            })
        })
}

fn document(cluster: &Value) -> Value {
    json!({"Port":cluster["Local"]["Reader"]["Port"], "ReaderEndpoint":cluster["ReaderEndpoint"],
        "Local":{"Id":cluster["Local"]["Reader"]["Id"],
            "StandbySource":cluster["Local"]["Id"],
            "Parameters":cluster["Local"]["Parameters"],"ProxyHosts":cluster["Local"]["ProxyHosts"]}})
}

pub(super) async fn start(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    live: &mut HashMap<String, Child>,
    cluster: &mut Value,
) -> Result<u16, Error> {
    if cluster["Local"].get("Reader").is_none() {
        let listener = TcpListener::bind((runtime.bind, 0)).map_err(runtime_error)?;
        cluster["Local"]["Reader"] = json!({"Id":uuid::Uuid::new_v4().to_string(),
            "Port":listener.local_addr().map_err(runtime_error)?.port()});
        save(
            &*store.lock()?,
            ctx,
            "cluster",
            required(cluster, "DBClusterIdentifier")?,
            cluster,
        )?;
    }
    let reader = document(cluster);
    let id = required(&reader["Local"], "Id")?;
    if let Some(child) = live.get_mut(id)
        && child.try_wait().map_err(runtime_error)?.is_none()
    {
        return Ok(native_port(&reader)? as u16);
    }
    let directory = runtime.directory(&reader)?;
    private_directory(&directory).map_err(runtime_error)?;
    let data = directory.join("pgdata");
    let source = runtime.directory(cluster)?.join("pgdata");
    let slot = format!(
        "reader_{}",
        uuid::Uuid::parse_str(id).map_err(runtime_error)?.simple()
    );
    // A bounded slot retains WAL during ordinary restarts. If it was invalidated
    // after a long outage, rebuild only the disposable reader copy.
    let retained = runtime.sql(&source, native_port(cluster)?, &format!(
        "SELECT count(*) FROM pg_replication_slots WHERE slot_name={} AND restart_lsn IS NOT NULL AND wal_status <> 'lost';", quote(&slot)
    )).await?.trim() == "1";
    let initialized = data.join("PG_VERSION").exists();
    // Recovery cannot start below the old primary's shared-memory settings.
    // Re-seed after max_connections changes so the checkpoint matches the
    // current primary, including when the setting was reduced on reboot.
    let same_connections = if initialized {
        output(
            runtime
                .command("postgres")
                .arg("-D")
                .arg(&data)
                .args(["-C", "max_connections"]),
        )
        .await?
        .trim()
            == required(
                &cluster["Local"]["Parameters"]["max_connections"],
                "ParameterValue",
            )?
    } else {
        false
    };
    if !retained || !initialized || !same_connections {
        runtime.sql(&source, native_port(cluster)?, &format!(
            "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name={}; SELECT pg_create_physical_replication_slot({}, true);", quote(&slot), quote(&slot)
        )).await?;
        let staging = directory.join("seed");
        if staging.exists() {
            fs::remove_dir_all(&staging).map_err(runtime_error)?;
        }
        output(
            runtime
                .command("pg_basebackup")
                .current_dir(&source)
                .args([
                    "--host=/proc/self/cwd",
                    "--username=rdsadmin",
                    "--wal-method=stream",
                    "--checkpoint=fast",
                ])
                .arg(format!("--port={}", native_port(cluster)?))
                .arg(format!("--slot={slot}"))
                .arg("--pgdata")
                .arg(&staging),
        )
        .await?;
        if data.exists() {
            fs::remove_dir_all(&data).map_err(runtime_error)?;
        }
        fs::rename(staging, &data).map_err(runtime_error)?;
    }
    // The postmaster's cwd is its own data directory. /proc/self/cwd keeps
    // Unix socket names short even in deeply nested test/worktree paths.
    let conninfo = format!(
        "host=/proc/self/cwd/../../pgdata port={} user=rdsadmin application_name={slot}",
        native_port(cluster)?
    );
    private_write(
        &data.join("postgresql.auto.conf"),
        format!(
            "primary_conninfo = {}\nprimary_slot_name = {}\n",
            quote(&conninfo),
            quote(&slot)
        )
        .as_bytes(),
    )?;
    private_write(&data.join("standby.signal"), b"")?;
    runtime.start(live, &reader).await?;
    if let Err(error) = catch_up(runtime, cluster).await {
        stop(live, cluster).await;
        return Err(error);
    }
    Ok(native_port(&reader)? as u16)
}

// Readiness and credential publication must wait for replay. Ordinary SQL writes
// remain asynchronous, so an unavailable reader never blocks primary commits.
pub(super) async fn catch_up(runtime: &Databases, cluster: &Value) -> Result<(), Error> {
    if cluster["Local"].get("Reader").is_none() {
        return Ok(());
    }
    let reader = document(cluster);
    let data = runtime.directory(&reader)?.join("pgdata");
    // A stopped reader will catch up as part of its own startup.
    if !data.join("postmaster.pid").exists() {
        return Ok(());
    }
    let source = runtime.directory(cluster)?.join("pgdata");
    let lsn = runtime
        .sql(
            &source,
            native_port(cluster)?,
            "SELECT pg_current_wal_lsn();",
        )
        .await?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let replayed = runtime
            .sql(
                &data,
                native_port(&reader)?,
                &format!(
                    "SELECT pg_is_in_recovery() AND pg_last_wal_replay_lsn() >= {}::pg_lsn;",
                    quote(lsn.trim())
                ),
            )
            .await?;
        if replayed.trim() == "t" {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(runtime_error("Aurora reader replay timed out"));
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Ok(())
}

pub(super) async fn stop(live: &mut HashMap<String, Child>, cluster: &Value) {
    if let Some(id) = cluster["Local"]["Reader"]["Id"].as_str()
        && let Some(mut child) = live.remove(id)
    {
        stop_child(&mut child).await;
    }
}

pub(super) fn running(
    live: &mut HashMap<String, Child>,
    cluster: &Value,
    member: &Value,
) -> Result<bool, Error> {
    if writer(cluster, member) {
        return Ok(true);
    }
    Ok(
        match cluster["Local"]["Reader"]["Id"]
            .as_str()
            .and_then(|id| live.get_mut(id))
        {
            Some(child) => child.try_wait().map_err(runtime_error)?.is_none(),
            None => false,
        },
    )
}

pub(super) async fn reload(runtime: &Databases, cluster: &Value) -> Result<(), Error> {
    if cluster["Local"].get("Reader").is_some()
        && cluster["DBClusterMembers"]
            .as_array()
            .is_some_and(|members| {
                members
                    .iter()
                    .any(|member| member["IsClusterWriter"] == false)
            })
    {
        let reader = document(cluster);
        let mut hosts = vec![runtime.host.as_str()];
        if let Some(address) = cluster["ReaderEndpoint"].as_str() { hosts.push(address); }
        hosts.extend(cluster["Local"]["ProxyHosts"].as_array().into_iter().flatten().filter_map(Value::as_str));
        crate::tls::ensure_certificate_for_hosts(&runtime.root, &runtime.directory(&reader)?, &hosts).await?;
        runtime.reload(&reader).await?;
    }
    Ok(())
}

// AWS cluster endpoints share a port. On the local IPv4 network a distinct
// loopback address preserves that contract without system DNS or privileged setup.
pub(super) fn endpoint_address(runtime: &Databases) -> Option<IpAddr> {
    match runtime.bind {
        IpAddr::V4(ip)
            if ip.is_loopback()
                && (runtime.host == ip.to_string() || runtime.host == "localhost") =>
        {
            Some(IpAddr::V4(std::net::Ipv4Addr::new(
                127,
                0,
                0,
                if ip.octets() == [127, 0, 0, 2] { 3 } else { 2 },
            )))
        }
        _ => None,
    }
}

pub(super) async fn stop_endpoint(runtime: &Databases, cluster: &Value) -> Result<(), Error> {
    members::stop(
        runtime,
        &format!("{}:reader-endpoint", required(&cluster["Local"], "Id")?),
    )
    .await
}

pub(super) async fn endpoint(runtime: &Databases, cluster: &Value) -> Result<(), Error> {
    if cluster["Status"] != "available" {
        return stop_endpoint(runtime, cluster).await;
    }
    let Some(address) = endpoint_address(runtime) else {
        return Ok(());
    };
    let has_readers = cluster["DBClusterMembers"]
        .as_array()
        .is_some_and(|members| {
            members
                .iter()
                .any(|member| member["IsClusterWriter"] == false)
        });
    let target = if has_readers {
        // Recovery starts member listeners in sequence; wait for the first reader
        // to initialize the shared standby before switching the cluster endpoint.
        let Some(port) = cluster["Local"]["Reader"]["Port"].as_u64() else {
            return Ok(());
        };
        port as u16
    } else {
        native_port(cluster)? as u16
    };
    let id = format!("{}:reader-endpoint", required(&cluster["Local"], "Id")?);
    let changed = runtime
        .relays
        .lock()
        .map_err(runtime_error)?
        .get(&id)
        .is_some_and(|relay| relay.target != target);
    if changed {
        stop_endpoint(runtime, cluster).await?;
    }
    members::start(
        runtime,
        &json!({"Local":{"Id":id},"Port":cluster["Port"]}),
        address,
        target,
    )
}
