//! Native hot standbys for Aurora readers and Multi-AZ instances.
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

pub(super) fn document(cluster: &Value) -> Value {
    native(cluster, &cluster["Local"]["Reader"])
}

pub(super) fn native(cluster: &Value, reader: &Value) -> Value {
    json!({"Engine":cluster["Engine"],"BackupRetentionPeriod":cluster["BackupRetentionPeriod"],"StorageEncrypted":cluster["StorageEncrypted"],"Port":reader["Port"], "ReaderEndpoint":cluster["ReaderEndpoint"],
        "Local":{"Id":reader["Id"],"SeparateStandby":reader["Separate"],
            "StandbySource":cluster["Local"]["Id"],
            "Parameters":cluster["Local"]["Parameters"],"ProxyHosts":cluster["Local"]["ProxyHosts"],"CustomEndpointHosts":cluster["Local"]["CustomEndpointHosts"],"DataGroupHosts":cluster["Local"]["DataGroupHosts"],"MemberEndpointHosts":cluster["Local"]["MemberEndpointHosts"]}})
}

pub(super) fn selected<'a>(cluster: &'a Value, member: &Value) -> Option<&'a Value> {
    cluster["Local"]["Readers"]
        .get(member["Local"]["Id"].as_str()?)
        .filter(|reader| reader["Retired"] != true)
        .or_else(|| cluster["Local"].get("Reader"))
}

pub(super) fn documents(cluster: &Value, include_retired: bool) -> Vec<Value> {
    let mut readers = cluster["Local"]["Readers"]
        .as_object()
        .into_iter()
        .flat_map(|readers| readers.values())
        .filter(|reader| include_retired || reader["Retired"] != true)
        .map(|reader| native(cluster, reader))
        .collect::<Vec<_>>();
    if let Some(reader) = cluster["Local"].get("Reader") {
        if !readers.iter().any(|doc| doc["Local"]["Id"] == reader["Id"]) {
            readers.push(document(cluster));
        }
    }
    readers
}

pub(super) async fn start(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    live: &mut HashMap<String, Child>,
    cluster: &mut Value,
    member: &Value,
) -> Result<u16, Error> {
    let member_id = required(&member["Local"], "Id")?;
    if cluster["Local"]["Readers"].get(member_id).is_none() {
        // Adopt the former shared standby for the first recovered reader.
        let mut reader = if let Some(reader) =
            cluster["Local"].as_object_mut().unwrap().remove("Reader")
        {
            reader
        } else {
            let listener = TcpListener::bind((runtime.bind, 0)).map_err(runtime_error)?;
            json!({"Id":uuid::Uuid::new_v4().to_string(),"Port":listener.local_addr().map_err(runtime_error)?.port(),"Separate":true})
        };
        reader["Member"] = member["DBInstanceIdentifier"].clone();
        if !cluster["Local"]["Readers"].is_object() {
            cluster["Local"]["Readers"] = json!({});
        }
        cluster["Local"]["Readers"][member_id] = reader;
        save_database(store, ctx, cluster)?;
    }
    start_reader(
        runtime,
        live,
        cluster,
        &native(cluster, &cluster["Local"]["Readers"][member_id]),
    )
    .await
}

pub(super) async fn start_native(
    runtime: &Databases,
    live: &mut HashMap<String, Child>,
    cluster: &Value,
) -> Result<u16, Error> {
    let reader = document(cluster);
    start_reader(runtime, live, cluster, &reader).await
}

pub(super) async fn start_reader(
    runtime: &Databases,
    live: &mut HashMap<String, Child>,
    cluster: &Value,
    reader: &Value,
) -> Result<u16, Error> {
    let id = required(&reader["Local"], "Id")?;
    if let Some(child) = live.get_mut(id)
        && child.try_wait().map_err(runtime_error)?.is_none()
    {
        return Ok(native_port(reader)? as u16);
    }
    if mysql::engine(cluster) { return mysql::replicas::start(runtime,live,cluster,reader).await; }
    let directory = runtime.directory(reader)?;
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
    // Compare with the reader target. Independent readers may intentionally
    // reserve more connections than their source.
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
                &reader["Local"]["Parameters"]["max_connections"],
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
    let socket = if read_replicas::is_replica(reader) || global::secondary(reader) {
        format!("/proc/self/cwd/../../{}/pgdata", required(&cluster["Local"],"Id")?)
    } else { "/proc/self/cwd/../../pgdata".to_owned() };
    let conninfo = format!("host={socket} port={} user=rdsadmin application_name={slot}",native_port(cluster)?);
    clear_recovery_configuration(&data)?;
    let mut configuration = fs::read_to_string(data.join("postgresql.auto.conf")).map_err(runtime_error)?;
    configuration.push_str(&format!("primary_conninfo = {}\nprimary_slot_name = {}\n",quote(&conninfo),quote(&slot)));
    private_write(&data.join("postgresql.auto.conf"),configuration.as_bytes())?;
    private_write(&data.join("standby.signal"), b"")?;
    runtime.start_native(live, reader).await?;
    if let Err(error) = catch_up_reader(runtime, cluster, reader).await {
        if let Some(mut child) = live.remove(id) {
            stop_child(&mut child).await;
        }
        return Err(error);
    }
    Ok(native_port(reader)? as u16)
}

// Readiness and credential publication must wait for replay. Aurora writes remain
// asynchronous; Multi-AZ instances configure synchronous acknowledgment.
pub(super) async fn catch_up(runtime: &Databases, cluster: &Value) -> Result<(), Error> {
    for reader in documents(cluster, false) {
        catch_up_reader(runtime, cluster, &reader).await?;
    }
    Ok(())
}

pub(super) const REPLAY_TARGET: &str =
    "SELECT CASE WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn() ELSE pg_current_wal_lsn() END";

pub(super) async fn catch_up_reader(
    runtime: &Databases,
    cluster: &Value,
    reader: &Value,
) -> Result<(), Error> {
    if mysql::engine(cluster) { return mysql::replicas::catch_up(runtime,cluster,reader).await; }
    let data = runtime.directory(reader)?.join("pgdata");
    // A stopped reader will catch up as part of its own startup.
    if !data.join("postmaster.pid").exists() {
        return Ok(());
    }
    let source = runtime.directory(cluster)?.join("pgdata");
    let lsn = runtime
        .sql(
            &source,
            native_port(cluster)?,
            REPLAY_TARGET,
        )
        .await?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let replayed = runtime
            .sql(
                &data,
                native_port(reader)?,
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
            return Err(runtime_error("PostgreSQL standby replay timed out"));
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Ok(())
}

// Keep stale descriptors until their physical slot and data have been removed.
// A stopped cluster defers slot cleanup until its primary is running again.
pub(super) async fn prune(
    runtime: &Databases,
    store: &Store,
    ctx: &Context,
    live: &mut HashMap<String, Child>,
    cluster: &mut Value,
) -> Result<(), Error> {
    let stale = cluster["Local"]["Readers"]
        .as_object()
        .into_iter()
        .flat_map(|readers| readers.iter())
        .filter(|(_, reader)| {
            reader["Retired"] == true
                || !cluster["DBClusterMembers"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|member| {
                        member["IsClusterWriter"] == false
                            && member["DBInstanceIdentifier"] == reader["Member"]
                    })
        })
        .map(|(id, reader)| (id.clone(), native(cluster, reader)))
        .collect::<Vec<_>>();
    if stale.is_empty() {
        return Ok(());
    }
    for (id, _) in &stale {
        cluster["Local"]["Readers"][id]["Retired"] = json!(true);
    }
    save_database(store, ctx, cluster)?;
    let running = match live.get_mut(required(&cluster["Local"], "Id")?) {
        Some(child) => child.try_wait().map_err(runtime_error)?.is_none(),
        None => false,
    };
    for (id, reader) in stale {
        multi_az::fence(runtime, live, &reader).await?;
        logging::archive(runtime, store, ctx, cluster, &reader)?;
        if !running {
            continue;
        }
        let slot = format!(
            "reader_{}",
            uuid::Uuid::parse_str(required(&reader["Local"], "Id")?)
                .map_err(runtime_error)?
                .simple()
        );
        if !mysql::engine(cluster) {
            runtime.sql(&runtime.directory(cluster)?.join("pgdata"), native_port(cluster)?,
                &format!("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name={};", quote(&slot))).await?;
        }
        let directory = runtime.directory(&reader)?;
        match fs::remove_dir_all(directory) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(runtime_error(error)),
        }
        cluster["Local"]["Readers"]
            .as_object_mut()
            .unwrap()
            .remove(&id);
        if cluster["Local"]["Readers"].as_object().unwrap().is_empty()
            && cluster["Local"].get("Reader").is_none() && !mysql::engine(cluster)
        {
            let tls = runtime.directory(cluster)?.join("readers-tls");
            if tls.exists() {
                fs::remove_dir_all(tls).map_err(runtime_error)?;
            }
        }
        save_database(store, ctx, cluster)?;
    }
    Ok(())
}

pub(super) async fn stop(live: &mut HashMap<String, Child>, cluster: &Value) {
    for reader in documents(cluster, true) {
        if let Some(id) = reader["Local"]["Id"].as_str()
            && let Some(mut child) = live.remove(id)
        {
            stop_child(&mut child).await;
        }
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
        match selected(cluster, member)
            .and_then(|reader| reader["Id"].as_str())
            .and_then(|id| live.get_mut(id))
        {
            Some(child) => child.try_wait().map_err(runtime_error)?.is_none(),
            None => false,
        },
    )
}

pub(super) async fn reload(runtime: &Databases, cluster: &Value) -> Result<(), Error> {
    if cluster["MultiAZ"] == true
        || cluster["DBClusterMembers"]
            .as_array()
            .is_some_and(|members| {
                members
                    .iter()
                    .any(|member| member["IsClusterWriter"] == false)
            })
    {
        for reader in documents(cluster, false) {
            runtime.reload(&reader).await?;
        }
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
    let Some(address) = (if cluster["Local"].get("NativePort").is_some() {
        Some(required(cluster, "ReaderEndpoint")?.parse().map_err(runtime_error)?)
    } else { endpoint_address(runtime) }) else {
        return Ok(());
    };
    let has_readers = cluster["DBClusterMembers"]
        .as_array()
        .is_some_and(|members| {
            members
                .iter()
                .any(|member| member["IsClusterWriter"] == false)
        });
    let targets = if has_readers && !global::secondary(cluster) {
        let relays = runtime.relays.lock().map_err(runtime_error)?;
        let mut ports = cluster["Local"]["Readers"]
            .as_object()
            .into_iter()
            .flat_map(|readers| readers.iter())
            .filter(|(id, reader)| {
                reader["Retired"] != true
                    && relays.contains_key(*id)
                    && cluster["DBClusterMembers"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|member| {
                            member["DBInstanceIdentifier"] == reader["Member"]
                                && member["IsClusterWriter"] == false
                        })
            })
            .filter_map(|(_, reader)| reader["Port"].as_u64().map(|port| port as u16))
            .collect::<Vec<_>>();
        if ports.is_empty()
            && let Some(port) = cluster["Local"]["Reader"]["Port"].as_u64()
        {
            ports.push(port as u16);
        }
        ports
    } else {
        vec![native_port(cluster)? as u16]
    };
    let id = format!("{}:reader-endpoint", required(&cluster["Local"], "Id")?);

    members::start(
        runtime,
        &json!({"Engine":cluster["Engine"],"Local":{"Id":id},"Port":cluster["Port"]}),
        address,
        targets,
        true,
    )
}


// Remove only native recovery directives, preserving unrelated ALTER SYSTEM settings.
pub(super) fn clear_recovery_configuration(data: &Path) -> Result<(), Error> {
    let path = data.join("postgresql.auto.conf");
    let text = match fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) if error.kind()==std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(runtime_error(error)),
    };
    let mut kept = String::new();
    for line in text.lines() {
        let key = line.split('=').next().unwrap_or("").trim();
        if matches!(key,"primary_conninfo"|"primary_slot_name"|"restore_command"|"recovery_target_time"|"recovery_target_action"|"recovery_target_timeline"|"recovery_target_lsn"|"recovery_target_name"|"recovery_target_xid"|"recovery_target"|"recovery_target_inclusive") { continue; }
        kept.push_str(line); kept.push('\n');
    }
    private_write(&path,kept.as_bytes())
}
