//! Native single-shard online migration from an explicitly supplied loopback source.
//! A real replica preserves native values, streams, pending entries and expirations.
//! Cutover reconnects clients; multi-shard, source TLS and source AUTH remain unsupported.
use super::{runtime::*, *};
use std::{collections::HashMap, net::SocketAddr, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    process::Child,
    task::{JoinHandle, JoinSet},
};

const JOURNAL: &str = "ServerlessMigration";
fn state(message: &str) -> Error {
    Error::new("InvalidServerlessCacheStateFault", message)
}
pub(super) fn active(group: &Value) -> bool {
    group["Local"].get(JOURNAL).is_some()
}
fn persist(store: &Store, group: &Value) -> Result<(), Error> {
    save(
        &*store.lock()?,
        &context(group)?,
        "replicationgroup",
        required(group, "ReplicationGroupId")?,
        group,
    )
}
fn event(store: &Store, group: &Value, message: &str) -> Result<(), Error> {
    let ctx = context(group)?;
    store.lock()?.execute("INSERT INTO elasticache_events(account,region,source,name,time,message) VALUES(?1,?2,'serverless-cache',?3,?4,?5)",params![ctx.account,ctx.region,required(&group["Local"],"Serverless")?,chrono::Utc::now().timestamp_millis(),message])?;
    Ok(())
}
fn address(value: &Value) -> Result<SocketAddr, Error> {
    let address = super::endpoints::address(value)
        .map_err(|_| invalid("Source endpoint requires a literal IP address and valid port"))?;
    if !address.ip().is_loopback() || !address.is_ipv4() || address.port() == 0 {
        return Err(Error::unsupported(
            "Serverless migration only connects to literal IPv4 loopback sources",
        ));
    }
    Ok(address)
}
async fn source_command(endpoint: &Value, args: &[&str]) -> Result<Vec<u8>, Error> {
    let address = address(endpoint)?;
    tokio::time::timeout(Duration::from_secs(3), async {
        let mut stream = BufReader::new(TcpStream::connect(address).await.map_err(runtime_error)?);
        let wire = request_bytes(args);
        stream
            .get_mut()
            .write_all(&wire)
            .await
            .map_err(runtime_error)?;
        let mut line = String::new();
        stream.read_line(&mut line).await.map_err(runtime_error)?;
        if line.starts_with('+') || line.starts_with(':') {
            return Ok(line[1..].trim_end().as_bytes().to_vec());
        }
        let len = line
            .strip_prefix('$')
            .and_then(|v| v.trim().parse::<usize>().ok())
            .filter(|v| *v <= 1024 * 1024)
            .ok_or_else(|| runtime_error(format!("Migration source response: {}", line.trim())))?;
        let mut value = vec![0; len + 2];
        stream.read_exact(&mut value).await.map_err(runtime_error)?;
        if &value[len..] != b"\r\n" {
            return Err(runtime_error("Invalid migration source bulk terminator"));
        }
        value.truncate(len);
        Ok(value)
    })
    .await
    .map_err(|_| runtime_error("Migration source timed out"))?
}
fn info(bytes: &[u8]) -> BTreeMap<String, String> {
    String::from_utf8_lossy(bytes)
        .lines()
        .filter_map(|s| s.split_once(':').map(|(k, v)| (k.into(), v.into())))
        .collect()
}
async fn validate_source(endpoint: &Value, target: &Value) -> Result<String, Error> {
    let server = info(&source_command(endpoint, &["INFO", "server"]).await?);
    let (engine, version) = if let Some(v) = server.get("valkey_version") {
        ("valkey", v)
    } else {
        (
            "redis",
            server
                .get("redis_version")
                .ok_or_else(|| invalid("Source has no native engine version"))?,
        )
    };
    let version = super::engine::version(version)?;
    let minimum = if engine == "valkey" {
        vec![7, 2, 0]
    } else {
        vec![4, 0, 0]
    };
    let maximum = if engine == "valkey" {
        vec![8, 2, 0]
    } else {
        vec![7, 3, 0]
    };
    if version < minimum
        || version >= maximum
        || version > super::engine::version(required(target, "EngineVersion")?)?
    {
        return Err(invalid(
            "Source must be Redis 4.0–7.2 or Valkey 7.2–8.1, no newer than the target",
        ));
    }
    // WRITE-only pausing keeps replication/control traffic flowing at cutover.
    // AWS also accepts older Redis sources; this native path cannot yet pause
    // their writes without blocking the offset barrier and recovery commands.
    if engine == "redis" && version < vec![6, 2, 0] {
        return Err(Error::unsupported(
            "Local serverless migration requires Redis 6.2 or newer for write-only cutover pausing",
        ));
    }
    let topology = source_command(endpoint, &["CLUSTER", "NODES"]).await?;
    let topology = String::from_utf8(topology).map_err(runtime_error)?;
    let nodes = topology
        .lines()
        .map(|line| line.split_whitespace().collect::<Vec<_>>())
        .collect::<Vec<_>>();
    let primary = nodes.iter().find(|fields| {
        fields
            .get(2)
            .is_some_and(|flags| flags.split(',').any(|flag| flag == "myself"))
    });
    let valid = primary.is_some_and(|primary| {
        primary.len() == 9
            && primary[8] == "0-16383"
            && primary[3] == "-"
            && primary[2].split(',').any(|flag| flag == "master")
            && nodes.iter().all(|node| {
                node.len() >= 8
                    && node[7] == "connected"
                    && !node[2]
                        .split(',')
                        .any(|flag| matches!(flag, "fail" | "fail?" | "handshake" | "noaddr"))
                    && (node[0] == primary[0]
                        || (node.len() == 8
                            && node[3] == primary[0]
                            && node[2].split(',').any(|flag| flag == "slave")
                            && !node[2].split(',').any(|flag| flag == "master")))
            })
    });
    if !valid {
        return Err(Error::unsupported(
            "Migration requires the healthy self-managed cluster primary covering slots 0-16383; any other nodes must be connected replicas of that primary, without resharding",
        ));
    }
    let status = info(&source_command(endpoint, &["CLUSTER", "INFO"]).await?);
    if status.get("cluster_state").map(String::as_str) != Some("ok") {
        return Err(invalid("Source cluster is not healthy"));
    }
    Ok(primary.expect("validated primary")[0].into())
}

pub(super) struct Proxy {
    address: SocketAddr,
    task: JoinHandle<()>,
}
impl Drop for Proxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}
async fn proxy(caches: &Caches, group: &Value, primary: &Value) -> Result<SocketAddr, Error> {
    let key = required(group, "ARN")?;
    let mut proxies = caches.migration_proxies.lock().await;
    if let Some(proxy) = proxies.get(key) {
        return Ok(proxy.address);
    }
    let source = address(&group["Local"][JOURNAL]["Source"])?;
    let frontend = super::client::Tls::load(caches, primary)?;
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .map_err(runtime_error)?;
    let address = listener.local_addr().map_err(runtime_error)?;
    let task = tokio::spawn(async move {
        let mut clients = JoinSet::new();
        loop {
            tokio::select! {
                _=clients.join_next(),if !clients.is_empty()=>{},
                accepted=listener.accept()=>{
                    let Ok((client,_))=accepted else{break};let frontend=frontend.clone();
                    clients.spawn(async move {if let Ok(Ok(upstream))=tokio::time::timeout(Duration::from_secs(3),TcpStream::connect(source)).await {
                        let _=client.set_nodelay(true);let _=upstream.set_nodelay(true);let _=frontend.serve_plain(client,upstream).await;
                    }});
                }
            }
        }
    });
    proxies.insert(key.into(), Proxy { address, task });
    Ok(address)
}
pub(super) async fn route(
    caches: &Caches,
    group: &Value,
    primary: &Value,
) -> Result<Option<Vec<SocketAddr>>, Error> {
    if !active(group) {
        return Ok(None);
    }
    if matches!(
        text(&group["Local"][JOURNAL], "Phase"),
        Some("cutting-over" | "restoring")
    ) {
        return Ok(Some(vec![]));
    }
    Ok(Some(vec![proxy(caches, group, primary).await?]))
}

async fn staging(
    store: &Store,
    caches: &Caches,
    live: &mut HashMap<String, Child>,
    group: &mut Value,
) -> Result<Value, Error> {
    let mut node = group["Local"][JOURNAL]["Staging"].clone();
    if caches.start(store, live, &node).await? {
        node["Local"]["Initialized"] = json!(true);
        group["Local"][JOURNAL]["Staging"] = node.clone();
        persist(store, group)?;
    }
    let phase = text(&group["Local"][JOURNAL], "Phase").unwrap_or("");
    if phase == "syncing" {
        let source = &group["Local"][JOURNAL]["Source"];
        let observed = super::replication::info(caches, &node).await?;
        if observed.get("role").map(String::as_str) != Some("slave") {
            command(
                caches,
                &node,
                &[
                    "REPLICAOF".into(),
                    required(source, "Address")?.into(),
                    source["Port"].to_string(),
                ],
            )
            .await?;
        }
    } else if phase == "ready-to-sync"
        && super::replication::info(caches, &node)
            .await?
            .get("role")
            .map(String::as_str)
            == Some("slave")
    {
        command(
            caches,
            &node,
            &["REPLICAOF".into(), "NO".into(), "ONE".into()],
        )
        .await?;
    }
    Ok(node)
}
async fn barrier(caches: &Caches, group: &Value, node: &Value) -> Result<(), Error> {
    let source = &group["Local"][JOURNAL]["Source"];
    let offset = info(&source_command(source, &["INFO", "replication"]).await?)
        .get("master_repl_offset")
        .and_then(|s| s.parse::<u64>().ok())
        .ok_or_else(|| runtime_error("Missing source replication offset"))?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let observed = super::replication::info(caches, node).await?;
        if super::replication::synced(&observed)
            && observed
                .get("slave_repl_offset")
                .and_then(|v| v.parse::<u64>().ok())
                .is_some_and(|v| v >= offset)
            && super::replication::persisted(caches, node).await?
        {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(Error::new(
                "MigrationHealthFault",
                "Native migration replica has not caught up",
            ));
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn unpause(group: &Value) {
    let journal = &group["Local"][JOURNAL];
    if source_command(&journal["Source"], &["CLUSTER", "MYID"])
        .await
        .ok()
        .is_some_and(|id| Some(id.as_slice()) == text(journal, "SourceIdentity").map(str::as_bytes))
    {
        let _ = source_command(&journal["Source"], &["CLIENT", "UNPAUSE"]).await;
    }
}
pub(super) async fn advance(
    store: &Store,
    caches: &Caches,
    live: &mut HashMap<String, Child>,
    group: &mut Value,
) -> Result<(), Error> {
    if group["Local"][JOURNAL].get("HealthError").is_some() {
        return Ok(());
    }
    if let Err(error) = advance_inner(store, caches, live, group).await {
        unpause(group).await;
        group["Local"][JOURNAL]["HealthError"] = json!(error.message);
        persist(store, group)?;
        event(
            store,
            group,
            &format!(
                "Migration error for serverless cache {}. {}",
                required(&group["Local"], "Serverless")?,
                error.message
            ),
        )?;
    }
    Ok(())
}
async fn advance_inner(
    store: &Store,
    caches: &Caches,
    live: &mut HashMap<String, Child>,
    group: &mut Value,
) -> Result<(), Error> {
    if !active(group) || group["Local"][JOURNAL]["Phase"] == "restoring" {
        return Ok(());
    }
    let node = staging(store, caches, live, group).await?;
    if group["Local"][JOURNAL]["Phase"] == "syncing"
        && validate_source(&group["Local"][JOURNAL]["Source"], group).await?
            != required(&group["Local"][JOURNAL], "SourceIdentity")?
    {
        return Err(Error::new(
            "MigrationHealthFault",
            "Source cluster identity changed",
        ));
    }
    if group["Local"][JOURNAL]["Phase"] == "syncing"
        && group["Local"][JOURNAL]["AutoCutover"] == true
        && super::replication::synced(&super::replication::info(caches, &node).await?)
        && super::replication::persisted(caches, &node).await?
    {
        group["Local"][JOURNAL]["Phase"] = json!("cutting-over");
        persist(store, group)?;
        event(
            store,
            group,
            &format!(
                "Cutover initiated for serverless cache {}. Waiting for a suitable window to finalize the migration.",
                required(&group["Local"], "Serverless")?
            ),
        )?;
    }
    if group["Local"][JOURNAL]["Phase"] != "cutting-over" {
        return Ok(());
    }
    caches
        .migration_proxies
        .lock()
        .await
        .remove(required(group, "ARN")?);
    if let Some(endpoints) = caches.endpoints.lock().await.get(required(group, "ARN")?) {
        endpoints.close_connections();
    }
    if group["Local"][JOURNAL]["Captured"] != true {
        if group["Local"][JOURNAL]["Force"] != true {
            let source = &group["Local"][JOURNAL]["Source"];
            if validate_source(source, group).await?
                != required(&group["Local"][JOURNAL], "SourceIdentity")?
            {
                return Err(Error::new(
                    "MigrationHealthFault",
                    "Source cluster identity changed",
                ));
            }
            if group["Local"][JOURNAL]["BarrierPassed"] != true {
                source_command(source, &["CLIENT", "PAUSE", "30000", "WRITE"]).await?;
                let outcome = barrier(caches, group, &node).await;
                if outcome.is_err() {
                    unpause(group).await;
                }
                outcome?;
                group["Local"][JOURNAL]["BarrierPassed"] = json!(true);
                persist(store, group)?;
            }
        }
        let capture = async {
            command(
                caches,
                &node,
                &["REPLICAOF".into(), "NO".into(), "ONE".into()],
            )
            .await?;
            command(caches, &node, &["SAVE".into()]).await?;
            group["Local"][JOURNAL]["Captured"] = json!(true);
            persist(store, group)
        }
        .await;
        if group["Local"][JOURNAL]["BarrierPassed"] == true {
            unpause(group).await;
        }
        capture?;
    }
    let ctx = context(group)?;
    let mut retired = vec![];
    let mut replacements = vec![];
    for name in super::replication::cluster_names(group)? {
        let old = load(&*store.lock()?, &ctx, "cluster", &name)?;
        let id = required(&old["Local"], "Id")?;
        caches.transports.lock().await.remove(id);
        if let Some(mut child) = live.remove(id) {
            stop_child(&mut child).await;
        }
        wait_previous(&caches.directory(&old)?).await?;
        let mut replacement = old.clone();
        let local = replacement["Local"].as_object_mut().unwrap();
        local.insert("Id".into(), json!(uuid::Uuid::new_v4().to_string()));
        local.remove("Initialized");
        local.remove("ClusterNodeId");
        for key in [
            "RestoreSnapshotId",
            "RestoreSnapshotFile",
            "RestoreSnapshotEncrypted",
        ] {
            local.remove(key);
        }
        // Only the writer loads the RDB: replicas must join empty, otherwise
        // native cluster startup assigns the restored key slots to both nodes.
        if old["CacheClusterId"] == group["Local"]["Primary"] {
            local.insert("RestoreSnapshotId".into(), node["Local"]["Id"].clone());
            local.insert("RestoreSnapshotFile".into(), json!("dump.rdb"));
            local.insert(
                "RestoreSnapshotEncrypted".into(),
                node["AtRestEncryptionEnabled"].clone(),
            );
        }
        replacement["CacheClusterStatus"] = json!("creating");
        retired.push(old);
        replacements.push(replacement);
    }
    group["Local"][JOURNAL]["Retired"] = json!(retired);
    group["Local"][JOURNAL]["Phase"] = json!("restoring");
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    for node in replacements {
        save(
            &tx,
            &ctx,
            "cluster",
            required(&node, "CacheClusterId")?,
            &node,
        )?;
    }
    save(
        &tx,
        &ctx,
        "replicationgroup",
        required(group, "ReplicationGroupId")?,
        group,
    )?;
    tx.commit()?;
    Ok(())
}
pub(super) async fn finish(
    store: &Store,
    caches: &Caches,
    live: &mut HashMap<String, Child>,
    group: &mut Value,
    ready: bool,
) -> Result<(), Error> {
    if !ready || group["Local"][JOURNAL]["Phase"] != "restoring" {
        return Ok(());
    }
    let journal = group["Local"][JOURNAL].clone();
    let mut retired = journal["Retired"].as_array().cloned().unwrap_or_default();
    retired.push(journal["Staging"].clone());
    for node in retired {
        let id = required(&node["Local"], "Id")?;
        if let Some(mut child) = live.remove(id) {
            stop_child(&mut child).await;
        }
        let directory = caches.directory(&node)?;
        wait_previous(&directory).await?;
        match std::fs::remove_dir_all(directory) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(runtime_error(e)),
        }
    }
    group["Local"].as_object_mut().unwrap().remove(JOURNAL);
    persist(store, group)?;
    let ctx = context(group)?;
    let primary = load(
        &*store.lock()?,
        &ctx,
        "cluster",
        required(&group["Local"], "Primary")?,
    )?;
    let writer = super::endpoints::address(&primary["CacheNodes"][0]["Endpoint"])?;
    let mut readers = vec![];
    for name in super::replication::cluster_names(group)? {
        if primary["CacheClusterId"] != name {
            let node = load(&*store.lock()?, &ctx, "cluster", &name)?;
            readers.push(super::endpoints::address(
                &node["CacheNodes"][0]["Endpoint"],
            )?);
        }
    }
    if let Some(endpoints) = caches.endpoints.lock().await.get(required(group, "ARN")?) {
        endpoints.update(vec![writer], readers);
    }
    event(
        store,
        group,
        &format!(
            "Successfully completed the migration for serverless cache {}{}.",
            required(&group["Local"], "Serverless")?,
            if journal["Force"] == true {
                " with Force"
            } else {
                ""
            }
        ),
    )?;
    Ok(())
}
pub(super) async fn dispatch(
    store: &Store,
    caches: &Caches,
    live: &mut HashMap<String, Child>,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if input.get("ReplicationGroupId").is_some() {
        return Err(Error::new(
            "InvalidParameterCombination",
            "Specify only ServerlessCacheName",
        ));
    }
    let name = required(input, "ServerlessCacheName")?.to_lowercase();
    let doc = load(&*store.lock()?, ctx, "serverlesscache", &name)?;
    let mut group = load(
        &*store.lock()?,
        ctx,
        "replicationgroup",
        required(&doc["Local"], "Group")?,
    )?;
    if action == "PrepareMigration" {
        if active(&group) {
            return Err(Error::new(
                "ServerlessCacheAlreadyUnderMigrationFault",
                "Cache is already under migration",
            ));
        }
        if group["Status"] != "available" {
            return Err(state("Cache must be available"));
        }
        if group["Engine"] != "valkey" {
            return Err(invalid("Serverless migration target must run Valkey"));
        }
        for key in input.as_object().unwrap().keys() {
            if !matches!(
                key.as_str(),
                "Action"
                    | "Version"
                    | "ServerlessCacheName"
                    | "SourceTlsConfiguration.SourceTlsMode"
            ) && !key.starts_with("CustomerNodeEndpointList.")
            {
                return Err(Error::unsupported(&format!("PrepareMigration {key}")));
            }
        }
        if text(input, "SourceTlsConfiguration.SourceTlsMode").is_some_and(|v| v != "none") {
            return Err(Error::unsupported("Source TLS during serverless migration"));
        }
        if doc["UserGroupId"].is_string() {
            return Err(Error::unsupported(
                "Target RBAC during serverless migration",
            ));
        }
        let entries = members(input, "CustomerNodeEndpointList")?;
        if entries.len() != 1 {
            return Err(invalid(
                "Specify exactly one CustomerNodeEndpointList entry",
            ));
        }
        let mut source = entries.into_values().next().unwrap();
        source["Port"] = json!(
            required(&source, "Port")?
                .parse::<u16>()
                .map_err(|_| invalid("Invalid source port"))?
        );
        let addr = address(&source)?;
        for managed in list(&*store.lock()?, ctx, "cluster")? {
            if super::endpoints::address(&managed["CacheNodes"][0]["Endpoint"])? == addr {
                return Err(invalid(
                    "ElastiCache managed caches are not supported migration sources",
                ));
            }
        }
        for managed in list(&*store.lock()?, ctx, "replicationgroup")? {
            for shard in managed["NodeGroups"].as_array().into_iter().flatten() {
                if super::endpoints::address(&shard["PrimaryEndpoint"])? == addr {
                    return Err(invalid(
                        "ElastiCache managed caches are not supported migration sources",
                    ));
                }
            }
        }
        let identity = validate_source(&source, &group).await?;
        let mut staging = load(
            &*store.lock()?,
            ctx,
            "cluster",
            required(&group["Local"], "Primary")?,
        )?;
        if command(caches, &staging, &["DBSIZE".into()]).await? != b"0" {
            return Err(invalid(
                "The serverless cache must have no keys before migration can begin",
            ));
        }
        let clients = command(caches, &staging, &["CLIENT".into(), "LIST".into()]).await?;
        if String::from_utf8_lossy(&clients).lines().any(|line| {
            line.split_whitespace().any(|v| {
                v.strip_prefix("sub=")
                    .or_else(|| v.strip_prefix("psub="))
                    .or_else(|| v.strip_prefix("ssub="))
                    .is_some_and(|v| v != "0")
            })
        }) {
            return Err(invalid("Target must have no active Pub/Sub subscriptions"));
        }
        staging
            .as_object_mut()
            .unwrap()
            .remove("ReplicationGroupId");
        staging["TransitEncryptionEnabled"] = json!(false);
        let maximum = staging["Local"].get("MaxMemory").cloned();
        staging["Local"] = json!({"Id":uuid::Uuid::new_v4().to_string()});
        if let Some(maximum) = maximum {
            staging["Local"]["MaxMemory"] = maximum;
        }
        let socket = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .map_err(runtime_error)?;
        staging["CacheNodes"][0]["Endpoint"] = json!({"Address":"127.0.0.1","Port":socket.local_addr().map_err(runtime_error)?.port()});
        group["Local"][JOURNAL] = json!({"Source":source,"SourceIdentity":identity,"Staging":staging,"Phase":"ready-to-sync","AutoCutover":false});
        group["Status"] = json!("migrating");
        persist(store, &group)?;
        event(
            store,
            &group,
            &format!("Successfully prepared serverless cache {name} for migration."),
        )?;
    } else {
        if !active(&group) {
            return Err(Error::new(
                "ServerlessCacheNotUnderMigrationFault",
                "Cache is not under migration",
            ));
        }
        let phase = required(&group["Local"][JOURNAL], "Phase")?.to_owned();
        match action {
            "StartMigration" => {
                if phase != "ready-to-sync" {
                    return Err(state("Migration must be ready-to-sync"));
                }
                if group["Local"][JOURNAL].get("HealthError").is_some() {
                    return Err(Error::new(
                        "MigrationHealthFault",
                        "Migration reported a permanent error; force complete to end it",
                    ));
                }
                let source = &group["Local"][JOURNAL]["Source"];
                if validate_source(source, &group).await?
                    != required(&group["Local"][JOURNAL], "SourceIdentity")?
                {
                    return Err(Error::new(
                        "MigrationHealthFault",
                        "Source cluster identity changed",
                    ));
                }
                let node = staging(store, caches, live, &mut group).await?;
                let clear = boolean(input, "ClearTargetCacheData", false)?;
                if (group["Local"][JOURNAL]["Stopped"] == true
                    || command(caches, &node, &["DBSIZE".into()]).await? != b"0")
                    && !clear
                {
                    return Err(invalid(
                        "Set ClearTargetCacheData to restart sync when the target contains data",
                    ));
                }
                let automatic = boolean(input, "AutoCutover", false)?;
                group["Local"][JOURNAL]["AutoCutover"] = json!(automatic);
                group["Local"][JOURNAL]["Phase"] = json!("syncing");
                persist(store, &group)?;
                if clear {
                    command(caches, &node, &["FLUSHALL".into()]).await?;
                }
                staging(store, caches, live, &mut group).await?;
                event(
                    store,
                    &group,
                    &format!("Successfully started data sync for serverless cache {name}."),
                )?;
            }
            "StopMigration" => {
                if phase != "syncing" {
                    return Err(state("Migration must be syncing"));
                }
                group["Local"][JOURNAL]["Stopped"] = json!(true);
                group["Local"][JOURNAL]["Phase"] = json!("ready-to-sync");
                group["Local"][JOURNAL]["AutoCutover"] = json!(false);
                persist(store, &group)?;
                staging(store, caches, live, &mut group).await?;
                event(
                    store,
                    &group,
                    &format!("Successfully stopped data sync for serverless cache {name}."),
                )?;
            }
            "CompleteMigration" => {
                let force = boolean(input, "Force", false)?;
                if !matches!(phase.as_str(), "syncing" | "ready-to-sync")
                    && !(phase == "cutting-over" && force)
                {
                    return Err(state("Cutover has already begun"));
                }
                if !force && (phase != "syncing" || group["Local"][JOURNAL]["AutoCutover"] == true)
                {
                    return Err(invalid(
                        "Force is required before sync or while automatic cutover is enabled",
                    ));
                }
                if !force && group["Local"][JOURNAL].get("HealthError").is_some() {
                    return Err(Error::new(
                        "MigrationHealthFault",
                        "Migration reported a permanent error; force complete to end it",
                    ));
                }
                if force {
                    group["Local"][JOURNAL]
                        .as_object_mut()
                        .unwrap()
                        .remove("HealthError");
                }
                if !force {
                    let node = staging(store, caches, live, &mut group).await?;
                    barrier(caches, &group, &node).await?;
                }
                group["Local"][JOURNAL]["Force"] = json!(force);
                group["Local"][JOURNAL]["Phase"] = json!("cutting-over");
                persist(store, &group)?;
                event(
                    store,
                    &group,
                    &format!(
                        "Cutover initiated for serverless cache {name}. Waiting for a suitable window to finalize the migration."
                    ),
                )?;
            }
            _ => return Err(Error::unsupported(action)),
        }
    }
    super::replication::reconcile(store, caches, live).await?;
    Ok(json!({"ServerlessCache":super::serverless::project(&*store.lock()?,ctx,doc)?}))
}
