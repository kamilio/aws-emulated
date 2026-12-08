//! Redis's native TLS and plaintext listeners behind one stable client port.
use super::{runtime::*, *};
use std::{collections::HashMap, net::SocketAddr, time::Duration};
use tokio::{
    net::{TcpListener, TcpStream},
    process::Child,
    sync::watch,
    task::{JoinHandle, JoinSet},
};

pub(super) struct Listener {
    plaintext: watch::Sender<bool>,
    auth_alias: watch::Sender<bool>,
    task: JoinHandle<()>,
}
impl Drop for Listener {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub(super) fn prepare(doc: &mut Value) -> Result<(), Error> {
    if doc["Local"].get("Transport").is_some() {
        return Ok(());
    }
    let endpoint = super::endpoints::address(&doc["CacheNodes"][0]["Endpoint"])?;
    let mut reserved = vec![];
    while reserved.len() < 2 {
        let socket = std::net::TcpListener::bind((endpoint.ip(), 0)).map_err(runtime_error)?;
        if socket.local_addr().map_err(runtime_error)?.port() != endpoint.port() {
            reserved.push(socket);
        }
    }
    doc["Local"]["Transport"] = json!({"PlainPort":reserved[0].local_addr().map_err(runtime_error)?.port(),"TlsPort":reserved[1].local_addr().map_err(runtime_error)?.port()});
    Ok(())
}

pub(super) fn ports(doc: &Value) -> Result<(u16, u16), Error> {
    let endpoint = super::endpoints::address(&doc["CacheNodes"][0]["Endpoint"])?;
    if doc["TransitEncryptionEnabled"] != true {
        return Ok((endpoint.port(), 0));
    }
    let Some(transport) = doc["Local"].get("Transport") else {
        return Ok((0, endpoint.port()));
    };
    let port = |key: &str| {
        transport[key]
            .as_u64()
            .and_then(|v| u16::try_from(v).ok())
            .filter(|v| *v > 0 && *v != endpoint.port())
            .ok_or_else(|| Error::internal("Invalid saved Redis transport port"))
    };
    let tls = port("TlsPort")?;
    let plain = port("PlainPort")?;
    if plain == tls {
        return Err(Error::internal("Redis transport ports must be distinct"));
    }
    Ok((
        if doc["TransitEncryptionMode"] == "preferred" {
            plain
        } else {
            0
        },
        tls,
    ))
}

pub(super) async fn bind(caches: &Caches, doc: &Value) -> Result<(), Error> {
    if doc["Local"].get("Transport").is_none() {
        return Ok(());
    }
    let id = required(&doc["Local"], "Id")?;
    super::serverless::rate(caches, doc)?;
    let preferred = doc["TransitEncryptionMode"] == "preferred";
    let alias = super::client::aliases_default(doc);
    let mut listeners = caches.transports.lock().await;
    if let Some(listener) = listeners.get(id) {
        if *listener.plaintext.borrow() != preferred {
            listener.plaintext.send_replace(preferred);
        }
        if *listener.auth_alias.borrow() != alias {
            listener.auth_alias.send_replace(alias);
        }
        return Ok(());
    }
    let endpoint = super::endpoints::address(&doc["CacheNodes"][0]["Endpoint"])?;
    let (_, tls_port) = ports(doc)?;
    let plain_port = doc["Local"]["Transport"]["PlainPort"]
        .as_u64()
        .expect("validated port") as u16;
    let tls = SocketAddr::new(endpoint.ip(), tls_port);
    let plain = SocketAddr::new(endpoint.ip(), plain_port);
    let frontend = super::client::Tls::load(caches, doc)?;
    let (auth_alias, access) = watch::channel(alias);
    let socket = TcpListener::bind(endpoint).await.map_err(runtime_error)?;
    let (plaintext, selected) = watch::channel(preferred);
    let task = tokio::spawn(async move {
        let mut connections = JoinSet::new();
        loop {
            tokio::select! {
                _ = connections.join_next(), if !connections.is_empty() => {},
                accepted = socket.accept() => {
                    let Ok((mut client, _)) = accepted else { break };
                    if client.set_nodelay(true).is_err() { continue; }
                    let mut selected = selected.clone();
                    let frontend = frontend.clone();
                    let access = access.clone();
                    connections.spawn(async move {
                        let mut first = [0u8];
                        if !matches!(client.peek(&mut first).await, Ok(1)) {
                            return;
                        }
                        let encrypted = first[0] == 0x16;
                        if !encrypted && !*selected.borrow() {
                            return;
                        }
                        let target = if encrypted { tls } else { plain };
                        let Ok(Ok(mut upstream)) = tokio::time::timeout(
                            Duration::from_secs(2), TcpStream::connect(target)
                        ).await else { return };
                        if upstream.set_nodelay(true).is_err() { return; }
                        if encrypted {
                            let _ = frontend.serve(client, upstream, access).await;
                        } else {
                            tokio::select! {
                                _ = tokio::io::copy_bidirectional(&mut client, &mut upstream) => {},
                                _ = async {
                                    while *selected.borrow_and_update() {
                                        if selected.changed().await.is_err() { break; }
                                    }
                                } => {}
                            }
                        }
                    });
                }
            }
        }
    });
    listeners.insert(
        id.into(),
        Listener {
            plaintext,
            auth_alias,
            task,
        },
    );
    Ok(())
}

pub(super) fn modify(
    group: &mut Value,
    clusters: &mut [Value],
    input: &Value,
) -> Result<(), Error> {
    if input.get("TransitEncryptionEnabled").is_none()
        && input.get("TransitEncryptionMode").is_none()
    {
        return Ok(());
    }
    let before = group["TransitEncryptionEnabled"] == true;
    let enabled = boolean(input, "TransitEncryptionEnabled", before)?;
    let mode = text(input, "TransitEncryptionMode")
        .unwrap_or_else(|| text(group, "TransitEncryptionMode").unwrap_or("required"));
    if !matches!(mode, "preferred" | "required") {
        return Err(invalid(
            "TransitEncryptionMode must be preferred or required",
        ));
    }
    let combination = |message| Error::new("InvalidParameterCombination", message);
    if before && !enabled {
        return Err(combination("Transit encryption cannot be disabled"));
    }
    if !enabled && input.get("TransitEncryptionMode").is_some() {
        return Err(combination(
            "TransitEncryptionMode requires enabled transit encryption",
        ));
    }
    if !before && enabled && input["TransitEncryptionMode"] != "preferred" {
        return Err(combination(
            "Enabling TLS requires TransitEncryptionMode=preferred in the same request",
        ));
    }
    if (group["AuthTokenEnabled"] == true
        || group["UserGroupIds"]
            .as_array()
            .is_some_and(|v| !v.is_empty()))
        && mode != "required"
    {
        return Err(invalid("AuthToken requires TransitEncryptionMode=required"));
    }
    if !enabled || (before && group["TransitEncryptionMode"] == mode) {
        return Ok(());
    }
    let mode = mode.to_owned();
    for doc in clusters {
        prepare(doc)?;
        if !before {
            doc["Local"]["LegacyPlaintext"] = json!(true);
            if group["ClusterEnabled"] == true {
                // Changing tls-cluster leaves existing gossip sockets plaintext.
                // Reuse durable native restart to encrypt every cluster link.
                doc["Local"]["RestartRequired"] = json!(true);
            }
        }
        doc["TransitEncryptionEnabled"] = json!(true);
        doc["TransitEncryptionMode"] = json!(mode);
    }
    group["TransitEncryptionEnabled"] = json!(true);
    group["TransitEncryptionMode"] = json!(mode);
    group["Local"]["TransportUpdating"] = json!(true);
    group["Status"] = json!("modifying");
    group["NodeGroups"][0]["Status"] = json!("modifying");
    Ok(())
}

pub(super) async fn reconcile(
    store: &Store,
    caches: &Caches,
    live: &mut HashMap<String, Child>,
    group: &mut Value,
) -> Result<(), Error> {
    if group["Local"]["TransportUpdating"] != true {
        return Ok(());
    }
    let ctx = context(group)?;
    let mut docs = super::replication::cluster_names(group)?
        .into_iter()
        .map(|name| load(&*store.lock()?, &ctx, "cluster", &name))
        .collect::<Result<Vec<_>, _>>()?;
    for doc in &mut docs {
        if caches.start(store, live, doc).await? {
            available(doc);
            save_cluster(store, doc)?;
        }
        let mut args = vec![
            "CONFIG".into(),
            "SET".into(),
            "port".into(),
            ports(doc)?.0.to_string(),
        ];
        for (key, value) in caches.tls_settings(store, doc).await? {
            args.extend([key, value]);
        }
        for (key, value) in super::cluster::transport_settings(doc) {
            args.extend([key.into(), value]);
        }
        command(caches, doc, &args).await?;
        bind(caches, doc).await?;
        if doc["TransitEncryptionMode"] == "required" {
            let endpoint = super::endpoints::address(&doc["CacheNodes"][0]["Endpoint"])?;
            let mut closed = vec![
                doc["Local"]["Transport"]["PlainPort"]
                    .as_u64()
                    .expect("port") as u16,
            ];
            if doc["Local"]["LegacyPlaintext"] == true || doc["Local"]["LegacyTls"] == true {
                closed.push(endpoint.port());
            }
            for port in closed {
                command(
                    caches,
                    doc,
                    &[
                        "CLIENT".into(),
                        "KILL".into(),
                        "LADDR".into(),
                        SocketAddr::new(endpoint.ip(), port).to_string(),
                        "SKIPME".into(),
                        "yes".into(),
                    ],
                )
                .await?;
            }
            doc["Local"]
                .as_object_mut()
                .expect("local state")
                .remove("LegacyPlaintext");
            doc["Local"]
                .as_object_mut()
                .expect("local state")
                .remove("LegacyTls");
        }
    }
    for primary in docs.iter().filter(|doc| super::cluster::is_primary(group, doc)
        && doc["Local"]["LegacyPlaintext"] == true) {
        // Changing tls-replication only affects new replication connections.
        // Reconnect old plaintext links after every node can serve native TLS.
        let endpoint = super::endpoints::address(&primary["CacheNodes"][0]["Endpoint"])?;
        let encrypted = format!(
            "laddr={}",
            SocketAddr::new(endpoint.ip(), ports(primary)?.1)
        );
        let clients = command(
            caches,
            primary,
            &[
                "CLIENT".into(),
                "LIST".into(),
                "TYPE".into(),
                "replica".into(),
            ],
        )
        .await?;
        for line in String::from_utf8_lossy(&clients).lines() {
            if !line.split_whitespace().any(|field| field == encrypted) {
                let id = line
                    .split_whitespace()
                    .find_map(|field| field.strip_prefix("id="))
                    .ok_or_else(|| runtime_error("Redis replica connection has no ID"))?;
                command(
                    caches,
                    primary,
                    &["CLIENT".into(), "KILL".into(), "ID".into(), id.into()],
                )
                .await?;
            }
        }
    }
    // Keep established reader connections while the native replication links
    // reconnect. A slow synchronization remains pending and retries without
    // repeatedly disconnecting already encrypted replication links.
    for doc in &docs {
        if !super::cluster::is_primary(group, doc) {
            super::replication::wait_synced(caches, doc).await?;
        }
    }
    if group["ClusterEnabled"] == true {
        let mut expected = json!({});
        for doc in &docs {
            expected[required(&doc["Local"], "ClusterNodeId")?] = doc["CacheNodes"][0]["Endpoint"]["Port"].clone();
        }
        // Native gossip propagates the two advertised client ports asynchronously.
        // Inspect both ports without relying on the caller's TLS/plaintext view.
        let check = r#"
            local expected = cjson.decode(ARGV[1])
            local seen = 0
            for _, shard in ipairs(redis.call('CLUSTER', 'SHARDS')) do
                for i = 1, #shard, 2 do
                    if shard[i] == 'nodes' then
                        for _, node in ipairs(shard[i + 1]) do
                            local fields = {}
                            for j = 1, #node, 2 do fields[node[j]] = node[j + 1] end
                            local port = expected[fields.id]
                            if not port or fields['tls-port'] ~= port
                                or (ARGV[2] == 'preferred' and fields.port ~= port) then return 0 end
                            seen = seen + 1
                        end
                    end
                end
            end
            return seen == tonumber(ARGV[3]) and 1 or 0
        "#;
        let args = vec!["EVAL_RO".into(), check.into(), "0".into(), expected.to_string(),
            required(group, "TransitEncryptionMode")?.into(), docs.len().to_string()];
        for doc in &docs {
            if command(caches, doc, &args).await? != b"1" {
                return Err(runtime_error("Cluster TLS migration is waiting for advertised ports to converge"));
            }
        }
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    for doc in docs {
        save(
            &tx,
            &ctx,
            "cluster",
            required(&doc, "CacheClusterId")?,
            &doc,
        )?;
    }
    group["Local"]
        .as_object_mut()
        .expect("local state")
        .remove("TransportUpdating");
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
