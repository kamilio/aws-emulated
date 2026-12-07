//! Route native host resource sockets into an awsvpc task's network namespace.
use super::*;
use std::{
    collections::BTreeMap,
    net::{Ipv4Addr, SocketAddr},
};
use tokio::net::{TcpListener as AsyncListener, TcpStream};

struct Relay {
    port: u16,
    task: JoinHandle<()>,
}
impl Drop for Relay {
    fn drop(&mut self) {
        self.task.abort();
    }
}
#[derive(Default)]
pub(super) struct Routes {
    relays: BTreeMap<SocketAddr, Relay>,
    namespaces: BTreeMap<String, (String, BTreeMap<SocketAddr, u16>)>,
}

impl Routes {
    pub(super) fn release(&mut self, task: &str) {
        self.namespaces.remove(task);
        self.prune();
    }
    fn prune(&mut self) {
        let used = self
            .namespaces
            .values()
            .flat_map(|(_, routes)| routes.values().copied())
            .collect::<BTreeSet<_>>();
        self.relays.retain(|_, relay| used.contains(&relay.port));
    }
}

fn documents(
    db: &Connection,
    table: &str,
    account: &str,
    region: &str,
) -> Result<Vec<(String, String, Value)>, Error> {
    let exists: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name=?1)",
        [table],
        |r| r.get(0),
    )?;
    if !exists {
        return Ok(vec![]);
    }
    // Table names come only from the three constants below.
    let id = if table == "elbv2_resources" {
        "arn"
    } else {
        "name"
    };
    let mut query = db.prepare(&format!(
        "SELECT kind,{id},document FROM {table} WHERE account=?1 AND region=?2"
    ))?;
    let rows = query
        .query_map(params![account, region], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(|(kind, id, raw)| Ok((kind, id, serde_json::from_str(&raw)?)))
        .collect()
}
fn address(host: &str, port: u64) -> Option<SocketAddr> {
    let ip = host
        .parse::<Ipv4Addr>()
        .ok()
        .filter(Ipv4Addr::is_loopback)?;
    let port = u16::try_from(port).ok().filter(|p| *p != 0)?;
    Some(SocketAddr::from((ip, port)))
}
fn endpoints(value: &Value, addresses: &mut BTreeSet<SocketAddr>) {
    if let (Some(host), Some(port)) = (value["Address"].as_str(), value["Port"].as_u64()) {
        addresses.extend(address(host, port));
    }
    match value {
        Value::Object(fields) => {
            for (key, value) in fields {
                if key != "Local" {
                    endpoints(value, addresses);
                }
            }
        }
        Value::Array(values) => {
            for value in values {
                endpoints(value, addresses);
            }
        }
        _ => {}
    }
}
fn destinations(store: &Store, network: &Value) -> Result<BTreeSet<SocketAddr>, Error> {
    let account = required(network, "account")?;
    let region = required(network, "region")?;
    let vpc = required(network, "vpc")?;
    let db = store.lock()?;
    let mut addresses = BTreeSet::new();
    for (kind, _, document) in documents(&db, "rds_resources", account, region)? {
        if kind == "db" && document["DBSubnetGroup"]["VpcId"] == vpc {
            endpoints(&document["Endpoint"], &mut addresses);
        }
    }
    let caches = documents(&db, "elasticache_resources", account, region)?;
    let subnets = caches
        .iter()
        .filter(|(kind, _, doc)| kind == "subnetgroup" && doc["VpcId"] == vpc)
        .map(|(_, name, _)| name.as_str())
        .collect::<BTreeSet<_>>();
    let clusters = caches
        .iter()
        .filter(|(kind, _, doc)| {
            kind == "cluster"
                && doc["CacheSubnetGroupName"]
                    .as_str()
                    .is_some_and(|name| subnets.contains(name))
        })
        .map(|(_, name, _)| name.as_str())
        .collect::<BTreeSet<_>>();
    for (kind, name, doc) in &caches {
        if kind == "cluster" && clusters.contains(name.as_str())
            || kind == "replicationgroup"
                && doc["Local"]["Primary"]
                    .as_str()
                    .is_some_and(|name| clusters.contains(name))
        {
            endpoints(doc, &mut addresses);
        }
    }
    let balancers = documents(&db, "elbv2_resources", account, region)?;
    for (kind, _, listener) in &balancers {
        if kind != "listener" {
            continue;
        }
        let Some((_, _, lb)) = balancers.iter().find(|(kind, arn, doc)| {
            kind == "loadbalancer" && listener["LoadBalancerArn"] == *arn && doc["VpcId"] == vpc
        }) else {
            continue;
        };
        if let (Some(host), Some(port)) = (lb["DNSName"].as_str(), listener["Port"].as_u64()) {
            addresses.extend(address(host, port));
        }
    }
    Ok(addresses)
}

impl Native {
    pub(in crate::ecs) async fn resource_routes(
        &self,
        store: &Store,
        task: &str,
        internal: &Value,
        namespace: &str,
    ) -> Result<(), Error> {
        if !namespace.starts_with('/')
            || !namespace
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"/._-".contains(&b))
        {
            return Err(Error::internal("Invalid native task network namespace"));
        }
        let mut addresses = destinations(store, &internal["network"])?
            .into_iter()
            .map(|address| (address, address))
            .collect::<BTreeMap<_, _>>();
        let api = url::Url::parse(required(internal, "endpoint")?)
            .map_err(|_| invalid("Invalid ECS endpoint"))?;
        if let (Some(host), Some(port)) = (api.host_str(), api.port_or_known_default()) {
            if let Some(target) = address(
                if host == "localhost" {
                    "127.0.0.1"
                } else {
                    host
                },
                port.into(),
            ) {
                addresses.insert(target, target);
                for port in [80, 443] {
                    addresses.insert(SocketAddr::from(([169, 254, 170, 3], port)), target);
                }
            }
        }
        let mut state = self.state.lock().await;
        let mut routes = BTreeMap::new();
        let mut rules = String::from("*nat\n-F AWS_EMULATED_RESOURCES\n");
        for (original, target) in addresses {
            if !state.resources.relays.contains_key(&target) {
                let listener = AsyncListener::bind((Ipv4Addr::LOCALHOST, 0))
                    .await
                    .map_err(io)?;
                let port = listener.local_addr().map_err(io)?.port();
                let task = tokio::spawn(async move {
                    let mut connections = tokio::task::JoinSet::new();
                    loop {
                        tokio::select! {
                            _ = connections.join_next(), if !connections.is_empty() => {},
                            accepted = listener.accept() => {
                                let Ok((mut incoming, _)) = accepted else { break };
                                // Bound connection setup; established streams keep their ordinary
                                // protocol lifetime, including idle Redis pub/sub subscriptions.
                                connections.spawn(async move {
                                    if let Ok(Ok(mut outgoing)) = tokio::time::timeout(Duration::from_secs(5), TcpStream::connect(target)).await {
                                        let _ = tokio::io::copy_bidirectional(&mut incoming, &mut outgoing).await;
                                    }
                                });
                            }
                        }
                    }
                });
                state.resources.relays.insert(target, Relay { port, task });
            }
            let port = state.resources.relays[&target].port;
            routes.insert(original, port);
            rules.push_str(&format!("-A AWS_EMULATED_RESOURCES -p tcp -d {}/32 --dport {} -j DNAT --to-destination 10.0.2.2:{port}\n", original.ip(), original.port()));
        }
        rules.push_str("COMMIT\n");
        if state
            .resources
            .namespaces
            .get(task)
            .is_some_and(|(saved_namespace, saved)| {
                saved_namespace == namespace && saved == &routes
            })
        {
            return Ok(());
        }
        let script = format!(
            r#"set -eu
sysctl -q -w net.ipv4.conf.all.route_localnet=1
iptables -w -t nat -N AWS_EMULATED_RESOURCES 2>/dev/null || iptables -w -t nat -S AWS_EMULATED_RESOURCES >/dev/null
iptables-restore --wait --noflush <<'RULES'
{rules}RULES
iptables -w -t nat -C OUTPUT -d 127.0.0.0/8 -p tcp -j AWS_EMULATED_RESOURCES 2>/dev/null || iptables -w -t nat -A OUTPUT -d 127.0.0.0/8 -p tcp -j AWS_EMULATED_RESOURCES
iptables -w -t nat -C OUTPUT -d 169.254.170.3/32 -p tcp -j AWS_EMULATED_RESOURCES 2>/dev/null || iptables -w -t nat -A OUTPUT -d 169.254.170.3/32 -p tcp -j AWS_EMULATED_RESOURCES
iptables -w -t nat -C POSTROUTING -s 127.0.0.0/8 -d 10.0.2.2/32 -p tcp -j MASQUERADE 2>/dev/null || iptables -w -t nat -A POSTROUTING -s 127.0.0.0/8 -d 10.0.2.2/32 -p tcp -j MASQUERADE"#
        );
        let mut command = crate::docker::ssh(&self.root, self.ssh);
        command.arg(format!(
            "nsenter --net='{namespace}' sh -ec '{}'",
            script.replace('\'', "'\"'\"'")
        ));
        output(command).await?;
        state
            .resources
            .namespaces
            .insert(task.to_owned(), (namespace.to_owned(), routes));
        state.resources.prune();
        Ok(())
    }
}
