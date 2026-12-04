use super::*;
use std::{
    collections::BTreeMap,
    net::{IpAddr, SocketAddr},
    sync::Weak,
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::JoinSet,
};

#[derive(Clone, PartialEq)]
struct Listener {
    ctx: ContextKey,
    endpoint: String,
    address: SocketAddr,
    targets: Vec<SocketAddr>,
}
#[derive(Clone, PartialEq)]
struct ContextKey {
    account: String,
    region: String,
}
impl Listener {
    fn context(&self) -> Context {
        Context {
            account: self.ctx.account.clone(),
            region: self.ctx.region.clone(),
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        }
    }
}
fn wanted(app: &App) -> Result<BTreeMap<String, Listener>, Error> {
    let db = app.store.lock()?;
    let mut result = BTreeMap::new();
    if !cfg!(feature = "elbv2") {
        return Ok(result);
    }
    let mut query=db.prepare("SELECT account,region,document FROM ec2_resources WHERE kind='vpc-endpoint' AND json_extract(document,'$.vpcEndpointType')='Interface' AND json_extract(document,'$.state')='available'")?;
    let endpoints = query
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    for (account, region, raw) in endpoints {
        let endpoint: Value = serde_json::from_str(&raw)?;
        let service:Option<(String,String)>=db.query_row("SELECT account,document FROM ec2_resources WHERE region=?1 AND kind='vpc-endpoint-service' AND json_extract(document,'$.serviceName')=?2",params![region,text(&endpoint,"serviceName")],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
        let Some((owner, raw)) = service else {
            continue;
        };
        let service: Value = serde_json::from_str(&raw)?;
        let mut ports: BTreeMap<u16, Vec<SocketAddr>> = BTreeMap::new();
        for arn in service["networkLoadBalancerArnSet"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
        {
            let host:Option<String>=db.query_row("SELECT json_extract(document,'$.DNSName') FROM elbv2_resources WHERE account=?1 AND region=?2 AND kind='loadbalancer' AND arn=?3",params![owner,region,arn],|r|r.get(0)).optional()?;
            let Some(host) = host.and_then(|v| v.parse::<IpAddr>().ok()) else {
                continue;
            };
            let mut q=db.prepare("SELECT document FROM elbv2_resources WHERE account=?1 AND region=?2 AND kind='listener' AND json_extract(document,'$.LoadBalancerArn')=?3")?;
            for raw in q.query_map(params![owner, region, arn], |r| r.get::<_, String>(0))? {
                let listener: Value = serde_json::from_str(&raw?)?;
                if !matches!(listener["Protocol"].as_str(), Some("TCP" | "TLS")) {
                    continue;
                }
                let port = listener["Port"].as_u64().unwrap_or(0) as u16;
                ports
                    .entry(port)
                    .or_default()
                    .push(SocketAddr::new(host, port));
            }
        }
        for (port, targets) in ports {
            let id = text(&endpoint, "vpcEndpointId");
            let host = endpoint["dnsEntrySet"][0]["dnsName"]
                .as_str()
                .and_then(|v| v.parse().ok())
                .ok_or_else(|| Error::internal("Invalid endpoint address"))?;
            result.insert(
                format!("{account}/{region}/{id}/{port}"),
                Listener {
                    ctx: ContextKey {
                        account: account.clone(),
                        region: region.clone(),
                    },
                    endpoint: id.to_owned(),
                    address: SocketAddr::new(host, port),
                    targets,
                },
            );
        }
    }
    Ok(result)
}
fn contains(value: &Value, address: IpAddr) -> bool {
    value
        .as_str()
        .and_then(|v| v.parse::<IpNet>().ok())
        .is_some_and(|n| n.contains(&address))
}
fn tcp(rule: &Value, protocol: &str, from: &Value, to: &Value, port: u16) -> bool {
    let proto = rule[protocol].as_str().and_then(security_group_protocol);
    proto == Some(-1)
        || proto == Some(6)
            && from
                .as_u64()
                .zip(to.as_u64())
                .is_some_and(|(a, b)| a <= port as u64 && b >= port as u64)
}
fn admitted(app: &App, config: &Listener, peer: SocketAddr) -> Result<(Value, bool), Error> {
    let db = app.store.lock()?;
    let ctx = config.context();
    let endpoint = load(&db, &ctx, "vpc-endpoint", &config.endpoint)?;
    let id = endpoint["networkInterfaceIdSet"][0]
        .as_str()
        .ok_or_else(|| Error::internal("Endpoint has no interface"))?;
    let eni = load(&db, &ctx, "network-interface", id)?;
    let allowed = endpoint["state"] == "available"
        && list(&db, &ctx, "security-group-rule")?.iter().any(|r| {
            r["isEgress"] == false
                && eni["groupSet"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|g| g["groupId"] == r["groupId"])
                && contains(&r["cidrIpv4"], peer.ip())
                && tcp(
                    r,
                    "ipProtocol",
                    &r["fromPort"],
                    &r["toPort"],
                    config.address.port(),
                )
        });
    let acl = list(&db, &ctx, "network-acl")?.into_iter().find(|a| {
        a["associationSet"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|s| s["subnetId"] == eni["subnetId"])
    });
    let acl_allowed = [false, true].into_iter().all(|egress| {
        acl.as_ref()
            .and_then(|a| a["entrySet"].as_array())
            .into_iter()
            .flatten()
            .filter(|r| {
                r["egress"] == egress
                    && contains(&r["cidrBlock"], peer.ip())
                    && tcp(
                        r,
                        "protocol",
                        &r["portRange"]["from"],
                        &r["portRange"]["to"],
                        if egress {
                            peer.port()
                        } else {
                            config.address.port()
                        },
                    )
            })
            .min_by_key(|r| r["ruleNumber"].as_u64().unwrap_or(32767))
            .is_some_and(|r| r["ruleAction"] == "allow")
    });
    Ok((eni, allowed && acl_allowed))
}
async fn serve(app: Weak<App>, config: Listener, listener: TcpListener) {
    let mut connections = JoinSet::new();
    let mut sequence = 0usize;
    loop {
        tokio::select! {
            _=connections.join_next(),if !connections.is_empty()=>{},
            incoming=listener.accept()=>{
                let Ok((mut incoming,peer))=incoming else{break};
            if incoming.set_nodelay(true).is_err(){continue;}let Some(app)=app.upgrade()else{break};
                let Ok((eni,allowed))=admitted(&app,&config,peer)else{continue};
                let recorder=app.instances.network.flow_logs();
                let ctx=config.context();
                let flow=super::super::flow_logs::Flow::tcp(&ctx,&eni,peer,config.address.port(),allowed);
                if !allowed{recorder.record(flow,0,1);continue;}
                let target=config.targets[sequence%config.targets.len()];sequence=sequence.wrapping_add(1);
                connections.spawn(async move{
                    let Ok(Ok(mut outgoing))=tokio::time::timeout(Duration::from_secs(5),TcpStream::connect(target)).await else{return};
                    if outgoing.set_nodelay(true).is_err(){return;}
                let (mut ir,mut iw)=incoming.split();let (mut or,mut ow)=outgoing.split();
                    let forward=async {let mut buf=[0u8;65536];loop{let n=ir.read(&mut buf).await?;if n==0{ow.shutdown().await?;return Ok::<(),std::io::Error>(());}ow.write_all(&buf[..n]).await?;recorder.record(flow.clone(),n as u64,1);}};
                    let reverse=async {let mut buf=[0u8;65536];loop{let n=or.read(&mut buf).await?;if n==0{iw.shutdown().await?;return Ok::<(),std::io::Error>(());}iw.write_all(&buf[..n]).await?;recorder.record(flow.reverse(),n as u64,1);}};
                    let _=tokio::try_join!(forward,reverse);
                });
            }
        }
    }
}
pub(crate) async fn monitor(app: Weak<App>) {
    let mut tasks: BTreeMap<String, (Listener, tokio::task::AbortHandle)> = BTreeMap::new();
    let mut running = JoinSet::new();
    let mut tick = tokio::time::interval(Duration::from_millis(100));
    loop {
        tokio::select! {_=tick.tick()=>{},_=running.join_next(),if !running.is_empty()=>{}}
        let Some(strong) = app.upgrade() else { return };
        let desired = match wanted(&strong) {
            Ok(v) => v,
            Err(e) => {
                tracing::warn!(%e,"PrivateLink reconciliation failed");
                continue;
            }
        };
        tasks.retain(|id, (old, task)| {
            if desired.get(id) == Some(old) && !task.is_finished() {
                true
            } else {
                task.abort();
                false
            }
        });
        for (id, config) in desired {
            if !tasks.contains_key(&id) {
                match TcpListener::bind(config.address).await {
                    Ok(socket) => {
                        let handle = running.spawn(serve(app.clone(), config.clone(), socket));
                        tasks.insert(id, (config, handle));
                    }
                    Err(error) => {
                        tracing::warn!(%error,address=%config.address,"PrivateLink listener will retry")
                    }
                }
            }
        }
    }
}
