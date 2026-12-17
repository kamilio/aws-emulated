use super::*;
use sha2::{Digest, Sha256};
const IMAGE: &str = "aws-emulated-ecs-dns:1";

pub(super) fn allocate(tasks: &Tasks, ctx: &Context, internal: &mut Value) -> Result<(), Error> {
    if tasks.dns_bind.is_some() && tasks.local.is_none() {
        upstream(&tasks.runtime_endpoint(&ctx.endpoint)?)?;
        internal["network"]["dns"] = json!(true);
    }
    Ok(())
}
fn upstream(endpoint: &str) -> Result<std::net::Ipv4Addr, Error> {
    url::Url::parse(endpoint)
        .ok()
        .and_then(|v| v.host_str()?.parse::<std::net::Ipv4Addr>().ok())
        .filter(|v| !v.is_loopback() && !v.is_unspecified() && !v.is_multicast())
        .ok_or_else(|| {
            invalid("ECS DNS requires --endpoint with an IPv4 address reachable from the container runtime")
        })
}
pub(super) fn address(network: &Value) -> Result<String, Error> {
    let base = required(network, "cidr")?
        .split('/')
        .next()
        .expect("CIDR")
        .parse::<std::net::Ipv4Addr>()
        .map_err(|_| invalid("Invalid subnet CIDR"))?;
    Ok(std::net::Ipv4Addr::from(u32::from(base) + 3).to_string())
}
fn name(network: &Value) -> Result<String, Error> {
    Ok(format!("{}-dns", required(network, "name")?))
}
fn owner(network: &Value) -> Result<String, Error> {
    Ok(format!("dns:{}", required(network, "name")?))
}

pub(super) async fn prepare(tasks: &Tasks, internal: &Value) -> Result<(), Error> {
    let network = &internal["network"];
    if network["dns"] != true {
        return Ok(());
    }
    {
        let bind = tasks
            .dns_bind
            .ok_or_else(|| Error::unsupported("Restart with --dns-bind to restore ECS task DNS"))?;
        let endpoint = upstream(&tasks.runtime_endpoint(required(internal, "endpoint")?)?)?;
        let account = required(network, "account")?;
        let scope = (
            required(network, "region")?.to_owned(),
            required(network, "vpc")?.to_owned(),
        );
        let key = required(network, "name")?;
        let port = {
            let mut servers = tasks.dns_servers.lock().await;
            if !servers.contains_key(key) {
                let server = crate::dns::bind_scoped(
                    tasks.store.clone(),
                    std::net::SocketAddr::new(bind, 0),
                    account.to_owned(),
                    Some(scope.clone()),
                    false,
                    #[cfg(feature = "discovery")]
                    tasks.discovered.clone(),
                )
                .await
                .map_err(|e| Error::internal(e.to_string()))?;
                servers.insert(key.to_owned(), server);
            }
            servers[key].address.port()
        };
        let name = name(network)?;
        let owner = owner(network)?;
        let image = if tasks.native.is_some() {
            native::DNS_IMAGE
        } else {
            IMAGE
        };
        let mut state = tasks.inspect(&name, &owner).await?;
        #[cfg(feature = "discovery")]
        let fetched =
            crate::dns::discovered::zones(&tasks.store, tasks.discovered.as_ref(), account, &scope)
                .await;
        #[cfg(all(not(feature = "discovery"), feature = "route53"))]
        let fetched =
            crate::route53::dns::visible_zones(&*tasks.store.lock()?, account, Some(&scope)).map(
                |zones| {
                    zones
                        .into_iter()
                        .map(|(_, name, _)| name.trim_end_matches('.').to_owned())
                        .collect::<Vec<_>>()
                },
            );
        #[cfg(not(any(feature = "discovery", feature = "route53")))]
        let fetched: Result<Vec<String>, Error> = if tasks.native.is_some() {
            Ok(vec![])
        } else {
            Err(Error::unsupported("ECS task DNS requires local or discovered Route 53"))
        };
        let mut names = match fetched {
            Ok(names) => names,
            Err(error) => {
                // Keep private names directed at the scoped resolver during an
                // outage, including after its listening port changes on restart.
                let saved = state.as_ref().and_then(|v| v["Config"]["Cmd"].as_array());
                // Native tasks still need the local AWS catch-all when no
                // Route 53 service is installed. Preserve saved private forwards
                // during an outage; configured endpoints never fall back upstream.
                let empty = vec![];
                let saved = match saved {
                    Some(saved) => saved,
                    None if tasks.native.is_some()
                        && matches!(error.code.as_str(), "ServiceDisabled" | "NotImplemented") => &empty,
                    None => return Err(error),
                };
                let names = saved
                    .iter()
                    .filter(|v| v.as_str().is_some_and(|v| v.starts_with("--server=/")))
                    .map(|v| {
                        v.as_str()
                            .and_then(|v| v.strip_prefix("--server=/"))
                            .and_then(|v| v.split_once('/'))
                            .map(|(name, _)| name.to_owned())
                    })
                    .collect::<Option<Vec<_>>>();
                names.ok_or(error)?
            }
        };
        names.sort();
        names.dedup();
        let mut forward = names
            .iter()
            .map(|zone| format!("--server=/{zone}/{endpoint}#{port}"))
            .collect::<Vec<_>>();
        if tasks.native.is_some() {
            for (name, address) in endpoints::names(&tasks.store, account, &scope.0, &scope.1)? {
                forward.push(format!("--host-record={name},{address}"));
            }
            // Standard SDK/custom SigV4 clients keep their AWS hostnames. Private
            // Route 53 zones above remain more specific than this catch-all.
            forward.extend([
                "--address=/amazonaws.com/169.254.170.3".into(),
                "--address=/amazonaws.com.cn/169.254.170.3".into(),
                "--local=/amazonaws.com/".into(),
                "--local=/amazonaws.com.cn/".into(),
            ]);
            for suffix in ["amazonaws.com", "amazonaws.com.cn"] {
                for domain in [format!("elb.{}.{suffix}", scope.0), format!("{}.elb.{suffix}", scope.0), format!("{}.vpce.{suffix}", scope.0)] {
                    forward.push(format!("--address=/{domain}/"));
                }
            }
        }
        let configuration = format!(
            "{:x}",
            Sha256::digest(json!([image, forward]).to_string().as_bytes())
        );
        if state
            .as_ref()
            .is_some_and(|v| v["Config"]["Labels"]["aws-emulated.ecs.dns-config"] != configuration)
        {
            tasks
                .command(&["rm".into(), "-fv".into(), name.clone()])
                .await?;
            state = None;
        }
        if state.is_none() {
            if let Some(native) = &tasks.native {
                if !native.dns_image().await? {
                    return Err(Error::new(
                        "TaskDnsRuntimeUnavailable",
                        "Native ECS DNS runtime is installing",
                    ));
                }
            } else {
                tasks.command(&["image".into(),"inspect".into(),image.into()]).await.map_err(|_| Error::new("TaskNetworkSetupFailed","Build the local DNS runtime first: docker build -t aws-emulated-ecs-dns:1 runtime/ecs-dns"))?;
            }
            let hash = Sha256::digest(name.as_bytes());
            let mac = format!(
                "02:{:02x}:{:02x}:{:02x}:{:02x}:{:02x}",
                hash[0], hash[1], hash[2], hash[3], hash[4]
            );
            let mut args = vec![
                "create".into(),
                "--name".into(),
                name.clone(),
                "--network".into(),
                key.into(),
                "--ip".into(),
                address(network)?,
                "--mac-address".into(),
                mac,
                "--memory".into(),
                "32m".into(),
                "--label".into(),
                format!("aws-emulated.ecs.owner={}", tasks.owner),
                "--label".into(),
                format!("aws-emulated.ecs.task={owner}"),
                "--label".into(),
                format!("aws-emulated.ecs.dns-config={configuration}"),
                image.into(),
            ];
            args.extend(forward);
            if let Err(error) = tasks.command(&args).await
                && tasks.inspect(&name, &owner).await?.is_none()
            {
                return Err(error);
            }
            state = tasks.inspect(&name, &owner).await?;
        }
        if state.as_ref().is_none_or(|v| v["State"]["Running"] != true) {
            tasks.command(&["start".into(), name]).await?;
        }
        Ok(())
    }
}

pub(super) async fn cleanup(tasks: &Tasks, network: &Value) -> Result<(), Error> {
    let name = name(network)?;
    match tasks.inspect(&name, &owner(network)?).await {
        Ok(Some(_)) => {
            tasks.command(&["rm".into(), "-fv".into(), name]).await?;
        }
        Ok(None) => {}
        Err(error) if error.code == "ContainerOwnershipConflict" => {}
        Err(error) => return Err(error),
    }
    tasks
        .dns_servers
        .lock()
        .await
        .remove(required(network, "name")?);
    Ok(())
}
