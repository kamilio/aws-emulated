//! Stable data group listeners follow the cluster that currently owns the group.
use super::*;

pub(super) fn configure(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    doc: &mut Value,
    cluster: &Value,
) -> Result<(), Error> {
    let supplied = input.get("EnableEndpoint").is_some();
    let enabled = clusters::boolean(input, "EnableEndpoint", doc.get("Endpoint").is_some())?;
    let requested = text(input, "DataGroupEndpointName");
    if !enabled {
        if requested.is_some() {
            return Err(Error::new(
                if supplied || doc["Status"] == "creating" {
                    "InvalidParameterCombination"
                } else {
                    "InvalidParameterValue"
                },
                "Enable the endpoint before specifying its name",
            ));
        }
        for field in ["Endpoint", "ReaderEndpoint", "HostedZoneId"] {
            doc.as_object_mut().expect("data group").remove(field);
        }
        if let Some(local) = doc["Local"].as_object_mut() {
            local.remove("EndpointName");
            local.remove("EndpointPort");
        }
        return Ok(());
    }
    let endpoint_name = match requested {
        Some(_) => {
            let name = name(input, "DataGroupEndpointName")?;
            if name.len() > 63 {
                return Err(invalid("DataGroupEndpointName cannot exceed 63 characters"));
            }
            name
        }
        None => doc["Local"]["EndpointName"]
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| {
                Error::new(
                    "DataGroupEndpointNameRequiredFault",
                    "Specify DataGroupEndpointName when enabling the endpoint",
                )
            })?,
    };
    let groups = list(db, ctx, "data-group")?;
    for other in &groups {
        if other["DataGroupIdentifier"] != doc["DataGroupIdentifier"]
            && other["Local"]["EndpointName"] == endpoint_name
        {
            return Err(Error::new(
                "DataGroupEndpointAlreadyExistsFault",
                "The data group endpoint name already exists",
            ));
        }
    }
    if groups
        .iter()
        .filter(|other| {
            other["DataGroupIdentifier"] != doc["DataGroupIdentifier"]
                && other["DBClusterIdentifier"] == cluster["DBClusterIdentifier"]
                && other.get("Endpoint").is_some()
        })
        .count()
        >= 20
    {
        return Err(Error::new(
            "DataGroupEndpointQuotaExceededFault",
            "A cluster supports at most 20 data group endpoints",
        ));
    }
    if doc["Local"]["EndpointName"] == endpoint_name && doc.get("Endpoint").is_some() {
        return Ok(());
    }
    let port = cluster["Port"]
        .as_u64()
        .ok_or_else(|| runtime_error("Missing cluster port"))? as u16;
    for field in ["Endpoint", "ReaderEndpoint"] {
        let address = (0..256)
            .find_map(|_| {
                let bytes = uuid::Uuid::new_v4().into_bytes();
                let address =
                    std::net::Ipv4Addr::new(127, bytes[0].max(1), bytes[1], bytes[2].max(1))
                        .to_string();
                let used = groups.iter().chain(std::iter::once(&*doc)).any(|group| {
                    group["Endpoint"] == address || group["ReaderEndpoint"] == address
                });
                (!used && TcpListener::bind((address.as_str(), port)).is_ok()).then_some(address)
            })
            .ok_or_else(|| runtime_error("Could not allocate a data group loopback endpoint"))?;
        doc[field] = json!(address);
    }
    doc["HostedZoneId"] = cluster["HostedZoneId"].clone();
    doc["Local"]["EndpointName"] = json!(endpoint_name);
    doc["Local"]["EndpointPort"] = json!(port);
    Ok(())
}

pub(super) async fn reconcile(runtime: &Databases, store: &Store) -> Result<(), Error> {
    let rows = {
        let db = store.lock()?;
        let mut q = db
            .prepare("SELECT account,region,document FROM rds_resources WHERE kind='cluster' AND (json_extract(document,'$.CustomDataGroupPresent')=1 OR json_array_length(document,'$.Local.DataGroupHosts')>0)")?;
        q.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    let mut wanted = BTreeSet::new();
    for (account, region, raw) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let mut cluster: Value = serde_json::from_str(&raw)?;
        if cluster["Status"] != "available" {
            continue;
        }
        let docs: Vec<_> = list(&*store.lock()?, &ctx, "data-group")?
            .into_iter()
            .filter(|doc| {
                doc["DBClusterIdentifier"] == cluster["DBClusterIdentifier"]
                    && doc["Status"] != "deleting"
                    && doc.get("Endpoint").is_some()
            })
            .collect();
        let hosts: Vec<_> = docs
            .iter()
            .flat_map(|doc| [doc["Endpoint"].clone(), doc["ReaderEndpoint"].clone()])
            .collect();
        if cluster["Local"]["DataGroupHosts"] != json!(hosts) {
            cluster["Local"]["DataGroupHosts"] = json!(hosts);
            runtime.reload(&cluster).await?;
            readers::reload(runtime, &cluster).await?;
            save(
                &*store.lock()?,
                &ctx,
                "cluster",
                required(&cluster, "DBClusterIdentifier")?,
                &cluster,
            )?;
        }
        if docs.is_empty() {
            continue;
        }
        let instances = list(&*store.lock()?, &ctx, "db")?;
        let mut writer = vec![];
        let mut readers = vec![];
        for instance in &instances {
            if instance["Local"]["ClusterId"] != cluster["Local"]["Id"]
                || instance["DBInstanceStatus"] != "available"
            {
                continue;
            }
            let port = members::target_port(&cluster, instance)?;
            if readers::writer(&cluster, instance) {
                writer.push(port);
            } else {
                readers.push(port);
            }
        }
        if readers.is_empty() {
            readers = writer.clone();
        }
        for doc in docs {
            for (field, ports) in [
                ("Endpoint", writer.clone()),
                ("ReaderEndpoint", readers.clone()),
            ] {
                let address = required(&doc, field)?;
                let id = format!(
                    "data-group:{}:{}:{}:{}",
                    ctx.account,
                    ctx.region,
                    required(&doc, "DataGroupIdentifier")?,
                    address
                );
                wanted.insert(id.clone());
                members::start(
                    runtime,
                    &json!({"Engine":cluster["Engine"],"Local":{"Id":id},"Port":doc["Local"]["EndpointPort"]}),
                    address.parse().map_err(runtime_error)?,
                    ports,
                    true,
                )?;
            }
        }
    }
    let obsolete = runtime
        .relays
        .lock()
        .map_err(runtime_error)?
        .keys()
        .filter(|id| id.starts_with("data-group:") && !wanted.contains(*id))
        .cloned()
        .collect::<Vec<_>>();
    for id in obsolete {
        members::stop(runtime, &id).await?;
    }
    Ok(())
}
