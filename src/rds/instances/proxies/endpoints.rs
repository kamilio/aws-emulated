//! Proxy endpoints reuse native PostgreSQL listeners and Aurora hot standbys.
use super::*;

pub(super) fn address() -> Result<String, Error> {
    (0..256)
        .find_map(|_| {
            let bytes = uuid::Uuid::new_v4().into_bytes();
            let ip = std::net::Ipv4Addr::new(127, bytes[0].max(1), bytes[1], bytes[2].max(1));
            TcpListener::bind((ip, 5432))
                .is_ok()
                .then(|| ip.to_string())
        })
        .ok_or_else(|| runtime_error("Could not allocate an IPv4 loopback endpoint for RDS Proxy"))
}

pub(super) async fn network(
    store: &Store,
    ctx: &Context,
    source: Option<&str>,
    subnets: &[String],
    groups: &[String],
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<Option<(String, &'static str)>, Error> {
    if subnets.len() < 2 || subnets.iter().collect::<BTreeSet<_>>().len() != subnets.len() {
        return Err(invalid(
            "VpcSubnetIds must contain at least two distinct subnets",
        ));
    }
    #[cfg(feature = "discovery")]
    let prepared = network::prepare_proxy(store, ctx, source, subnets, groups, services).await?;
    #[cfg(not(feature = "discovery"))]
    let prepared: Option<network::Prepared> = None;
    if source == Some("ec2") && prepared.is_none() {
        return Err(Error::new(
            "ServiceDisabled",
            "The proxy requires EC2 discovery",
        ));
    }
    let db = store.lock()?;
    let local: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='ec2_resources')",
        [],
        |row| row.get(0),
    )?;
    if !local && prepared.is_none() && source != Some("local") {
        return Ok(None);
    }
    let mut vpc = None;
    let mut zones = BTreeSet::new();
    for id in subnets {
        let subnet = network::resource(&db, ctx, "subnet", id, prepared.as_ref())?;
        let selected = required(&subnet, "vpcId")?.to_owned();
        if vpc.as_ref().is_some_and(|vpc| vpc != &selected) {
            return Err(invalid("Proxy subnets must belong to one VPC"));
        }
        vpc = Some(selected);
        zones.insert(required(&subnet, "availabilityZone")?.to_owned());
    }
    if zones.len() < 2 {
        return Err(invalid(
            "Proxy subnets must span at least two availability zones",
        ));
    }
    for id in groups {
        if network::resource(&db, ctx, "security-group", id, prepared.as_ref())?["vpcId"].as_str()
            != vpc.as_deref()
        {
            return Err(invalid("Proxy security groups must belong to its VPC"));
        }
    }
    Ok(vpc.map(|vpc| (vpc, if prepared.is_some() { "ec2" } else { "local" })))
}

fn save_endpoint(db: &Connection, ctx: &Context, doc: &Value) -> Result<(), Error> {
    save(
        db,
        ctx,
        "db-proxy-endpoint",
        required(&doc["Local"], "Id")?,
        doc,
    )
}
fn missing_endpoint() -> Error {
    let mut error = Error::new(
        "DBProxyEndpointNotFoundFault",
        "DB proxy endpoint does not exist",
    );
    error.status = StatusCode::NOT_FOUND;
    error
}
fn find(db: &Connection, ctx: &Context, name: &str) -> Result<Value, Error> {
    list(db, ctx, "db-proxy-endpoint")?
        .into_iter()
        .find(|doc| doc["DBProxyEndpointName"] == name.to_lowercase())
        .ok_or_else(missing_endpoint)
}
fn endpoint_name(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    key: &str,
    current: Option<&Value>,
) -> Result<String, Error> {
    let name = name(input, key)?;
    if name.len() > 63 {
        return Err(invalid(
            "Proxy endpoint names must be at most 63 characters",
        ));
    }
    if list(db, ctx, "db-proxy-endpoint")?
        .iter()
        .any(|doc| doc["DBProxyEndpointName"] == name && current != Some(&doc["Local"]["Id"]))
    {
        return Err(Error::new(
            "DBProxyEndpointAlreadyExistsFault",
            "Proxy endpoint name is already in use",
        ));
    }
    Ok(name)
}

// Materialize defaults for existing emulator states too; endpoint ARNs remain stable.
pub(super) fn refresh(db: &Connection, ctx: &Context, proxy: &Value) -> Result<Vec<Value>, Error> {
    let id = required(&proxy["Local"], "EndpointArn")?
        .rsplit(':')
        .next()
        .expect("endpoint ARN");
    let existing = list(db, ctx, "db-proxy-endpoint")?;
    let default = existing.iter().find(|doc| doc["Local"]["Id"] == id);
    let mut doc = json!({"DBProxyEndpointName":proxy["DBProxyName"],"DBProxyEndpointArn":proxy["Local"]["EndpointArn"],
        "DBProxyName":proxy["DBProxyName"],"Status":"available","VpcId":proxy["VpcId"],"VpcSubnetIds":proxy["VpcSubnetIds"],
        "VpcSecurityGroupIds":proxy["VpcSecurityGroupIds"],"Endpoint":proxy["Endpoint"],"CreatedDate":proxy["CreatedDate"],
        "TargetRole":"READ_WRITE","IsDefault":true,"EndpointNetworkType":"IPV4","Tags":{},
        "Local":{"Id":id,"ProxyId":proxy["Local"]["Id"],"NetworkSource":proxy["Local"]["NetworkSource"]}});
    if let Some(default) = default {
        doc["Tags"] = default["Tags"].clone();
        // An endpoint has its own name, independent of later proxy renames.
        doc["DBProxyEndpointName"] = default["DBProxyEndpointName"].clone();
    }
    if default != Some(&doc) {
        save_endpoint(db, ctx, &doc)?;
    }
    let mut result = vec![doc];
    for mut doc in existing
        .into_iter()
        .filter(|doc| doc["Local"]["ProxyId"] == proxy["Local"]["Id"] && doc["IsDefault"] != true)
    {
        if doc["DBProxyName"] != proxy["DBProxyName"] {
            doc["DBProxyName"] = proxy["DBProxyName"].clone();
            save_endpoint(db, ctx, &doc)?;
        }
        result.push(doc);
    }
    Ok(result)
}

pub(super) async fn dispatch(
    store: &Store,
    runtime: &Databases,
    ctx: &Context,
    action: &str,
    input: &Value,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    if action == "DescribeDBProxyEndpoints" {
        let db = store.lock()?;
        if let Some(name) = text(input, "DBProxyName") {
            proxy(&db, ctx, name)?;
        }
        let docs = if let Some(name) = text(input, "DBProxyEndpointName") {
            vec![find(&db, ctx, name)?]
        } else {
            list(&db, ctx, "db-proxy-endpoint")?
        };
        let selected = docs
            .into_iter()
            .filter(|doc| {
                text(input, "DBProxyName")
                    .is_none_or(|name| doc["DBProxyName"] == name.to_lowercase())
            })
            .map(public)
            .collect();
        return page(ctx, action, input, "DBProxyEndpoints", selected);
    }
    if action == "CreateDBProxyEndpoint" {
        let mut proxy = proxy(&*store.lock()?, ctx, required(input, "DBProxyName")?)?;
        let name = endpoint_name(&*store.lock()?, ctx, input, "DBProxyEndpointName", None)?;
        if text(input, "EndpointNetworkType").is_some_and(|value| value != "IPV4") {
            return Err(Error::unsupported("IPv6 RDS Proxy endpoints"));
        }
        let role = text(input, "TargetRole").unwrap_or("READ_WRITE");
        if !matches!(role, "READ_WRITE" | "READ_ONLY") {
            return Err(invalid("TargetRole must be READ_WRITE or READ_ONLY"));
        }
        if role == "READ_ONLY" && proxy["Local"]["Target"]["Kind"] == "db" {
            return Err(Error::new(
                "InvalidDBProxyStateFault",
                "Read-only endpoints require an Aurora cluster target",
            ));
        }
        let existing = refresh(&*store.lock()?, ctx, &proxy)?;
        if existing.len() >= 21 {
            return Err(Error::new(
                "DBProxyEndpointQuotaExceededFault",
                "A proxy can have at most 20 additional endpoints",
            ));
        }
        let subnets = strings(input, "VpcSubnetIds")?;
        let groups = strings(input, "VpcSecurityGroupIds")?;
        let placement = network(
            store,
            ctx,
            proxy["Local"]["NetworkSource"].as_str(),
            &subnets,
            &groups,
            #[cfg(feature = "discovery")]
            services,
        )
        .await?;
        let id = format!("prx-endpoint-{}", uuid::Uuid::new_v4().simple());
        let mut doc = json!({"DBProxyEndpointName":name,"DBProxyEndpointArn":arn(ctx,"db-proxy-endpoint",&id),
            "DBProxyName":proxy["DBProxyName"],"Status":"available","VpcSubnetIds":subnets,"VpcSecurityGroupIds":groups,
            "Endpoint":address()?,"CreatedDate":chrono::Utc::now().to_rfc3339(),"TargetRole":role,"IsDefault":false,
            "EndpointNetworkType":"IPV4","Tags":tags(input)?,"Local":{"Id":id,"ProxyId":proxy["Local"]["Id"]}});
        if let Some((vpc, source)) = placement {
            doc["VpcId"] = json!(vpc);
            doc["Local"]["NetworkSource"] = json!(source);
        }
        proxy["Local"]["CertificateReady"] = json!(false);
        {
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            save_endpoint(&tx, ctx, &doc)?;
            proxy["Tags"] =
                load(&tx, ctx, "db-proxy", required(&proxy["Local"], "Id")?)?["Tags"].clone();
            save_proxy(&tx, ctx, &proxy)?;
            tx.commit()?;
        }
        reconcile_one(store, runtime, ctx, &mut proxy).await?;
        return Ok(json!({"DBProxyEndpoint":public(doc)}));
    }
    let mut doc = find(
        &*store.lock()?,
        ctx,
        required(input, "DBProxyEndpointName")?,
    )?;
    let mut proxy = load(
        &*store.lock()?,
        ctx,
        "db-proxy",
        required(&doc["Local"], "ProxyId")?,
    )?;
    if doc["IsDefault"] == true {
        return Err(Error::new(
            "InvalidDBProxyEndpointStateFault",
            "Manage the default endpoint through its DB proxy",
        ));
    }
    match action {
        "ModifyDBProxyEndpoint" => {
            for key in input.as_object().expect("query").keys() {
                if !matches!(
                    key.as_str(),
                    "Action" | "Version" | "DBProxyEndpointName" | "NewDBProxyEndpointName"
                ) && !key.starts_with("VpcSecurityGroupIds.")
                {
                    return Err(Error::unsupported(&format!(
                        "RDS ModifyDBProxyEndpoint {key}"
                    )));
                }
            }
            if input.get("NewDBProxyEndpointName").is_some() {
                doc["DBProxyEndpointName"] = json!(endpoint_name(
                    &*store.lock()?,
                    ctx,
                    input,
                    "NewDBProxyEndpointName",
                    Some(&doc["Local"]["Id"])
                )?);
            }
            if input
                .as_object()
                .expect("query")
                .keys()
                .any(|key| key.starts_with("VpcSecurityGroupIds."))
            {
                let groups = strings(input, "VpcSecurityGroupIds")?;
                let subnets = serde_json::from_value::<Vec<String>>(doc["VpcSubnetIds"].clone())?;
                let placement = network(
                    store,
                    ctx,
                    doc["Local"]["NetworkSource"].as_str(),
                    &subnets,
                    &groups,
                    #[cfg(feature = "discovery")]
                    services,
                )
                .await?;
                if let Some((vpc, source)) = placement {
                    doc["VpcId"] = json!(vpc);
                    doc["Local"]["NetworkSource"] = json!(source);
                }
                doc["VpcSecurityGroupIds"] = json!(groups);
            }
            let db = store.lock()?;
            doc["Tags"] = load(
                &db,
                ctx,
                "db-proxy-endpoint",
                required(&doc["Local"], "Id")?,
            )?["Tags"]
                .clone();
            save_endpoint(&db, ctx, &doc)?;
        }
        "DeleteDBProxyEndpoint" => {
            store.lock()?.execute("DELETE FROM rds_resources WHERE account=?1 AND region=?2 AND kind='db-proxy-endpoint' AND name=?3",
                params![ctx.account,ctx.region,required(&doc["Local"],"Id")?])?;
            reconcile_one(store, runtime, ctx, &mut proxy).await?;
            doc["Status"] = json!("deleting");
        }
        _ => return Err(Error::unsupported(action)),
    }
    Ok(json!({"DBProxyEndpoint":public(doc)}))
}
