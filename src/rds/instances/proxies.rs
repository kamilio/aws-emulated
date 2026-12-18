//! Native MySQL and PostgreSQL passthrough with one backend session per client.
use super::*;
mod endpoints;

pub(super) const MAX_PROXIES: usize = 20;

fn missing() -> Error {
    let mut error = Error::new("DBProxyNotFoundFault", "DB proxy does not exist");
    error.status = StatusCode::NOT_FOUND;
    error
}
fn proxy(db: &Connection, ctx: &Context, name: &str) -> Result<Value, Error> {
    list(db, ctx, "db-proxy")?
        .into_iter()
        .find(|doc| doc["DBProxyName"] == name.to_lowercase())
        .ok_or_else(missing)
}
fn save_proxy(db: &Connection, ctx: &Context, doc: &Value) -> Result<(), Error> {
    save(db, ctx, "db-proxy", required(&doc["Local"], "Id")?, doc)
}
fn strings(input: &Value, key: &str) -> Result<Vec<String>, Error> {
    members(input, key)?
        .into_values()
        .map(|v| required(&v, "Value").map(str::to_owned))
        .collect()
}
fn number(input: &Value, key: &str, default: u64, min: u64, max: u64) -> Result<u64, Error> {
    text(input, key)
        .map(|v| {
            v.parse::<u64>()
                .ok()
                .filter(|v| (min..=max).contains(v))
                .ok_or_else(|| invalid(format!("{key} must be {min} to {max}")))
        })
        .unwrap_or(Ok(default))
}
fn auth(input: &Value, engine: &str) -> Result<Vec<Value>, Error> {
    if text(input, "DefaultAuthScheme").is_some_and(|v| v != "NONE") {
        return Err(Error::unsupported(
            "RDS Proxy IAM database authentication; use password authentication",
        ));
    }
    let mut entries = members(input, "Auth")?.into_values().collect::<Vec<_>>();
    if entries.is_empty() {
        return Err(invalid(
            "Auth must contain a Secrets Manager authentication configuration",
        ));
    }
    if entries.len() > 200 {
        return Err(invalid("Auth must contain at most 200 authentication configurations"));
    }
    for entry in &mut entries {
        if text(entry, "AuthScheme").is_some_and(|value| value != "SECRETS") {
            return Err(invalid("AuthScheme must be SECRETS"));
        }
        entry["AuthScheme"] = json!("SECRETS");
        required(entry, "SecretArn")?;
        if text(entry, "IAMAuth").is_some_and(|v| v != "DISABLED") {
            return Err(Error::unsupported(
                "RDS Proxy IAM database authentication; use password authentication",
            ));
        }
        entry["IAMAuth"] = json!("DISABLED");
        if text(entry, "ClientPasswordAuthType")
            .is_some_and(|value| if engine == "MYSQL" { !matches!(value,"MYSQL_NATIVE_PASSWORD" | "MYSQL_CACHING_SHA2_PASSWORD") } else { !matches!(value,"POSTGRES_SCRAM_SHA_256" | "POSTGRES_MD5") })
        {
            return Err(invalid(
                "ClientPasswordAuthType must match the proxy engine",
            ));
        }
        for key in entry.as_object().expect("auth").keys() {
            if !matches!(
                key.as_str(),
                "AuthScheme"
                    | "SecretArn"
                    | "IAMAuth"
                    | "Description"
                    | "UserName"
                    | "ClientPasswordAuthType"
            ) {
                return Err(invalid("Unsupported proxy authentication field"));
            }
        }
    }
    Ok(entries)
}
fn target(db: &Connection, ctx: &Context, doc: &Value) -> Result<Option<Value>, Error> {
    let Some(selected) = doc["Local"].get("Target") else {
        return Ok(None);
    };
    let target = match load(
        db,
        ctx,
        required(selected, "Kind")?,
        required(selected, "Name")?,
    ) {
        Ok(target) => target,
        Err(error) if error.status == StatusCode::NOT_FOUND => return Ok(None),
        Err(error) => return Err(error),
    };
    Ok((target["Local"]["Id"] == selected["Id"]).then_some(target))
}
fn targets(db: &Connection, ctx: &Context, doc: &Value) -> Result<Vec<Value>, Error> {
    let Some(selected) = doc["Local"].get("Target") else {
        return Ok(vec![]);
    };
    let target = target(db, ctx, doc)?;
    let cluster = selected["Kind"] == "cluster";
    let available = target.as_ref().is_some_and(|target| {
        target[if cluster {
            "Status"
        } else {
            "DBInstanceStatus"
        }] == "available"
    }) && doc["Local"]["CertificateReady"] == true;
    let mut result = json!({"TargetArn":selected["Arn"],"RdsResourceId":selected["Name"],
        "Type":if cluster {"TRACKED_CLUSTER"} else {"RDS_INSTANCE"},"Role":"READ_WRITE",
        "TargetHealth":{"State":if available {"AVAILABLE"} else {"UNAVAILABLE"}}});
    if cluster {
        result["TrackedClusterId"] = selected["Name"].clone();
    }
    if let Some(target) = &target {
        if global::secondary(target) {result["Role"]=json!("READ_ONLY");}
        result["Endpoint"] = if cluster {
            target["Endpoint"].clone()
        } else {
            target["Endpoint"]["Address"].clone()
        };
        result["Port"] = if cluster { target["Port"].clone() } else { target["Endpoint"]["Port"].clone() };
    }
    if !available {
        result["TargetHealth"]["Description"] =
            json!("The registered database is unavailable or was replaced");
    }
    let mut results = vec![result];
    // Resolve membership on each request so promotion and replica removal are visible immediately.
    if let Some(cluster) = target
        && let Some(members) = cluster["DBClusterMembers"].as_array()
    {
        for member in members {
            let name = required(member, "DBInstanceIdentifier")?;
            let instance = load(db, ctx, "db", name)?;
            let writer = member["IsClusterWriter"] == true && !global::secondary(&cluster);
            let ready = available && instance["DBInstanceStatus"] == "available";
            results.push(json!({
                "TargetArn": instance["DBInstanceArn"],
                "TrackedClusterId": selected["Name"],
                "RdsResourceId": name,
                "Endpoint": instance["Endpoint"]["Address"],
                "Port": instance["Endpoint"]["Port"],
                "Type": "RDS_INSTANCE",
                "Role": if writer { "READ_WRITE" } else { "READ_ONLY" },
                "TargetHealth": {"State": if ready { "AVAILABLE" } else { "UNAVAILABLE" }},
            }));
        }
    }
    Ok(results)
}
fn group(doc: &Value) -> Value {
    json!({"DBProxyName":doc["DBProxyName"],"TargetGroupName":"default","TargetGroupArn":doc["Local"]["TargetGroupArn"],
        "IsDefault":true,"Status":"available","ConnectionPoolConfig":doc["Local"]["Pool"],
        "CreatedDate":doc["CreatedDate"],"UpdatedDate":doc["UpdatedDate"]})
}
async fn stop(runtime: &Databases, doc: &Value) -> Result<(), Error> {
    let prefix = format!("proxy:{}:", required(&doc["Local"], "Id")?);
    let keys = runtime
        .relays
        .lock()
        .map_err(runtime_error)?
        .keys()
        .filter(|key| key.starts_with(&prefix))
        .cloned()
        .collect::<Vec<_>>();
    for key in keys {
        members::stop(runtime, &key).await?;
    }
    Ok(())
}
pub(super) async fn stop_target(runtime: &Databases, target: &Value) -> Result<(), Error> {
    let suffix = format!(":{}", required(&target["Local"], "Id")?);
    let keys = runtime
        .relays
        .lock()
        .map_err(runtime_error)?
        .keys()
        .filter(|key| key.starts_with("proxy:") && key.ends_with(&suffix))
        .cloned()
        .collect::<Vec<_>>();
    for key in keys {
        members::stop(runtime, &key).await?;
    }
    Ok(())
}
async fn reconcile_one(
    store: &Store,
    runtime: &Databases,
    ctx: &Context,
    doc: &mut Value,
) -> Result<(), Error> {
    let endpoints = endpoints::refresh(&*store.lock()?, ctx, doc)?;
    let selected = target(&*store.lock()?, ctx, doc)?;
    let mut port = 0;
    let mut capacity = 100u64;
    let mut reader_ports = Vec::new();
    let mut id = "none".to_owned();
    if let Some(mut selected) = selected {
        id = required(&selected["Local"], "Id")?.to_owned();
        if selected[if selected.get("DBClusterArn").is_some() {
            "Status"
        } else {
            "DBInstanceStatus"
        }] == "available"
        {
            if doc["Local"]["CertificateReady"] != true {
                if !selected["Local"]["ProxyHosts"].is_array() {
                    selected["Local"]["ProxyHosts"] = json!([]);
                }
                for endpoint in &endpoints {
                    let hosts = selected["Local"]["ProxyHosts"]
                        .as_array_mut()
                        .expect("hosts");
                    if !hosts.contains(&endpoint["Endpoint"]) {
                        hosts.push(endpoint["Endpoint"].clone());
                    }
                }
                save(
                    &*store.lock()?,
                    ctx,
                    required(&doc["Local"]["Target"], "Kind")?,
                    required(&doc["Local"]["Target"], "Name")?,
                    &selected,
                )?;
                runtime.reload(&selected).await?;
                if selected.get("DBClusterArn").is_some() {
                    readers::reload(runtime, &selected).await?;
                }
                doc["Local"]["CertificateReady"] = json!(true);
            }
            port = native_port(&selected)? as u16;
            capacity = required(&selected["Local"]["Parameters"]["max_connections"], "ParameterValue")?
                .parse::<u64>().map_err(runtime_error)?;
            if let Some(members) = selected["DBClusterMembers"].as_array() {
                let db = store.lock()?;
                for member in members
                    .iter()
                    .filter(|member| member["IsClusterWriter"] == false)
                {
                    let member = load(&db, ctx, "db", required(member, "DBInstanceIdentifier")?)?;
                    if member["DBInstanceStatus"] == "available" {
                        reader_ports.push(members::target_port(&selected, &member)?);
                    }
                }
                // An empty route fails immediately. Port zero keeps borrowers waiting
                // when readers exist but none can currently serve a connection.
                if reader_ports.is_empty() && members.iter().any(|m| m["IsClusterWriter"] == false) {
                    reader_ports.push(0);
                }
            }
            let vpc = if selected.get("DBClusterArn").is_some() {
                &selected["Local"]["SubnetGroup"]["VpcId"]
            } else {
                &selected["DBSubnetGroup"]["VpcId"]
            };
            if !vpc.is_null() && doc.get("VpcId").is_none() {
                doc["VpcId"] = vpc.clone();
            }
        }
    }
    let prefix = format!("proxy:{}:", required(&doc["Local"], "Id")?);
    let wanted = endpoints
        .iter()
        .map(|endpoint| {
            Ok(format!(
                "{prefix}{}:{id}",
                required(&endpoint["Local"], "Id")?
            ))
        })
        .collect::<Result<BTreeSet<_>, Error>>()?;
    let stale = runtime
        .relays
        .lock()
        .map_err(runtime_error)?
        .keys()
        .filter(|key| key.starts_with(&prefix) && !wanted.contains(*key))
        .cloned()
        .collect::<Vec<_>>();
    for key in stale {
        members::stop(runtime, &key).await?;
    }
    let percent = doc["Local"]["Pool"]["MaxConnectionsPercent"].as_u64().unwrap_or(100);
    let limit = (capacity * percent / 100).max(1);
    for endpoint in endpoints {
        let key = format!(
            "proxy:{}:{}:{id}",
            required(&doc["Local"], "Id")?,
            required(&endpoint["Local"], "Id")?
        );
        let target = if endpoint["TargetRole"] == "READ_ONLY" {
            reader_ports.clone()
        } else if port == 0 {
            Vec::new()
        } else {
            vec![port]
        };
        let address = required(&endpoint, "Endpoint")?
            .parse::<IpAddr>()
            .map_err(runtime_error)?;
        members::start(
            runtime,
            &json!({"Local":{"Id":key,"ProxyPrefix":prefix,"Limit":limit},"EngineFamily":doc["EngineFamily"],"Port":if doc["EngineFamily"] == "MYSQL" {3306} else {5432},"RequireTLS":doc["RequireTLS"],"ConnectionPoolConfig":doc["Local"]["Pool"],"IdleClientTimeout":doc["IdleClientTimeout"]}),
            address,
            target,
            true,
        )?;
    }
    doc["Status"] = json!("available");
    let db = store.lock()?;
    doc["Tags"] = load(&db, ctx, "db-proxy", required(&doc["Local"], "Id")?)?["Tags"].clone();
    save_proxy(&db, ctx, doc)
}
/// Move preregistered proxies in the same transaction as the committed blue/green cutover.
pub(super) fn retarget(db: &Connection, ctx: &Context, blue: &Value, green: &Value) -> Result<(), Error> {
    for mut doc in list(db, ctx, "db-proxy")? {
        if doc["Local"]["Target"]["Id"] != blue["Local"]["Id"] { continue; }
        let cluster = green.get("DBClusterArn").is_some();
        doc["Local"]["Target"] = json!({"Kind":if cluster {"cluster"}else{"db"},
            "Name":green[if cluster {"DBClusterIdentifier"}else{"DBInstanceIdentifier"}],
            "Id":green["Local"]["Id"],"Arn":green[if cluster {"DBClusterArn"}else{"DBInstanceArn"}]});
        doc["Local"]["CertificateReady"] = json!(false);
        doc["UpdatedDate"] = json!(chrono::Utc::now().to_rfc3339());
        save_proxy(db, ctx, &doc)?;
    }
    Ok(())
}
pub(super) async fn refresh_target(store: &Store, runtime: &Databases, ctx: &Context, target: &Value) -> Result<(), Error> {
    let rows = list(&*store.lock()?, ctx, "db-proxy")?;
    for mut doc in rows {
        if doc["Local"]["Target"]["Id"] == target["Local"]["Id"] {
            reconcile_one(store, runtime, ctx, &mut doc).await?;
        }
    }
    Ok(())
}

pub(super) async fn reconcile(store: &Store, runtime: &Databases) -> Result<(), Error> {
    let rows = {
        let db = store.lock()?;
        let mut query =
            db.prepare("SELECT account,region,document FROM rds_resources WHERE kind='db-proxy'")?;
        query
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    for (account, region, document) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let mut doc = serde_json::from_str(&document)?;
        if let Err(error) = reconcile_one(store, runtime, &ctx, &mut doc).await {
            tracing::warn!(%error,"RDS Proxy passthrough will retry");
        }
    }
    Ok(())
}

pub(super) async fn dispatch(
    store: &Store,
    runtime: &Databases,
    ctx: &Context,
    action: &str,
    input: &Value,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    no_filters(input)?;
    let _live = runtime.children.lock().await;
    blue_green::guarded(store,ctx,action,input)?;
    if action.ends_with("DBProxyEndpoint") || action == "DescribeDBProxyEndpoints" {
        return endpoints::dispatch(
            store,
            runtime,
            ctx,
            action,
            input,
            #[cfg(feature = "discovery")]
            services,
        )
        .await;
    }
    if action == "DescribeDBProxies" {
        let docs = if let Some(name) = text(input, "DBProxyName") {
            vec![proxy(&*store.lock()?, ctx, name)?]
        } else {
            list(&*store.lock()?, ctx, "db-proxy")?
        };
        return page(
            ctx,
            action,
            input,
            "DBProxies",
            docs.into_iter().map(public).collect(),
        );
    }
    if action == "CreateDBProxy" {
        if runtime.pglite.is_some() {
            return Err(Error::unsupported("RDS Proxy requires native PostgreSQL"));
        }
        if !runtime.bind.is_loopback() && !runtime.bind.is_unspecified() {
            return Err(Error::unsupported(
                "Local proxy endpoints require a loopback PostgreSQL bind",
            ));
        }
        let engine = required(input,"EngineFamily")?;
        if !matches!(engine, "POSTGRESQL" | "MYSQL") {
            return Err(Error::unsupported(
                "RDS Proxy engines other than PostgreSQL or MySQL",
            ));
        }
        let name = name(input, "DBProxyName")?;
        if name.len() > 63 {
            return Err(invalid("DBProxyName must be at most 63 characters"));
        }
        let proxies = list(&*store.lock()?, ctx, "db-proxy")?;
        if proxies
            .iter()
            .any(|doc| doc["DBProxyName"] == name)
            || list(&*store.lock()?, ctx, "db-proxy-endpoint")?
                .iter()
                .any(|doc| doc["DBProxyEndpointName"] == name)
        {
            return Err(Error::new(
                "DBProxyAlreadyExistsFault",
                "DB proxy or its default endpoint name already exists",
            ));
        }
        if proxies.len() >= MAX_PROXIES {
            return Err(Error::new(
                "DBProxyQuotaExceededFault",
                "The regional DB proxy quota has been reached",
            ));
        }
        for field in ["EndpointNetworkType", "TargetConnectionNetworkType"] {
            if text(input, field).is_some_and(|value| value != "IPV4") {
                return Err(Error::unsupported("IPv6 RDS Proxy endpoints"));
            }
        }
        let subnets = strings(input, "VpcSubnetIds")?;
        let groups = strings(input, "VpcSecurityGroupIds")?;
        let placement = endpoints::network(
            store,
            ctx,
            None,
            &subnets,
            &groups,
            #[cfg(feature = "discovery")]
            services,
        )
        .await?;
        let authentication = auth(input,engine)?;
        let id = format!("prx-{}", uuid::Uuid::new_v4().simple());
        let endpoint = endpoints::address(if engine == "MYSQL" {3306} else {5432})?;
        let now = chrono::Utc::now().to_rfc3339();
        let mut doc = json!({"DBProxyName":name,"DBProxyArn":arn(ctx,"db-proxy",&id),"Status":"creating","EngineFamily":engine,
            "RoleArn":required(input,"RoleArn")?,"VpcSubnetIds":subnets,"VpcSecurityGroupIds":groups,
            "Endpoint":endpoint,"Auth":authentication,"DefaultAuthScheme":"NONE","RequireTLS":clusters::boolean(input,"RequireTLS",false)?,
            "IdleClientTimeout":number(input,"IdleClientTimeout",1800,1,28800)?,"DebugLogging":clusters::boolean(input,"DebugLogging",false)?,
            "CreatedDate":now,"UpdatedDate":now,"EndpointNetworkType":"IPV4","TargetConnectionNetworkType":"IPV4","Tags":tags(input)?,
            "Local":{"Id":id,"EndpointArn":arn(ctx,"db-proxy-endpoint",&format!("prx-endpoint-{}",uuid::Uuid::new_v4().simple())),
                "TargetGroupArn":arn(ctx,"target-group",&format!("prx-tg-{}",uuid::Uuid::new_v4().simple())),
                "Pool":{"MaxConnectionsPercent":100,"MaxIdleConnectionsPercent":50,"ConnectionBorrowTimeout":120}}});
        if let Some((vpc, source)) = placement {
            doc["VpcId"] = json!(vpc);
            doc["Local"]["NetworkSource"] = json!(source);
        }
        save_proxy(&*store.lock()?, ctx, &doc)?;
        reconcile_one(store, runtime, ctx, &mut doc).await?;
        return Ok(json!({"DBProxy":public(doc)}));
    }
    let mut doc = proxy(&*store.lock()?, ctx, required(input, "DBProxyName")?)?;
    if text(input, "TargetGroupName").is_some_and(|name| name != "default") {
        return Err(Error::new(
            "DBProxyTargetGroupNotFoundFault",
            "Only the default target group exists",
        ));
    }
    match action {
        "DescribeDBProxyTargets" => {
            reconcile_one(store, runtime, ctx, &mut doc).await?;
            return page(
                ctx,
                action,
                input,
                "Targets",
                targets(&*store.lock()?, ctx, &doc)?,
            );
        }
        "DescribeDBProxyTargetGroups" => {
            return page(ctx, action, input, "TargetGroups", vec![group(&doc)]);
        }
        "ModifyDBProxy" => {
            let old_tls = doc["RequireTLS"].clone();
            for key in input.as_object().expect("query").keys() {
                if !matches!(
                    key.as_str(),
                    "Action"
                        | "Version"
                        | "DBProxyName"
                        | "NewDBProxyName"
                        | "RoleArn"
                        | "RequireTLS"
                        | "IdleClientTimeout"
                        | "DebugLogging"
                        | "DefaultAuthScheme"
                ) && !key.starts_with("Auth.")
                    && !key.starts_with("SecurityGroups.")
                {
                    return Err(Error::unsupported(&format!("RDS ModifyDBProxy {key}")));
                }
            }
            if input.get("NewDBProxyName").is_some() {
                let new = name(input, "NewDBProxyName")?;
                if new.len() > 63 {
                    return Err(invalid("DB proxy names must be at most 63 characters"));
                }
                if doc["DBProxyName"] != new
                    && list(&*store.lock()?, ctx, "db-proxy")?
                        .iter()
                        .any(|doc| doc["DBProxyName"] == new)
                {
                    return Err(Error::new(
                        "DBProxyAlreadyExistsFault",
                        "DB proxy already exists",
                    ));
                }
                doc["DBProxyName"] = json!(new);
            }
            if input
                .as_object()
                .expect("query")
                .keys()
                .any(|key| key.starts_with("Auth."))
            {
                doc["Auth"] = json!(auth(input, required(&doc,"EngineFamily")?)?);
            } else if text(input, "DefaultAuthScheme").is_some_and(|value| value != "NONE") {
                return Err(Error::unsupported("RDS Proxy IAM database authentication"));
            }
            if input
                .as_object()
                .expect("query")
                .keys()
                .any(|key| key.starts_with("SecurityGroups."))
            {
                let groups = strings(input, "SecurityGroups")?;
                #[cfg(feature = "discovery")]
                let prepared = network::prepare_proxy(
                    store,
                    ctx,
                    doc["Local"]["NetworkSource"].as_str(),
                    &[],
                    &groups,
                    services,
                )
                .await?;
                #[cfg(not(feature = "discovery"))]
                let prepared: Option<network::Prepared> = None;
                if doc["Local"]["NetworkSource"] == "ec2" && prepared.is_none() {
                    return Err(Error::new(
                        "ServiceDisabled",
                        "The proxy requires EC2 discovery",
                    ));
                }
                let db = store.lock()?;
                let available: bool = db.query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='ec2_resources')",
                    [],
                    |row| row.get(0),
                )?;
                if available || prepared.is_some() || doc["Local"]["NetworkSource"] == "local" {
                    for id in &groups {
                        if network::resource(&db, ctx, "security-group", id, prepared.as_ref())?["vpcId"]
                            != doc["VpcId"]
                        {
                            return Err(invalid("Proxy security groups must belong to its VPC"));
                        }
                    }
                }
                doc["VpcSecurityGroupIds"] = json!(groups);
            }
            if let Some(role) = text(input, "RoleArn") {
                doc["RoleArn"] = json!(role);
            }
            for field in ["RequireTLS", "DebugLogging"] {
                doc[field] = json!(clusters::boolean(
                    input,
                    field,
                    doc[field].as_bool().unwrap_or(false)
                )?);
            }
            doc["IdleClientTimeout"] = json!(number(
                input,
                "IdleClientTimeout",
                doc["IdleClientTimeout"].as_u64().expect("timeout"),
                1,
                28800
            )?);
            doc["UpdatedDate"] = json!(chrono::Utc::now().to_rfc3339());
            save_proxy(&*store.lock()?, ctx, &doc)?;
            if doc["RequireTLS"] != old_tls {
                stop(runtime, &doc).await?;
            }
            reconcile_one(store, runtime, ctx, &mut doc).await?;
            return Ok(json!({"DBProxy":public(doc)}));
        }
        "DeleteDBProxy" => {
            stop(runtime, &doc).await?;
            {
                let mut db = store.lock()?;
                let tx = db.transaction()?;
                tx.execute("DELETE FROM rds_resources WHERE account=?1 AND region=?2 AND kind='db-proxy-endpoint' AND json_extract(document,'$.Local.ProxyId')=?3",params![ctx.account,ctx.region,required(&doc["Local"],"Id")?])?;
                tx.execute("DELETE FROM rds_resources WHERE account=?1 AND region=?2 AND kind='db-proxy' AND name=?3",params![ctx.account,ctx.region,required(&doc["Local"],"Id")?])?;
                tx.commit()?;
            }
            doc["Status"] = json!("deleting");
            return Ok(json!({"DBProxy":public(doc)}));
        }
        "RegisterDBProxyTargets" | "DeregisterDBProxyTargets" => {
            let clusters = strings(input, "DBClusterIdentifiers")?;
            let instances = strings(input, "DBInstanceIdentifiers")?;
            if clusters.len() + instances.len() != 1 {
                return Err(invalid("Register one DB cluster or DB instance"));
            }
            let (kind, name) = if let Some(name) = clusters.first() {
                ("cluster", name)
            } else {
                ("db", &instances[0])
            };
            let name = name.to_lowercase();
            if action == "DeregisterDBProxyTargets" {
                if doc["Local"]["Target"]["Kind"] != kind || doc["Local"]["Target"]["Name"] != name
                {
                    return Err(Error::new(
                        "DBProxyTargetNotFoundFault",
                        "Database is not registered",
                    ));
                }
                stop(runtime, &doc).await?;
                doc["Local"]
                    .as_object_mut()
                    .expect("proxy state")
                    .remove("Target");
            } else {
                let selected = load(&*store.lock()?, ctx, kind, &name)?;
                if mysql::engine(&selected) != (doc["EngineFamily"] == "MYSQL") {
                    return Err(invalid("Proxy engine family must match the database engine"));
                }
                // AWS supports provisioned Aurora and Serverless v2, but not v1.
                if kind == "cluster" && selected["EngineMode"] == "serverless" {
                    return Err(Error::new("InvalidDBClusterStateFault", "RDS Proxy does not support Aurora Serverless v1 targets"));
                }
                if kind == "db" && read_replicas::is_replica(&selected) {
                    return Err(Error::new("InvalidDBInstanceState", "RDS Proxy requires a writer DB instance, not a read replica"));
                }
                if selected.get("DBClusterIdentifier").is_some() && kind == "db" {
                    return Err(invalid("Register Aurora using DBClusterIdentifiers"));
                }
                if kind == "db"
                    && endpoints::refresh(&*store.lock()?, ctx, &doc)?
                        .iter()
                        .any(|endpoint| endpoint["TargetRole"] == "READ_ONLY")
                {
                    return Err(Error::new(
                        "InvalidDBProxyStateFault",
                        "Read-only endpoints require an Aurora cluster target",
                    ));
                }
                let vpc = if kind == "cluster" {
                    &selected["Local"]["SubnetGroup"]["VpcId"]
                } else {
                    &selected["DBSubnetGroup"]["VpcId"]
                };
                if !vpc.is_null() && doc.get("VpcId").is_some() && &doc["VpcId"] != vpc {
                    return Err(invalid("Proxy and database must belong to the same VPC"));
                }
                if doc["Local"].get("Target").is_some()
                    && (doc["Local"]["Target"]["Id"] != selected["Local"]["Id"]
                        || doc["Local"]["Target"]["Kind"] != kind)
                {
                    return Err(Error::new(
                        "InvalidDBProxyStateFault",
                        "Deregister the current target before replacing it",
                    ));
                }
                doc["Local"]["Target"] = json!({"Kind":kind,"Name":name,"Id":selected["Local"]["Id"],
                    "Arn":selected[if kind=="cluster" {"DBClusterArn"} else {"DBInstanceArn"}]});
            }
            doc["Local"]["CertificateReady"] = json!(false);
            save_proxy(&*store.lock()?, ctx, &doc)?;
            reconcile_one(store, runtime, ctx, &mut doc).await?;
            return if action == "DeregisterDBProxyTargets" {
                Ok(json!({}))
            } else {
                Ok(json!({"DBProxyTargets":targets(&*store.lock()?,ctx,&doc)?}))
            };
        }
        "ModifyDBProxyTargetGroup" => {
            required(input, "TargetGroupName")?;
            if text(input, "NewName").is_some_and(|name| name != "default") {
                return Err(invalid("The default target group cannot be renamed"));
            }
            if input
                .as_object()
                .expect("query")
                .keys()
                .any(|key| key.starts_with("ConnectionPoolConfig.SessionPinningFilters."))
            {
                return Err(Error::unsupported("RDS Proxy session pooling"));
            }
            if input
                .get("ConnectionPoolConfig.MaxConnectionsPercent")
                .is_some()
                && input
                    .get("ConnectionPoolConfig.MaxIdleConnectionsPercent")
                    .is_none()
            {
                doc["Local"]["Pool"]["MaxIdleConnectionsPercent"] = json!(
                    number(
                        input,
                        "ConnectionPoolConfig.MaxConnectionsPercent",
                        100,
                        1,
                        100
                    )? / 2
                );
            }
            for (key, min, max) in [
                ("MaxConnectionsPercent", 1, 100),
                ("MaxIdleConnectionsPercent", 0, 100),
                ("ConnectionBorrowTimeout", 0, 3600),
            ] {
                doc["Local"]["Pool"][key] = json!(number(
                    input,
                    &format!("ConnectionPoolConfig.{key}"),
                    doc["Local"]["Pool"][key].as_u64().expect("pool setting"),
                    min,
                    max
                )?);
            }
            if doc["Local"]["Pool"]["MaxIdleConnectionsPercent"].as_u64()
                > doc["Local"]["Pool"]["MaxConnectionsPercent"].as_u64()
            {
                return Err(invalid(
                    "MaxIdleConnectionsPercent cannot exceed MaxConnectionsPercent",
                ));
            }
            if let Some(query) = text(input, "ConnectionPoolConfig.InitQuery") {
                if query.contains('\0') { return Err(invalid("InitQuery cannot contain a null character")); }
                doc["Local"]["Pool"]["InitQuery"] = json!(query);
            }
            doc["UpdatedDate"] = json!(chrono::Utc::now().to_rfc3339());
            save_proxy(&*store.lock()?, ctx, &doc)?;
            reconcile_one(store, runtime, ctx, &mut doc).await?;
            return Ok(json!({"DBProxyTargetGroup":group(&doc)}));
        }
        _ => return Err(Error::unsupported(action)),
    }
}
