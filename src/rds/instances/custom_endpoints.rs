//! Aurora custom endpoints select existing member listeners; PostgreSQL owns SQL.
use super::*;

fn strings(input: &Value, key: &str) -> Result<Vec<String>, Error> {
    members(input, key)?
        .into_values()
        .map(|v| required(&v, "Value").map(str::to_lowercase))
        .collect()
}
fn supplied(input: &Value, key: &str) -> bool {
    input
        .as_object()
        .expect("query")
        .keys()
        .any(|field| field == key || field.starts_with(&format!("{key}.")))
}
fn save_endpoint(db: &Connection, ctx: &Context, doc: &Value) -> Result<(), Error> {
    save(
        db,
        ctx,
        "cluster-endpoint",
        required(doc, "DBClusterEndpointIdentifier")?,
        doc,
    )
}
fn endpoint_name(input: &Value) -> Result<String, Error> {
    let name = name(input, "DBClusterEndpointIdentifier")?;
    if name.len() > 63 {
        return Err(invalid(
            "DBClusterEndpointIdentifier cannot exceed 63 characters",
        ));
    }
    Ok(name)
}
fn configure(
    db: &Connection,
    ctx: &Context,
    cluster: &Value,
    doc: &mut Value,
    input: &Value,
) -> Result<(), Error> {
    let role =
        text(input, "EndpointType").unwrap_or(doc["CustomEndpointType"].as_str().unwrap_or("ANY"));
    if !matches!(role, "READER" | "ANY") {
        return Err(invalid("Custom EndpointType must be READER or ANY"));
    }
    doc["CustomEndpointType"] = json!(role);
    let static_members = strings(input, "StaticMembers")?;
    let excluded = strings(input, "ExcludedMembers")?;
    if !static_members.is_empty() && !excluded.is_empty() {
        return Err(Error::new(
            "InvalidParameterCombination",
            "Choose StaticMembers or ExcludedMembers",
        ));
    }
    if supplied(input, "StaticMembers") || supplied(input, "ExcludedMembers") {
        doc["Local"]["Static"] = json!(!static_members.is_empty());
        doc["StaticMembers"] = json!(static_members);
        doc["ExcludedMembers"] = json!(excluded);
    }
    for field in ["StaticMembers", "ExcludedMembers"] {
        let selected = doc[field].as_array().expect("membership list");
        if selected
            .iter()
            .filter_map(Value::as_str)
            .collect::<BTreeSet<_>>()
            .len()
            != selected.len()
        {
            return Err(invalid("Endpoint members must be distinct"));
        }
        for name in selected {
            let member =
                load(db, ctx, "db", name.as_str().expect("member name")).map_err(|mut error| {
                    if error.code == "DBInstanceNotFound" {
                        error.code = "DBInstanceNotFoundFault".into();
                    }
                    error
                })?;
            if member["Local"]["ClusterId"] != cluster["Local"]["Id"] {
                return Err(Error::new(
                    "InvalidDBInstanceStateFault",
                    "Endpoint members must belong to this cluster",
                ));
            }
            if member["DBInstanceStatus"] != "available" {
                return Err(Error::new(
                    "InvalidDBInstanceStateFault",
                    "Endpoint members must be available",
                ));
            }
            if field == "StaticMembers"
                && doc["CustomEndpointType"] == "READER"
                && readers::writer(cluster, &member)
            {
                return Err(Error::new(
                    "InvalidDBInstanceStateFault",
                    "A READER custom endpoint cannot include the writer",
                ));
            }
        }
    }
    Ok(())
}

pub(super) fn remove_member(
    db: &Connection,
    ctx: &Context,
    cluster: &Value,
    member: &str,
) -> Result<(), Error> {
    for mut doc in list(db, ctx, "cluster-endpoint")?
        .into_iter()
        .filter(|doc| &doc["Local"]["ClusterId"] == cluster)
    {
        let mut changed = false;
        for field in ["StaticMembers", "ExcludedMembers"] {
            let names = doc[field].as_array_mut().expect("members");
            let count = names.len();
            names.retain(|name| name != member);
            changed |= names.len() != count;
        }
        if changed {
            save_endpoint(db, ctx, &doc)?;
        }
    }
    Ok(())
}
fn relay_id(cluster: &Value, endpoint: &Value) -> Result<String, Error> {
    Ok(format!(
        "custom:{}:{}",
        required(&cluster["Local"], "Id")?,
        required(&endpoint["Local"], "Id")?
    ))
}
pub(super) async fn stop(runtime: &Databases, cluster: &Value) -> Result<(), Error> {
    let prefix = format!("custom:{}:", required(&cluster["Local"], "Id")?);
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
pub(super) async fn reconcile_cluster(
    store: &Store,
    runtime: &Databases,
    ctx: &Context,
    cluster: &Value,
) -> Result<(), Error> {
    let (endpoints, instances) = {
        let db = store.lock()?;
        (
            list(&db, ctx, "cluster-endpoint")?
                .into_iter()
                .filter(|doc| doc["Local"]["ClusterId"] == cluster["Local"]["Id"])
                .collect::<Vec<_>>(),
            list(&db, ctx, "db")?,
        )
    };
    for mut doc in endpoints {
        let before = doc.clone();
        let key = relay_id(cluster, &doc)?;
        if cluster["Status"] == "available" {
            if doc["Local"]["CertificateReady"] != true {
                runtime.reload(cluster).await?;
                readers::reload(runtime, cluster).await?;
                doc["Local"]["CertificateReady"] = json!(true);
            }
            let mut ports = vec![];
            for instance in &instances {
                if instance["Local"]["ClusterId"] != cluster["Local"]["Id"]
                    || instance["DBInstanceStatus"] != "available"
                {
                    continue;
                }
                let name = &instance["DBInstanceIdentifier"];
                if doc["Local"]["Static"] == true
                    && !doc["StaticMembers"]
                        .as_array()
                        .expect("static members")
                        .contains(name)
                {
                    continue;
                }
                if doc["ExcludedMembers"]
                    .as_array()
                    .expect("excluded members")
                    .contains(name)
                {
                    continue;
                }
                if doc["CustomEndpointType"] == "READER" && readers::writer(cluster, instance) {
                    continue;
                }
                ports.push(members::target_port(cluster, instance)?);
            }
            doc["Status"] = json!(if ports.is_empty() {
                "inactive"
            } else {
                "available"
            });
            members::start(
                runtime,
                &json!({"Engine":cluster["Engine"],"Local":{"Id":key},"Port":cluster["Port"]}),
                required(&doc, "Endpoint")?
                    .parse::<IpAddr>()
                    .map_err(runtime_error)?,
                ports,
                true,
            )?;
        } else {
            members::stop(runtime, &key).await?;
            doc["Status"] = json!("inactive");
        }
        if doc != before {
            let db = store.lock()?;
            doc["Tags"] = load(
                &db,
                ctx,
                "cluster-endpoint",
                required(&doc, "DBClusterEndpointIdentifier")?,
            )?["Tags"]
                .clone();
            save_endpoint(&db, ctx, &doc)?;
        }
    }
    Ok(())
}
pub(super) async fn reconcile(store: &Store, runtime: &Databases) -> Result<(), Error> {
    let rows = {
        let db = store.lock()?;
        let mut q = db.prepare("SELECT DISTINCT account,region,json_extract(document,'$.DBClusterIdentifier') FROM rds_resources WHERE kind='cluster-endpoint'")?;
        q.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for (account, region, name) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let cluster = load(&*store.lock()?, &ctx, "cluster", &name)?;
        if let Err(error) = reconcile_cluster(store, runtime, &ctx, &cluster).await {
            tracing::warn!(%error,"Aurora custom endpoint reconciliation will retry");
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
) -> Result<Value, Error> {
    no_filters(input)?;
    let _live = runtime.children.lock().await;
    blue_green::guarded(store,ctx,action,input)?;
    if runtime.pglite.is_some() || !runtime.bind.is_loopback() && !runtime.bind.is_unspecified() {
        return Err(Error::unsupported(
            "Custom endpoints require native PostgreSQL on a local loopback bind",
        ));
    }
    let name = endpoint_name(input)?;
    let creating = action == "CreateDBClusterEndpoint";
    let (mut cluster, mut doc) = {
        let db = store.lock()?;
        if creating {
            absent(&db, ctx, "cluster-endpoint", &name)?;
            let cluster = load(
                &db,
                ctx,
                "cluster",
                &clusters::cluster_name(ctx, required(input, "DBClusterIdentifier")?)?,
            )?;
            if list(&db, ctx, "cluster-endpoint")?
                .iter()
                .filter(|doc| doc["Local"]["ClusterId"] == cluster["Local"]["Id"])
                .count()
                >= 5
            {
                return Err(Error::new(
                    "DBClusterEndpointQuotaExceededFault",
                    "A cluster can have at most five custom endpoints",
                ));
            }
            let port = cluster["Port"].as_u64().ok_or_else(|| runtime_error("Missing cluster port"))? as u16;
            let address = (0..256)
                .find_map(|_| {
                    let bytes = uuid::Uuid::new_v4().into_bytes();
                    let address =
                        std::net::Ipv4Addr::new(127, bytes[0].max(1), bytes[1], bytes[2].max(1));
                    TcpListener::bind((address, port))
                        .is_ok()
                        .then(|| address.to_string())
                })
                .ok_or_else(|| {
                    runtime_error("Could not allocate an IPv4 loopback endpoint for Aurora")
                })?;
            let id = uuid::Uuid::new_v4().to_string();
            let doc = json!({"DBClusterEndpointIdentifier":name,"DBClusterIdentifier":cluster["DBClusterIdentifier"],
                "DBClusterEndpointResourceIdentifier":format!("cluster-endpoint-{id}"),"DBClusterEndpointArn":arn(ctx,"cluster-endpoint",&name),
                "Endpoint":address,"Status":"creating","EndpointType":"CUSTOM","CustomEndpointType":required(input,"EndpointType")?,
                "StaticMembers":[],"ExcludedMembers":[],"Tags":tags(input)?,"Local":{"Id":id,"ClusterId":cluster["Local"]["Id"],"Static":false}});
            (cluster, doc)
        } else {
            let doc = load(&db, ctx, "cluster-endpoint", &name)?;
            let cluster = load(&db, ctx, "cluster", required(&doc, "DBClusterIdentifier")?)?;
            if doc["Local"]["ClusterId"] != cluster["Local"]["Id"] {
                return Err(Error::new(
                    "InvalidDBClusterEndpointStateFault",
                    "The original cluster was replaced",
                ));
            }
            (cluster, doc)
        }
    };
    if cluster["Status"] != "available"
        && !(action == "DeleteDBClusterEndpoint" && cluster["Status"] == "stopped")
    {
        return Err(Error::new(
            "InvalidDBClusterStateFault",
            "Cluster must be available",
        ));
    }
    for key in input.as_object().expect("query").keys() {
        let field = key.split('.').next().expect("field");
        if matches!(field, "Action" | "Version" | "DBClusterEndpointIdentifier")
            || creating && matches!(field, "DBClusterIdentifier" | "Tags")
            || action != "DeleteDBClusterEndpoint"
                && matches!(field, "EndpointType" | "StaticMembers" | "ExcludedMembers")
        {
            continue;
        }
        return Err(Error::unsupported(&format!("RDS {action} {key}")));
    }
    {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        if action == "DeleteDBClusterEndpoint" {
            tx.execute("DELETE FROM rds_resources WHERE account=?1 AND region=?2 AND kind='cluster-endpoint' AND name=?3",params![ctx.account,ctx.region,name])?;
        } else {
            configure(&tx, ctx, &cluster, &mut doc, input)?;
            save_endpoint(&tx, ctx, &doc)?;
        }
        let hosts = list(&tx, ctx, "cluster-endpoint")?
            .into_iter()
            .filter(|endpoint| endpoint["Local"]["ClusterId"] == cluster["Local"]["Id"])
            .map(|endpoint| endpoint["Endpoint"].clone())
            .collect::<Vec<_>>();
        cluster["CustomEndpoints"] = json!(hosts);
        cluster["Local"]["CustomEndpointHosts"] = cluster["CustomEndpoints"].clone();
        save(
            &tx,
            ctx,
            "cluster",
            required(&cluster, "DBClusterIdentifier")?,
            &cluster,
        )?;
        tx.commit()?;
    }
    if action == "DeleteDBClusterEndpoint" {
        members::stop(runtime, &relay_id(&cluster, &doc)?).await?;
        doc["Status"] = json!("deleting");
        Ok(public(doc))
    } else {
        reconcile_cluster(store, runtime, ctx, &cluster).await?;
        Ok(public(load(
            &*store.lock()?,
            ctx,
            "cluster-endpoint",
            &name,
        )?))
    }
}
