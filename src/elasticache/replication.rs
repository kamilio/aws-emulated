//! Native Redis replication groups, stable endpoints, and recoverable role changes.
use super::{runtime::*, *};
use std::collections::HashMap;
use tokio::process::Child;

fn all_groups(store: &Store) -> Result<Vec<Value>, Error> {
    let db = store.lock()?;
    let mut stmt=db.prepare("SELECT document FROM elasticache_resources WHERE kind='replicationgroup' ORDER BY account,region,name")?;
    stmt.query_map([], |r| r.get::<_, String>(0))?
        .map(|r| Ok(serde_json::from_str(&r?)?))
        .collect()
}
fn save_group(store: &Store, group: &Value) -> Result<(), Error> {
    save(
        &*store.lock()?,
        &context(group)?,
        "replicationgroup",
        required(group, "ReplicationGroupId")?,
        group,
    )
}
pub(super) fn cluster_names(group: &Value) -> Result<Vec<String>, Error> {
    group["MemberClusters"]
        .as_array()
        .ok_or_else(|| Error::internal("Invalid replication group members"))?
        .iter()
        .map(|v| {
            v.as_str()
                .map(str::to_owned)
                .ok_or_else(|| Error::internal("Invalid cache cluster name"))
        })
        .collect()
}
pub(super) async fn info(caches: &Caches, doc: &Value) -> Result<BTreeMap<String, String>, Error> {
    let data = command(caches, doc, &["INFO".into(), "replication".into()]).await?;
    Ok(String::from_utf8_lossy(&data)
        .lines()
        .filter_map(|line| {
            line.split_once(':')
                .map(|(k, v)| (k.to_owned(), v.to_owned()))
        })
        .collect())
}
pub(super) async fn persisted(caches: &Caches, doc: &Value) -> Result<bool, Error> {
    let bytes = command(caches, doc, &["INFO".into(), "persistence".into()]).await?;
    let text = String::from_utf8_lossy(&bytes);
    let values: BTreeMap<_, _> = text
        .lines()
        .filter_map(|line| line.split_once(':'))
        .collect();
    Ok(values.get("aof_enabled") == Some(&"1")
        && values.get("aof_rewrite_in_progress") == Some(&"0")
        && values.get("aof_rewrite_scheduled") == Some(&"0")
        && values.get("aof_last_write_status") == Some(&"ok")
        && values.get("aof_last_bgrewrite_status") == Some(&"ok"))
}
pub(super) fn synced(info: &BTreeMap<String, String>) -> bool {
    info.get("role").is_some_and(|v| v == "slave")
        && info.get("master_link_status").is_some_and(|v| v == "up")
        && info
            .get("master_sync_in_progress")
            .is_some_and(|v| v == "0")
}
pub(super) async fn wait_synced(caches: &Caches, doc: &Value) -> Result<(), Error> {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        if synced(&info(caches, doc).await?) && persisted(caches, doc).await? {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(runtime_error(
                "Redis replica is still synchronizing after TLS migration",
            ));
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}
async fn bind_endpoints(caches: &Caches, group: &Value) -> Result<(), Error> {
    let arn = required(group, "ARN")?;
    let mut endpoints = caches.endpoints.lock().await;
    if !endpoints.contains_key(arn) {
        endpoints.insert(arn.into(), super::endpoints::Endpoints::bind(group).await?);
    }
    Ok(())
}
async fn close_connections(caches: &Caches, group: &Value) -> Result<(), Error> {
    if let Some(endpoints) = caches.endpoints.lock().await.get(required(group, "ARN")?) {
        endpoints.close_connections();
    }
    Ok(())
}

/// Persist the new primary before stopping the old process. Recovery reads this intent.
async fn select_primary(
    store: &Store,
    caches: &Caches,
    group: &mut Value,
    planned: bool,
) -> Result<(), Error> {
    let ctx = context(group)?;
    let current = required(&group["Local"], "Primary")?.to_owned();
    let primary = load(&*store.lock()?, &ctx, "cluster", &current)?;
    let offset = if planned {
        info(caches, &primary)
            .await?
            .get("master_repl_offset")
            .and_then(|v| v.parse::<u64>().ok())
            .ok_or_else(|| runtime_error("Cannot read primary replication offset"))?
    } else {
        0
    };
    let mut candidates = vec![];
    for name in cluster_names(group)? {
        if name == current {
            continue;
        }
        let doc = load(&*store.lock()?, &ctx, "cluster", &name)?;
        if doc["CacheClusterStatus"] != "available" {
            continue;
        }
        if let Ok(observed) = info(caches, &doc).await {
            let complete = observed.get("role").is_some_and(|v| v == "slave")
                && observed
                    .get("master_sync_in_progress")
                    .is_some_and(|v| v == "0")
                && observed
                    .get("master_replid")
                    .is_some_and(|v| v.bytes().any(|b| b != b'0'));
            let progress = observed
                .get("slave_repl_offset")
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0);
            if complete
                && progress >= offset
                && (!planned || synced(&observed))
                && persisted(caches, &doc).await?
            {
                candidates.push((progress, name));
            }
        }
    }
    candidates.sort();
    let Some((_, selected)) = candidates.pop() else {
        return Err(Error::new(
            "InvalidReplicationGroupState",
            "No synchronized replica is available for promotion",
        ));
    };
    if planned {
        group["Local"]["TestFailover"] = json!({"Shard":"0001","Primary":current});
    }
    group["Local"]["Primary"] = json!(selected);
    group["Local"]["PreviousPrimary"] = json!(current);
    group["Local"]["FailoverPending"] = json!(true);
    group["Status"] = json!("modifying");
    group["NodeGroups"][0]["Status"] = json!("modifying");
    roles(group)?;
    save_group(store, group)?;
    close_connections(caches, group).await
}
fn roles(group: &mut Value) -> Result<(), Error> {
    let primary = required(&group["Local"], "Primary")?.to_owned();
    for member in group["NodeGroups"][0]["NodeGroupMembers"]
        .as_array_mut()
        .ok_or_else(|| Error::internal("Invalid group members"))?
    {
        member["CurrentRole"] = json!(if member["CacheClusterId"] == primary {
            "primary"
        } else {
            "replica"
        });
    }
    let selected = text(&group["Local"], "SnapshottingClusterId")
        .filter(|name| {
            group["MemberClusters"]
                .as_array()
                .expect("members")
                .iter()
                .any(|member| member == *name)
        })
        .map(str::to_owned);
    if let Some(selected) = selected {
        group["SnapshottingClusterId"] = json!(selected);
    } else {
        group["Local"]
            .as_object_mut()
            .expect("local state")
            .remove("SnapshottingClusterId");
        group["SnapshottingClusterId"] = json!(primary);
    }
    Ok(())
}

pub(super) async fn reconcile(
    store: &Store,
    caches: &Caches,
    live: &mut HashMap<String, Child>,
) -> Result<(), Error> {
    for group in all_groups(store)? {
        let ctx = context(&group)?;
        let id = required(&group, "ReplicationGroupId")?.to_owned();
        if let Err(error) = reconcile_group(store, caches, live, group).await {
            if error.code != "CacheRuntimeError" {
                return Err(error);
            }
            let mut pending = load(&*store.lock()?, &ctx, "replicationgroup", &id)?;
            if pending["Status"] == "available" {
                pending["Status"] = json!("modifying");
                pending["NodeGroups"][0]["Status"] = json!("modifying");
                save_group(store, &pending)?;
            }
            if super::global::owns(&pending) { close_connections(caches,&pending).await?; }
            tracing::warn!(%error,%id,"Redis replication reconciliation will retry");
        }
    }
    super::rbac::finish_deletions(store)
}
async fn remove_clusters(
    store: &Store,
    caches: &Caches,
    live: &mut HashMap<String, Child>,
    ctx: &Context,
    names: Vec<String>,
) -> Result<(), Error> {
    for name in names {
        let doc = match load(&*store.lock()?, ctx, "cluster", &name) {
            Ok(v) => v,
            Err(e) if e.status == StatusCode::NOT_FOUND => continue,
            Err(e) => return Err(e),
        };
        caches.delete_cluster(store, live, &doc).await?;
    }
    Ok(())
}
fn removing(group: &Value) -> Vec<String> {
    group["Local"]["RemovingClusters"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|v| v.as_str().map(str::to_owned))
        .collect()
}

async fn reconcile_group(
    store: &Store,
    caches: &Caches,
    live: &mut HashMap<String, Child>,
    mut group: Value,
) -> Result<(), Error> {
    let ctx = context(&group)?;
    let names = cluster_names(&group)?;
    if group["Status"] == "deleting" {
        super::snapshots::finish_final(store, caches, live, &group).await?;
        let arn = required(&group, "ARN")?;
        caches
            .endpoints
            .lock()
            .await
            .retain(|key, _| key != arn && !key.starts_with(&format!("{arn}:")));
        remove_clusters(
            store,
            caches,
            live,
            &ctx,
            names.into_iter().chain(removing(&group)).collect(),
        )
        .await?;
        if let Some(name) = text(&group["Local"], "Serverless") {
            let db = store.lock()?;
            remove(&db, &ctx, "serverlesscache", name)?;
            remove(
                &db,
                &ctx,
                "subnetgroup",
                required(&group, "ReplicationGroupId")?,
            )?;
            caches
                .serverless_limits
                .lock()
                .map_err(runtime_error)?
                .remove(required(&group, "ARN")?);
        }
        remove(
            &*store.lock()?,
            &ctx,
            "replicationgroup",
            required(&group, "ReplicationGroupId")?,
        )?;
        return Ok(());
    }
    if group["Status"] == "create-failed" {
        let arn = required(&group, "ARN")?;
        caches
            .endpoints
            .lock()
            .await
            .retain(|key, _| key != arn && !key.starts_with(&format!("{arn}:")));
        for name in names {
            let mut doc = load(&*store.lock()?, &ctx, "cluster", &name)?;
            caches
                .transports
                .lock()
                .await
                .remove(required(&doc["Local"], "Id")?);
            if let Some(mut child) = live.remove(required(&doc["Local"], "Id")?) {
                stop_child(&mut child).await;
            }
            wait_previous(&caches.directory(&doc)?).await?;
            doc["CacheClusterStatus"] = json!("failed");
            doc["CacheNodes"][0]["CacheNodeStatus"] = json!("failed");
            save_cluster(store, &doc)?;
        }
        return Ok(());
    }
    if group["ClusterEnabled"] == true {
        return super::cluster::reconcile(store, caches, live, group).await;
    }
    bind_endpoints(caches, &group).await?;
    super::transport::reconcile(store, caches, live, &mut group).await?;
    super::auth::reconcile(store, caches, live, &mut group).await?;
    let current = required(&group["Local"], "Primary")?.to_owned();
    let primary = load(&*store.lock()?, &ctx, "cluster", &current)?;
    if names.len() > 1
        && primary["CacheClusterStatus"] == "failed"
        && group["AutomaticFailover"] == "enabled"
        && group["Local"].get("PreviousPrimary").is_none()
        && let Err(error) = select_primary(store, caches, &mut group, false).await
    {
        group["Status"] = json!("modifying");
        save_group(store, &group)?;
        close_connections(caches, &group).await?;
        tracing::warn!(%error,"Redis failover is waiting for a usable replica");
        return Ok(());
    }
    if let Some(previous) = text(&group["Local"], "PreviousPrimary").map(str::to_owned) {
        close_connections(caches, &group).await?;
        let mut old = load(&*store.lock()?, &ctx, "cluster", &previous)?;
        if let Some(mut child) = live.remove(required(&old["Local"], "Id")?) {
            stop_child(&mut child).await;
        }
        old["CacheClusterStatus"] = json!("rebooting");
        save_cluster(store, &old)?;
        group["Local"]
            .as_object_mut()
            .expect("local state")
            .remove("PreviousPrimary");
        save_group(store, &group)?;
    }
    let selected = required(&group["Local"], "Primary")?.to_owned();
    let mut primary = load(&*store.lock()?, &ctx, "cluster", &selected)?;
    if caches.start(store, live, &primary).await? {
        available(&mut primary);
        save_cluster(store, &primary)?;
    }
    let observed = info(caches, &primary).await?;
    let global_source=super::migration::upstream(&*store.lock()?,&ctx,&group)?;
    let mut global_ready=true;
    if let Some(source)=global_source {
        let endpoint=&source["CacheNodes"][0]["Endpoint"];
        let host=required(endpoint,"Address")?;
        let port=endpoint["Port"].to_string();
        if observed.get("master_host").is_none_or(|value|value!=host) || observed.get("master_port").is_none_or(|value|value!=&port) {
            command(caches,&primary,&["REPLICAOF".into(),host.into(),port]).await?;
            global_ready=false;
        } else { global_ready=synced(&observed) && persisted(caches,&primary).await?; }
    } else if observed.get("role").is_none_or(|v| v != "master") {
        command(caches,&primary,&["REPLICAOF".into(),"NO".into(),"ONE".into()]).await?;
    }
    if let Some(test) = group["Local"].get_mut("TestFailover")
        && test.get("Promoted").is_none()
    {
        test["Promoted"] = json!(selected);
        save_group(store, &group)?;
    }
    if super::global::owns(&group) && global_ready && observed.get("role").is_some_and(|role|role=="slave") {
        group["Local"]["GlobalSynced"]=primary["Local"]["Id"].clone();
        group["Local"].as_object_mut().unwrap().remove("GlobalNeedsRejoin");
    }
    let address = &primary["CacheNodes"][0]["Endpoint"];
    let primary_target = super::endpoints::address(address)?;
    let mut readers = vec![];
    let mut ready = global_ready;
    for name in &names {
        if name == &selected {
            continue;
        }
        let result: Result<_, Error> = async {
            let mut replica = load(&*store.lock()?, &ctx, "cluster", name)?;
            if caches.start(store, live, &replica).await? {
                available(&mut replica);
                save_cluster(store, &replica)?;
            }
            let mut observed = info(caches, &replica).await?;
            if observed.get("role").is_none_or(|v| v != "slave")
                || observed.get("master_host").map(String::as_str) != address["Address"].as_str()
                || observed.get("master_port").map(String::as_str)
                    != Some(address["Port"].to_string().as_str())
            {
                command(
                    caches,
                    &replica,
                    &[
                        "REPLICAOF".into(),
                        required(address, "Address")?.into(),
                        address["Port"].to_string(),
                    ],
                )
                .await?;
                observed = info(caches, &replica).await?;
            }
            if synced(&observed) && persisted(caches, &replica).await? {
                Ok(Some(super::endpoints::address(
                    &replica["CacheNodes"][0]["Endpoint"],
                )?))
            } else {
                Ok(None)
            }
        }
        .await;
        match result {
            Ok(Some(target)) => readers.push(target),
            Ok(None) => ready = false,
            Err(error) if error.code == "CacheRuntimeError" => {
                ready = false;
                tracing::warn!(%error,cluster=%name,"Replica reconciliation will retry");
            }
            Err(error) => return Err(error),
        }
    }
    if names.len() == 1 {
        readers.push(primary_target);
    }
    for name in &names {
        let doc = load(&*store.lock()?, &ctx, "cluster", name)?;
        if doc["Local"]["RestartRequired"] == true || doc["Local"]["MemoryUpdating"] == true {
            ready = false;
        }
    }
    if let Some(endpoints) = caches.endpoints.lock().await.get(required(&group, "ARN")?) {
        if group["Local"]["GlobalNeedsRejoin"]==true && !global_ready { endpoints.close_connections(); }
        else { endpoints.update(vec![primary_target], readers); }
    }
    super::rbac::reconcile(store, caches, live, &mut group).await?;
    remove_clusters(store, caches, live, &ctx, removing(&group)).await?;
    group["Local"]
        .as_object_mut()
        .expect("local state")
        .remove("RemovingClusters");
    super::migration::finish(caches,&primary,&mut group).await?;
    group["Status"] = json!(if super::migration::active(&group) {
        "migrating"
    } else if ready {
        "available"
    } else if group["Status"] == "creating" {
        "creating"
    } else {
        "modifying"
    });
    if group["Status"] == "available" {
        let local = group["Local"].as_object_mut().unwrap();
        local.remove("FailoverPending");
        local.remove("TestFailover");
    }
    group["NodeGroups"][0]["Status"] = group["Status"].clone();
    roles(&mut group)?;
    save_group(store, &group)?;
    Ok(())
}

pub(super) async fn dispatch(
    store: &Store,
    caches: &Caches,
    live: &mut HashMap<String, Child>,
    ctx: &Context,
    action: &str,
    input: &Value,
    prepared: Option<&network::Prepared>,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    match action {
        "CreateReplicationGroup" => {
            #[cfg(feature = "discovery")]
            let remote_role = role::selected(&*store.lock()?, services)?;
            #[cfg(not(feature = "discovery"))]
            let remote_role = false;
            let arns = members(input, "SnapshotArns")?;
            let (mut group, clusters, redistribute) = {
                let mut db = store.lock()?;
                let tx = db.transaction()?;
                let inherited=super::global::parameters::inherit(&tx,ctx,input)?;
                let input=&inherited;
                let (mut group, mut clusters) = create(&tx, ctx, input, prepared)?;
                super::rbac::create(&tx, ctx, &mut group, &mut clusters, input)?;
                super::global::attach(&tx, ctx, input, &mut group)?;
                let redistribute = cfg!(feature = "s3")
                    && !arns.is_empty()
                    && (arns.len() > 1 || group["NodeGroups"].as_array().is_some_and(|g| g.len() > 1));
                if remote_role {
                    #[cfg(feature = "discovery")]
                    role::prepare(&tx, ctx, &mut group)?;
                } else {
                    #[cfg(feature = "iam")]
                    crate::iam::ensure_service_linked_role(
                        &tx,
                        ctx,
                        "elasticache.amazonaws.com",
                        None,
                    )?;
                }
                if !remote_role && !redistribute {
                    for doc in &clusters {
                        save(&tx, ctx, "cluster", required(doc, "CacheClusterId")?, doc)?;
                    }
                    save(
                        &tx,
                        ctx,
                        "replicationgroup",
                        required(&group, "ReplicationGroupId")?,
                        &group,
                    )?;
                    super::snapshots::seed_s3(&tx, caches, ctx, input, &clusters[0])?;
                }
                tx.commit()?;
                (group, clusters, redistribute)
            };
            #[cfg(feature = "discovery")]
            if remote_role {
                role::acquire(ctx, &mut group, services).await?;
            }
            if remote_role || redistribute {
                #[cfg(feature = "s3")]
                let mut staged = if redistribute {
                    Some(super::redistribute::stage(store, caches, ctx, &group, &clusters, &arns).await?)
                } else {
                    None
                };
                let mut db = store.lock()?;
                let tx = db.transaction()?;
                network::recheck(&tx, ctx, prepared)?;
                absent(
                    &tx,
                    ctx,
                    "replicationgroup",
                    required(&group, "ReplicationGroupId")?,
                )?;
                if !redistribute {
                    super::snapshots::seed_s3(&tx, caches, ctx, input, &clusters[0])?;
                }
                for mut doc in clusters {
                    let name = required(&doc, "CacheClusterId")?.to_owned();
                    absent(&tx, ctx, "cluster", &name)?;
                    if remote_role {
                        doc["Local"]["ServiceRoleToken"] = group["Local"]["ServiceRoleToken"].clone();
                    }
                    save(&tx, ctx, "cluster", &name, &doc)?;
                }
                save(
                    &tx,
                    ctx,
                    "replicationgroup",
                    required(&group, "ReplicationGroupId")?,
                    &group,
                )?;
                tx.commit()?;
                #[cfg(feature = "s3")]
                if let Some(seed) = &mut staged {
                    seed.commit();
                }
            }
            let result = async {
                bind_endpoints(caches, &group).await?;
                for name in cluster_names(&group)? {
                    let mut doc = load(&*store.lock()?, ctx, "cluster", &name)?;
                    caches.start(store, live, &doc).await?;
                    available(&mut doc);
                    save_cluster(store, &doc)?;
                }
                reconcile_group(store, caches, live, group.clone()).await
            }
            .await;
            if let Err(error) = result {
                group["Status"] = json!("create-failed");
                group["NodeGroups"][0]["Status"] = json!("create-failed");
                save_group(store, &group)?;
                reconcile_group(store, caches, live, group).await?;
                return Err(error);
            }
            Ok(
                json!({"ReplicationGroup":public(load(&*store.lock()?,ctx,"replicationgroup",required(&group,"ReplicationGroupId")?)?)}),
            )
        }
        "DescribeReplicationGroups" => {
            let db = store.lock()?;
            let groups = if let Some(name) = text(input, "ReplicationGroupId") {
                vec![load(&db, ctx, "replicationgroup", &name.to_lowercase())?]
            } else {
                list(&db, ctx, "replicationgroup")?
            };
            page(
                ctx,
                action,
                input,
                "ReplicationGroups",
                groups
                    .into_iter()
                    .filter(|g| g["Local"].get("Serverless").is_none())
                    .map(public)
                    .collect(),
            )
        }
        "DeleteReplicationGroup" => {
            if boolean(input, "RetainPrimaryCluster", false)? {
                return Err(Error::unsupported(
                    "Replication group retained primary deletion",
                ));
            }
            let group = {
                let mut db = store.lock()?;
                let tx = db.transaction()?;
                let mut group = load(
                    &tx,
                    ctx,
                    "replicationgroup",
                    &required(input, "ReplicationGroupId")?.to_lowercase(),
                )?;
                let already_deleting = group["Status"] == "deleting";
                for name in cluster_names(&group)? {
                    if let Ok(doc) = load(&tx, ctx, "cluster", &name) {
                        if !already_deleting {
                            super::snapshots::guard_source(&tx, ctx, &doc)?;
                        }
                    }
                }
                super::snapshots::prepare_final(&tx, ctx, &mut group, input)?;
                group["Status"] = json!("deleting");
                group["NodeGroups"][0]["Status"] = json!("deleting");
                for name in cluster_names(&group)? {
                    if let Ok(mut doc) = load(&tx, ctx, "cluster", &name) {
                        doc["CacheClusterStatus"] = json!("deleting");
                        save(&tx, ctx, "cluster", &name, &doc)?;
                    }
                }
                save(
                    &tx,
                    ctx,
                    "replicationgroup",
                    required(&group, "ReplicationGroupId")?,
                    &group,
                )?;
                tx.commit()?;
                group
            };
            close_connections(caches, &group).await?;
            if let Err(error) = reconcile_group(store, caches, live, group.clone()).await {
                if error.code != "CacheRuntimeError" {
                    return Err(error);
                }
                tracing::warn!(%error,"Accepted group deletion will retry");
            }
            Ok(json!({"ReplicationGroup":public(group)}))
        }
        "TestFailover" => {
            if load(
                &*store.lock()?,
                ctx,
                "replicationgroup",
                required(input, "ReplicationGroupId")?,
            )?["ClusterEnabled"]
                == true
            {
                return super::cluster::test_failover(store, caches, live, ctx, input).await;
            }
            if required(input, "NodeGroupId")? != "0001" {
                return Err(Error::new(
                    "NodeGroupNotFoundFault",
                    "Node group 0001 is required",
                ));
            }
            let mut group = load(
                &*store.lock()?,
                ctx,
                "replicationgroup",
                &required(input, "ReplicationGroupId")?.to_lowercase(),
            )?;
            if group["AutomaticFailover"] != "enabled" || group["Status"] != "available" {
                return Err(Error::new(
                    "InvalidReplicationGroupState",
                    "Failover requires an available group with automatic failover enabled",
                ));
            }
            select_primary(store, caches, &mut group, true).await?;
            reconcile_group(store, caches, live, group.clone()).await?;
            Ok(
                json!({"ReplicationGroup":public(load(&*store.lock()?,ctx,"replicationgroup",required(&group,"ReplicationGroupId")?)?)}),
            )
        }
        "IncreaseReplicaCount" | "DecreaseReplicaCount" | "ModifyReplicationGroupShardConfiguration" => {
            let group = {
                let mut db = store.lock()?;
                let tx = db.transaction()?;
                let group = if action == "ModifyReplicationGroupShardConfiguration" {
                    super::resharding::change(&tx,ctx,input)?
                } else { super::scaling::change(&tx, ctx, action, input)? };
                tx.commit()?;
                group
            };
            if let Err(error) = reconcile_group(store, caches, live, group.clone()).await {
                if error.code != "CacheRuntimeError" {
                    return Err(error);
                }
                tracing::warn!(%error,"Accepted replica change will retry");
            }
            Ok(
                json!({"ReplicationGroup":public(load(&*store.lock()?,ctx,"replicationgroup",required(&group,"ReplicationGroupId")?)?)}),
            )
        }
        "ModifyReplicationGroup" => {
            let group = {
                let mut db = store.lock()?;
                let tx = db.transaction()?;
                let group = modify(&tx, ctx, input)?;
                tx.commit()?;
                group
            };
            caches.refresh(store, live).await?;
            if let Err(error) = reconcile_group(store, caches, live, group.clone()).await {
                if error.code != "CacheRuntimeError" {
                    return Err(error);
                }
                tracing::warn!(%error, "Accepted replication group update will retry");
            }
            Ok(
                json!({"ReplicationGroup":public(load(&*store.lock()?,ctx,"replicationgroup",required(&group,"ReplicationGroupId")?)?)}),
            )
        }
        _ => Err(Error::unsupported(action)),
    }
}
pub(super) fn create(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    prepared: Option<&network::Prepared>,
) -> Result<(Value, Vec<Value>), Error> {
    if super::cluster::requested(db, ctx, input)? {
        return super::cluster::create(db, ctx, input, prepared);
    }
    let id = name(input, "ReplicationGroupId")?;
    if id.len() > 40 {
        return Err(invalid("ReplicationGroupId must not exceed 40 characters"));
    }
    absent(db, ctx, "replicationgroup", &id)?;
    let description = description(input, "ReplicationGroupDescription")?;
    let count = text(input, "NumCacheClusters")
        .unwrap_or("1")
        .parse::<usize>()
        .ok()
        .filter(|v| (1..=6).contains(v))
        .ok_or_else(|| invalid("NumCacheClusters must be 1 to 6"))?;
    let failover = boolean(input, "AutomaticFailoverEnabled", false)?;
    let multi = boolean(input, "MultiAZEnabled", false)?;
    if (failover && count < 2) || (multi && !failover) {
        return Err(invalid(
            "Automatic failover requires replicas; Multi-AZ requires automatic failover",
        ));
    }
    let mut base = json!({"Engine":"redis","NumCacheNodes":"1"});
    for (key, value) in input
        .as_object()
        .ok_or_else(|| invalid("Expected Query fields"))?
    {
        match key.as_str() {
            "Action"
            | "Version"
            | "ReplicationGroupId"
            | "ReplicationGroupDescription"
            | "GlobalReplicationGroupId"
            | "NumCacheClusters"
            | "AutomaticFailoverEnabled"
            | "MultiAZEnabled" => {}
            "DataTieringEnabled" if value == "false" => {}
            "AtRestEncryptionEnabled" => {
                base[key] = value.clone();
            }
            "ClusterMode" if value == "disabled" => {}
            "Engine"
            | "EngineVersion"
            | "CacheNodeType"
            | "CacheParameterGroupName"
            | "NotificationTopicArn"
            | "CacheSubnetGroupName"
            | "Port"
            | "PreferredMaintenanceWindow"
            | "AutoMinorVersionUpgrade"
            | "SnapshotName"
            | "SnapshotRetentionLimit"
            | "SnapshotWindow"
            | "NetworkType"
            | "IpDiscovery"
            | "TransitEncryptionEnabled"
            | "TransitEncryptionMode"
            | "AuthToken" => {
                base[key] = value.clone();
            }
            "SecurityGroupIds" if value == "" => {}
            "CacheSecurityGroupNames" if value == "" => {}
            _ if key.starts_with("Tags.Tag.")
                || key.starts_with("SecurityGroupIds.SecurityGroupId.")
                || key.starts_with("CacheSecurityGroupNames.CacheSecurityGroupName.") =>
            {
                base[key] = value.clone();
            }
            _ if key.starts_with("SnapshotArns.SnapshotArn.") => {}
            _ if key.starts_with("PreferredCacheClusterAZs.AvailabilityZone.")
                || key.starts_with("UserGroupIds.member.") => {}
            _ => {
                return Err(Error::unsupported(&format!(
                    "ElastiCache CreateReplicationGroup {key}"
                )));
            }
        }
    }
    let mut zones = members(input, "PreferredCacheClusterAZs")?
        .into_values()
        .map(|v| required(&v, "Value").map(str::to_owned))
        .collect::<Result<Vec<_>, _>>()?;
    if !zones.is_empty() && zones.len() != count {
        return Err(invalid(
            "PreferredCacheClusterAZs must specify one zone per cache cluster",
        ));
    }
    if zones.is_empty() {
        let choices = if let Some(group) = text(&base, "CacheSubnetGroupName") {
            let group = load(db, ctx, "subnetgroup", &group.to_lowercase())?;
            group["Subnets"]
                .as_array()
                .expect("subnets")
                .iter()
                .map(|s| required(&s["SubnetAvailabilityZone"], "Name").map(str::to_owned))
                .collect::<Result<BTreeSet<_>, _>>()?
                .into_iter()
                .collect::<Vec<_>>()
        } else {
            vec![
                format!("{}a", ctx.region),
                format!("{}b", ctx.region),
                format!("{}c", ctx.region),
            ]
        };
        zones = (0..count)
            .map(|i| choices[i % choices.len()].clone())
            .collect();
    }
    if multi && zones.iter().collect::<BTreeSet<_>>().len() < 2 {
        return Err(invalid(
            "Multi-AZ requires cache nodes in at least two availability zones",
        ));
    }
    let mut clusters = vec![];
    let mut nodes = vec![];
    let mut documents = vec![];
    for (index, zone) in zones.into_iter().enumerate() {
        let cluster = format!("{id}-{:03}", index + 1);
        base["CacheClusterId"] = json!(cluster);
        base["PreferredAvailabilityZone"] = json!(zone);
        let mut doc = runtime::create(db, ctx, &base, prepared)?;
        doc["ReplicationGroupId"] = json!(id);
        nodes.push(json!({"CacheClusterId":cluster,"CacheNodeId":"0001","ReadEndpoint":doc["CacheNodes"][0]["Endpoint"],"PreferredAvailabilityZone":zone,"CurrentRole":if index==0{"primary"}else{"replica"}}));
        documents.push(doc);
        clusters.push(cluster);
    }
    let first = &documents[0];
    let port = first["CacheNodes"][0]["Endpoint"]["Port"]
        .as_u64()
        .expect("port") as u16;
    let primary = json!({"Address":allocate_address(port)?,"Port":port});
    let reader = json!({"Address":allocate_address(port)?,"Port":port});
    Ok((
        json!({"ReplicationGroupId":id,"Description":description,"ARN":arn(ctx,"replicationgroup",&id),"Status":"creating","PendingModifiedValues":{},"MemberClusters":clusters,"NodeGroups":[{"NodeGroupId":"0001","Status":"creating","PrimaryEndpoint":primary,"ReaderEndpoint":reader,"NodeGroupMembers":nodes}],"SnapshottingClusterId":clusters[0],"AutomaticFailover":if failover{"enabled"}else{"disabled"},"MultiAZ":if multi{"enabled"}else{"disabled"},"SnapshotRetentionLimit":first["SnapshotRetentionLimit"],"SnapshotWindow":first["SnapshotWindow"],"ClusterEnabled":false,"CacheNodeType":first["CacheNodeType"],"AuthTokenEnabled":first["AuthTokenEnabled"],"TransitEncryptionEnabled":first["TransitEncryptionEnabled"],"TransitEncryptionMode":first["TransitEncryptionMode"],"AtRestEncryptionEnabled":first["AtRestEncryptionEnabled"],"MemberClustersOutpostArns":[],"UserGroupIds":[],"LogDeliveryConfigurations":[],"ReplicationGroupCreateTime":chrono::Utc::now().to_rfc3339(),"DataTiering":"disabled","AutoMinorVersionUpgrade":first["AutoMinorVersionUpgrade"],"NetworkType":"ipv4","IpDiscovery":"ipv4","ClusterMode":"disabled","Engine":first["Engine"],"EngineVersion":first["EngineVersion"],"Tags":tags(input)?,"Local":{"Primary":clusters[0]}}),
        documents,
    ))
}
pub(super) fn modify(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let id = required(input, "ReplicationGroupId")?.to_lowercase();
    let mut group = load(db, ctx, "replicationgroup", &id)?;
    if group["Status"] != "available" {
        return Err(Error::new(
            "InvalidReplicationGroupState",
            "Group must be available",
        ));
    }
    if !boolean(input, "ApplyImmediately", false)?
        && input.as_object().expect("query").keys().any(|key| {
            matches!(
                key.as_str(),
                "AutomaticFailoverEnabled"
                    | "AuthToken"
                    | "AuthTokenUpdateStrategy"
                    | "RemoveUserGroups"
                    | "TransitEncryptionEnabled"
                    | "TransitEncryptionMode"
            ) || key.starts_with("UserGroupIdsToAdd.member.")
                || key.starts_with("UserGroupIdsToRemove.member.")
        })
    {
        return Err(Error::unsupported(
            "Deferred replication authentication, transport or failover updates; set ApplyImmediately=true",
        ));
    }
    let mut clusters = cluster_names(&group)?
        .into_iter()
        .map(|n| load(db, ctx, "cluster", &n))
        .collect::<Result<Vec<_>, _>>()?;
    super::runtime::update_classic_groups(db, ctx, input, &mut clusters)?;
    for doc in &mut clusters {
        super::events::configure(db, ctx, input, doc)?;
        super::engine::modify(db, ctx, doc, input)?;
    }
    if clusters
        .iter()
        .any(|doc| doc["CacheClusterStatus"] == "modifying")
    {
        group["Status"] = json!("modifying");
        group["NodeGroups"][0]["Status"] = json!("modifying");
    }
    for field in ["Engine", "EngineVersion", "CacheNodeType"] {
        group[field] = clusters[0][field].clone();
    }
    for (key, value) in input.as_object().expect("query") {
        match key.as_str() {
            "Action"
            | "Version"
            | "ReplicationGroupId"
            | "ApplyImmediately"
            | "NotificationTopicArn"
            | "NotificationTopicStatus"
            | "AuthToken"
            | "AuthTokenUpdateStrategy"
            | "RemoveUserGroups"
            | "TransitEncryptionEnabled"
            | "TransitEncryptionMode" => {}
            "CacheSecurityGroupNames" if value == "" => {}
            _ if key.starts_with("CacheSecurityGroupNames.CacheSecurityGroupName.") => {}
            _ if key.starts_with("UserGroupIdsToAdd.member.")
                || key.starts_with("UserGroupIdsToRemove.member.") => {}
            "ReplicationGroupDescription" => {
                group["Description"] = json!(description(input, key)?);
            }
            "AutomaticFailoverEnabled" => {
                group["AutomaticFailover"] = json!(if boolean(input, key, false)? {
                    "enabled"
                } else {
                    "disabled"
                });
            }
            "MultiAZEnabled" => {
                group["MultiAZ"] = json!(if boolean(input, key, false)? {
                    "enabled"
                } else {
                    "disabled"
                });
            }
            "CacheParameterGroupName" => {
                let name = required(input, key)?.to_lowercase();
                let parameters = load(db, ctx, "parametergroup", &name)?;
                for doc in &clusters {
                    if parameters["CacheParameterGroupFamily"]
                        != super::engine::family(
                            required(doc, "Engine")?,
                            required(doc, "EngineVersion")?,
                        )?
                    {
                        return Err(invalid(
                            "Parameter group family does not match the cache engine",
                        ));
                    }
                }
                for doc in &mut clusters {
                    doc["CacheParameterGroup"][key] = json!(name);
                    doc["CacheParameterGroup"]["ParameterApplyStatus"] = json!("applying");
                }
            }
            "PreferredMaintenanceWindow" | "SnapshotWindow" => {
                window(required(input, key)?, key == "PreferredMaintenanceWindow")?;
                for doc in &mut clusters {
                    doc[key] = value.clone();
                }
                if key == "SnapshotWindow" {
                    group[key] = value.clone();
                }
            }
            "AutoMinorVersionUpgrade" => {
                let value = boolean(input, key, true)?;
                group[key] = json!(value);
                for doc in &mut clusters {
                    doc[key] = json!(value);
                }
            }
            "Engine" | "EngineVersion" | "CacheNodeType" => {}
            "SnapshottingClusterId" => {
                let name = required(input, key)?.to_lowercase();
                load(db, ctx, "cluster", &name)?;
                if !clusters.iter().any(|doc| doc["CacheClusterId"] == name) {
                    return Err(invalid(
                        "SnapshottingClusterId must be a member of this replication group",
                    ));
                }
                group[key] = json!(name);
                group["Local"][key] = json!(name);
            }
            "SnapshotRetentionLimit" => {
                let days = super::automatic::retention(input, &group)?;
                group[key] = json!(days);
                for doc in &mut clusters {
                    doc[key] = json!(days);
                }
            }
            "ClusterMode" if value == &group["ClusterMode"] => {}
            "ClusterMode" if group["ClusterEnabled"] == true && value == "enabled" => {
                group["ClusterMode"] = value.clone();
            }
            _ => {
                return Err(Error::unsupported(&format!(
                    "ElastiCache ModifyReplicationGroup {key}"
                )));
            }
        }
    }
    if (input["AutomaticFailoverEnabled"] == "true" && clusters.len() < 2)
        || (group["MultiAZ"] == "enabled"
            && (group["AutomaticFailover"] != "enabled"
                || clusters
                    .iter()
                    .filter_map(|c| c["PreferredAvailabilityZone"].as_str())
                    .collect::<BTreeSet<_>>()
                    .len()
                    < 2))
    {
        return Err(invalid(
            "Automatic failover requires replicas; Multi-AZ requires enabled failover and multiple availability zones",
        ));
    }
    super::transport::modify(&mut group, &mut clusters, input)?;
    super::rbac::modify(db, ctx, &mut group, &mut clusters, input)?;
    super::auth::modify(&mut group, &mut clusters, input)?;
    for doc in clusters {
        save(db, ctx, "cluster", required(&doc, "CacheClusterId")?, &doc)?;
    }
    save(db, ctx, "replicationgroup", &id, &group)?;
    Ok(group)
}
