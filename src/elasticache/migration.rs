//! Online migration is native replication between emulator-owned, plain local nodes.
//! The journal lives on the target group; source identity is never inferred after restart.
use super::{runtime::*, *};
use std::collections::HashMap;
use tokio::process::Child;

fn state(message: &str) -> Error {
    Error::new("InvalidReplicationGroupState", message)
}
pub(super) fn active(group: &Value) -> bool {
    group["Local"].get("Migration").is_some()
}
fn plain(doc: &Value) -> Result<(), Error> {
    if doc["TransitEncryptionEnabled"] == true
        || doc["AuthTokenEnabled"] == true
        || doc["Local"].get("Rbac").is_some()
        || doc["Local"].get("Shard").is_some()
    {
        return Err(Error::unsupported(
            "Online migration currently requires plain, non-cluster-mode native nodes without AUTH/RBAC",
        ));
    }
    Ok(())
}
pub(super) fn source(
    db: &Connection,
    ctx: &Context,
    group: &Value,
) -> Result<Option<Value>, Error> {
    let Some(migration) = group["Local"].get("Migration") else {
        return Ok(None);
    };
    if migration["Phase"] == "completing" {
        return Ok(None);
    }
    let source = load(db, ctx, "cluster", required(migration, "Source")?).map_err(|_| {
        runtime_error("Migration source is unavailable; use Force to abort without synchronizing")
    })?;
    if source["Local"]["Id"] != migration["SourceIdentity"] {
        return Err(runtime_error(
            "Migration source identity changed; refusing to attach to a replacement node",
        ));
    }
    Ok(Some(source))
}
pub(super) fn upstream(
    db: &Connection,
    ctx: &Context,
    group: &Value,
) -> Result<Option<Value>, Error> {
    if active(group) {
        source(db, ctx, group)
    } else {
        super::global::source(db, ctx, group)
    }
}
pub(super) fn guard(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<(), Error> {
    if !matches!(
        action,
        "DeleteCacheCluster"
            | "ModifyCacheCluster"
            | "DeleteReplicationGroup"
            | "ModifyReplicationGroup"
            | "TestFailover"
            | "IncreaseReplicaCount"
            | "DecreaseReplicaCount"
            | "ModifyReplicationGroupShardConfiguration"
    ) {
        return Ok(());
    }
    let cluster = text(input, "CacheClusterId");
    let group = text(input, "ReplicationGroupId");
    let mut statement=db.prepare("SELECT document FROM elasticache_resources WHERE account=?1 AND region=?2 AND kind='replicationgroup' AND json_type(document,'$.Local.Migration')='object'")?;
    let rows = statement.query_map(params![ctx.account, ctx.region], |row| {
        row.get::<_, String>(0)
    })?;
    for row in rows {
        let target: Value = serde_json::from_str(&row?)?;
        let Some(migration) = target["Local"].get("Migration") else {
            continue;
        };
        if group
            .is_some_and(|id| target["ReplicationGroupId"] == id || migration["SourceGroup"] == id)
            || cluster.is_some_and(|id| {
                migration["Source"] == id
                    || target["MemberClusters"]
                        .as_array()
                        .is_some_and(|v| v.iter().any(|v| v == id))
            })
        {
            return Err(state(
                "Complete or abort the migration before modifying its source or target topology",
            ));
        }
    }
    Ok(())
}
fn resolve_source(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    target: &Value,
) -> Result<Value, Error> {
    let entries = members(input, "CustomerNodeEndpointList")?;
    if entries.len() != 1 {
        return Err(invalid(
            "CustomerNodeEndpointList must contain exactly one emulator-owned endpoint",
        ));
    }
    let endpoint = entries.into_values().next().unwrap();
    let address = required(&endpoint, "Address")?;
    let port = required(&endpoint, "Port")?
        .parse::<u16>()
        .ok()
        .filter(|p| *p > 0)
        .ok_or_else(|| invalid("Invalid source Port"))?;
    let matches = |v: &Value| v["Address"] == address && v["Port"].as_u64() == Some(port as u64);
    let mut candidate = list(db, ctx, "cluster")?
        .into_iter()
        .find(|v| matches(&v["CacheNodes"][0]["Endpoint"]));
    if candidate.is_none() {
        for group in list(db, ctx, "replicationgroup")? {
            if matches(&group["NodeGroups"][0]["PrimaryEndpoint"]) {
                candidate = Some(load(
                    db,
                    ctx,
                    "cluster",
                    required(&group["Local"], "Primary")?,
                )?);
                break;
            }
        }
    }
    let source=candidate.ok_or_else(||Error::unsupported("Migration source must be an emulator-owned native endpoint in this account and Region; external endpoints are not contacted"))?;
    if target["MemberClusters"]
        .as_array()
        .unwrap()
        .iter()
        .any(|id| id == &source["CacheClusterId"])
    {
        return Err(invalid("Migration source cannot be a target member"));
    }
    if source["CacheClusterStatus"] != "available" {
        return Err(Error::new(
            "InvalidCacheClusterState",
            "Migration source is not available",
        ));
    }
    plain(&source)?;
    if let Some(group) = text(&source, "ReplicationGroupId") {
        let group = load(db, ctx, "replicationgroup", group)?;
        if active(&group)
            || super::global::owns(&group)
            || group["Local"].get("Serverless").is_some()
        {
            return Err(state(
                "Source cannot belong to another migration, global datastore or serverless cache",
            ));
        }
    }
    Ok(source)
}
async fn empty_target(caches: &Caches, primary: &Value) -> Result<(), Error> {
    let keys = command(caches, primary, &["INFO".into(), "keyspace".into()]).await?;
    if String::from_utf8_lossy(&keys)
        .lines()
        .any(|s| s.starts_with("db") && s.contains(":keys="))
    {
        return Err(Error::new(
            "InvalidCacheClusterState",
            "Migration target must be empty in every logical database",
        ));
    }
    Ok(())
}
pub(super) async fn finish(
    caches: &Caches,
    primary: &Value,
    group: &mut Value,
) -> Result<(), Error> {
    if group["Local"]["Migration"]["Phase"] == "completing"
        && super::replication::info(caches, primary)
            .await?
            .get("role")
            .is_some_and(|v| v == "master")
        && super::replication::persisted(caches, primary).await?
    {
        group["Local"].as_object_mut().unwrap().remove("Migration");
    }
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
    if input.get("ServerlessCacheName").is_some() {
        return Err(Error::unsupported("Serverless cache online migration"));
    }
    for key in ["AutoCutover", "ClearTargetCacheData"] {
        if input.get(key).is_some() {
            return Err(Error::unsupported(&format!(
                "Replication-group migration {key}"
            )));
        }
    }
    let id = required(input, "ReplicationGroupId")?;
    let mut group = load(&*store.lock()?, ctx, "replicationgroup", id)?;
    if group["ClusterEnabled"] == true
        || super::global::owns(&group)
        || group["AutomaticFailover"] == "enabled"
    {
        return Err(Error::unsupported(
            "Online migration requires cluster mode and automatic failover disabled and no global datastore",
        ));
    }
    let primary = load(
        &*store.lock()?,
        ctx,
        "cluster",
        required(&group["Local"], "Primary")?,
    )?;
    plain(&primary)?;
    if action == "CompleteMigration" {
        if !active(&group) {
            return Err(Error::new(
                "ReplicationGroupNotUnderMigrationFault",
                "Replication group is not under migration",
            ));
        }
        let force = boolean(input, "Force", false)?;
        if !force && group["Local"]["Migration"]["Phase"] != "completing" {
            let source = source(&*store.lock()?, ctx, &group)?
                .ok_or_else(|| state("Migration source unavailable"))?;
            let upstream = super::replication::info(caches, &source).await?;
            let barrier = upstream
                .get("master_repl_offset")
                .and_then(|v| v.parse::<u64>().ok())
                .ok_or_else(|| runtime_error("Missing source replication offset"))?;
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
            loop {
                let observed = super::replication::info(caches, &primary).await?;
                if super::replication::synced(&observed)
                    && observed
                        .get("slave_repl_offset")
                        .and_then(|v| v.parse::<u64>().ok())
                        .is_some_and(|offset| offset >= barrier)
                    && super::replication::persisted(caches, &primary).await?
                {
                    break;
                }
                if tokio::time::Instant::now() >= deadline {
                    return Err(state(
                        "Migration has not durably reached the source offset; retry CompleteMigration or use Force to abort",
                    ));
                }
                tokio::time::sleep(std::time::Duration::from_millis(40)).await;
            }
        }
        group["Local"]["Migration"]["Phase"] = json!("completing");
        save(&*store.lock()?, ctx, "replicationgroup", id, &group)?;
        // Durable intent above makes recovery detach, never restore the upstream link.
        command(
            caches,
            &primary,
            &["REPLICAOF".into(), "NO".into(), "ONE".into()],
        )
        .await?;
        super::replication::reconcile(store, caches, live).await?;
        return Ok(
            json!({"ReplicationGroup":public(load(&*store.lock()?,ctx,"replicationgroup",id)?)}),
        );
    }
    if active(&group) {
        return Err(Error::new(
            "ReplicationGroupAlreadyUnderMigrationFault",
            "Replication group is already under migration",
        ));
    }
    if group["Status"] != "available" {
        return Err(state("Migration target must be available"));
    }
    guard(
        &*store.lock()?,
        ctx,
        "ModifyReplicationGroup",
        &json!({"ReplicationGroupId":id}),
    )?;
    let source = resolve_source(&*store.lock()?, ctx, input, &group)?;
    super::engine::compatible(&source, &primary)?;
    let source_info = super::replication::info(caches, &source).await?;
    if source_info.get("role").is_none_or(|v| v != "master") {
        return Err(state("Migration source must be a native primary"));
    }
    empty_target(caches, &primary).await?;
    if action == "TestMigration" {
        command(caches, &primary, &["PING".into()]).await?;
        return Ok(json!({"ReplicationGroup":public(group)}));
    }
    // Pause writes while checking every database, so an accepted target write
    // cannot race the empty-target check and get replaced by the initial sync.
    command(
        caches,
        &primary,
        &[
            "CLIENT".into(),
            "PAUSE".into(),
            "5000".into(),
            "WRITE".into(),
        ],
    )
    .await?;
    group["Local"]["Migration"] = json!({"Source":source["CacheClusterId"],"SourceIdentity":source["Local"]["Id"],"SourceGroup":source.get("ReplicationGroupId"),"Phase":"copying"});
    group["Status"] = json!("migrating");
    group["NodeGroups"][0]["Status"] = json!("migrating");
    let admission = async {
        empty_target(caches, &primary).await?;
        save(&*store.lock()?, ctx, "replicationgroup", id, &group)
    }
    .await;
    if let Err(error) = admission {
        let _ = command(caches, &primary, &["CLIENT".into(), "UNPAUSE".into()]).await;
        return Err(error);
    }
    let endpoint = &source["CacheNodes"][0]["Endpoint"];
    if let Err(error) = command(
        caches,
        &primary,
        &[
            "REPLICAOF".into(),
            required(endpoint, "Address")?.into(),
            endpoint["Port"].to_string(),
        ],
    )
    .await
    {
        tracing::warn!(%error,"Accepted migration will retry native replication attachment");
    } else {
        command(caches, &primary, &["CLIENT".into(), "UNPAUSE".into()]).await?;
    }
    Ok(json!({"ReplicationGroup":public(group)}))
}
