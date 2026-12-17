//! Global datastore membership reuses regional groups and native replication links.
use super::{runtime::*, *};
use std::collections::HashMap;
use tokio::process::Child;
pub(super) mod parameters;
mod resharding;
const KIND: &str = "globalreplicationgroup";
fn state(message: &str) -> Error {
    Error::new("InvalidGlobalReplicationGroupState", message)
}
pub(super) fn find(db: &Connection, ctx: &Context, id: &str) -> Result<(Context, Value), Error> {
    let row=db.query_row("SELECT region,document FROM elasticache_resources WHERE account=?1 AND kind=?2 AND name=?3",params![ctx.account,KIND,id],|row|Ok((row.get::<_,String>(0)?,row.get::<_,String>(1)?))).optional()?
        .ok_or_else(||Error::new("GlobalReplicationGroupNotFoundFault","Global replication group does not exist"))?;
    let mut home = ctx.clone();
    home.region = row.0;
    let doc: Value = serde_json::from_str(&row.1)?;
    if home.partition() != ctx.partition() {
        return Err(Error::new(
            "GlobalReplicationGroupNotFoundFault",
            "Global replication group does not exist",
        ));
    }
    Ok((home, doc))
}
fn members(db: &Connection, ctx: &Context, id: &str) -> Result<Vec<Value>, Error> {
    let mut stmt=db.prepare("SELECT document FROM elasticache_resources WHERE account=?1 AND kind='replicationgroup' AND json_extract(document,'$.Local.Global')=?2 ORDER BY region,name")?;
    stmt.query_map(params![ctx.account, id], |r| r.get::<_, String>(0))?
        .map(|r| Ok(serde_json::from_str(&r?)?))
        .collect()
}
fn node_type(value: &str) -> Result<(), Error> {
    let mut parts = value.split('.');
    let prefix = parts.next();
    let family = parts.next();
    let size = parts.next();
    if prefix != Some("cache")
        || !matches!(
            family,
            Some(
                "m5" | "m6g"
                    | "m7g"
                    | "m8g"
                    | "r5"
                    | "r6g"
                    | "r6gd"
                    | "r7g"
                    | "r7gd"
                    | "r8g"
                    | "r8gd"
                    | "c7gn"
                    | "c8gn"
            )
        )
        || size.is_none_or(|size| !size.ends_with("large"))
        || parts.next().is_some()
    {
        return Err(invalid(
            "Global datastores require a supported M5/M6g/M7g/M8g, R5/R6/R7/R8 or C7gn/C8gn node family, size large or greater",
        ));
    }
    Ok(())
}
fn supported(group: &Value) -> Result<(), Error> {
    node_type(required(group, "CacheNodeType")?)?;
    if group["TransitEncryptionEnabled"] == true
        || group["AuthTokenEnabled"] == true
        || group["UserGroupIds"]
            .as_array()
            .is_some_and(|v| !v.is_empty())
        || group["Local"].get("Serverless").is_some()
    {
        return Err(Error::unsupported(
            "Native global replication currently requires provisioned groups without TLS, AUTH or RBAC",
        ));
    }
    Ok(())
}
fn primary(db: &Connection, global: &Value, ctx: &Context) -> Result<(Context, Value), Error> {
    let mut source = ctx.clone();
    source.region = required(&global["Local"], "PrimaryRegion")?.to_owned();
    Ok((
        source.clone(),
        load(
            db,
            &source,
            "replicationgroup",
            required(&global["Local"], "Primary")?,
        )?,
    ))
}
pub(super) fn source(
    db: &Connection,
    ctx: &Context,
    group: &Value,
) -> Result<Option<Value>, Error> {
    let Some(id) = text(&group["Local"], "Global") else {
        return Ok(None);
    };
    let (_, global) = find(db, ctx, id)?;
    let (owner, primary) = primary(db, &global, ctx)?;
    if primary["ARN"] == group["ARN"] {
        return Ok(None);
    }
    Ok(Some(load(
        db,
        &owner,
        "cluster",
        required(&primary["Local"], "Primary")?,
    )?))
}
pub(super) fn prepare(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    for field in [
        "PrimaryClusterId",
        "AutomaticFailoverEnabled",
        "NumNodeGroups",
        "CacheParameterGroupName",
        "CacheNodeType",
        "Engine",
        "EngineVersion",
        "AtRestEncryptionEnabled",
        "SnapshotName",
    ] {
        if input.get(field).is_some() {
            return Err(invalid(format!(
                "Global secondary {field} is inherited from its primary and must be omitted"
            )));
        }
    }
    let id = required(input, "GlobalReplicationGroupId")?;
    let (_, global) = find(db, ctx, id)?;
    let (_, primary) = primary(db, &global, ctx)?;
    if primary["ClusterEnabled"] == true {
        return Err(Error::unsupported("Cross-region native cluster-mode replication is not supported; no secondary has been created"));
    }
    if members(db, ctx, id)?
        .iter()
        .any(|group| context(group).is_ok_and(|owner| owner.region == ctx.region))
    {
        return Err(state(
            "A global datastore can have only one replication group per Region",
        ));
    }
    if members(db, ctx, id)?.len() >= 3 {
        return Err(state(
            "A global datastore supports one primary and up to two secondary Regions",
        ));
    }
    let mut input = input.clone();
    input["AutomaticFailoverEnabled"] = json!(if primary["AutomaticFailover"] == "enabled" {
        "true"
    } else {
        "false"
    });
    if input.get("NumCacheClusters").is_none() {
        input["NumCacheClusters"] = json!(
            primary["MemberClusters"]
                .as_array()
                .map_or(1, Vec::len)
                .to_string()
        );
    }
    for field in [
        "Engine",
        "EngineVersion",
        "CacheNodeType",
        "AtRestEncryptionEnabled",
    ] {
        input[field] = if primary[field].is_boolean() {
            json!(primary[field].to_string())
        } else {
            primary[field].clone()
        };
    }
    Ok(input)
}
pub(super) fn attach(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    group: &mut Value,
) -> Result<(), Error> {
    let Some(id) = text(input, "GlobalReplicationGroupId") else {
        return Ok(());
    };
    let (_, global) = find(db, ctx, id)?;
    let (_, source) = primary(db, &global, ctx)?;
    for field in [
        "Engine",
        "EngineVersion",
        "CacheNodeType",
        "AtRestEncryptionEnabled",
        "AutomaticFailover",
    ] {
        if group[field] != source[field] {
            return Err(state(
                "Global primary configuration changed while creating the secondary; retry creation",
            ));
        }
    }
    let existing = members(db, ctx, id)?;
    if existing.len() >= 3
        || existing
            .iter()
            .any(|member| context(member).is_ok_and(|owner| owner.region == ctx.region))
    {
        return Err(state(
            "Global datastore membership changed while creating the secondary",
        ));
    }
    supported(group)?;
    if source["ClusterEnabled"] == true || group["ClusterEnabled"] == true {
        return Err(Error::unsupported("Cross-region native cluster-mode replication is not supported"));
    }
    group["Local"]["Global"] = json!(id);
    group["GlobalReplicationGroupInfo"] =
        json!({"GlobalReplicationGroupId":id,"GlobalReplicationGroupMemberRole":"SECONDARY"});
    Ok(())
}
fn view(db: &Connection, ctx: &Context, mut global: Value, details: bool) -> Result<Value, Error> {
    let groups = members(db, ctx, required(&global, "GlobalReplicationGroupId")?)?;
    if global["ClusterEnabled"] == true {
        let (_, primary) = primary(db,&global,ctx)?;
        global["GlobalNodeGroups"]=json!(primary["NodeGroups"].as_array().expect("shards").iter().map(|shard|
            json!({"GlobalNodeGroupId":shard["NodeGroupId"],"Slots":shard["Slots"]})).collect::<Vec<_>>());
    }
    let available = groups.iter().all(|group| group["Status"] == "available");
    global["Status"] = json!(if available { "available" } else { "modifying" });
    if details {
        global["Members"]=Value::Array(groups.iter().map(|group|{
            json!({"ReplicationGroupId":group["ReplicationGroupId"],"ReplicationGroupRegion":context(group).expect("group scope").region,
                "Role":group["GlobalReplicationGroupInfo"]["GlobalReplicationGroupMemberRole"],"AutomaticFailover":group["AutomaticFailover"],
                "Status":if group["Status"]=="available"{"associated"}else{"associating"}})
        }).collect());
    }
    Ok(public(global))
}
pub(super) fn owns(group: &Value) -> bool {
    group["Local"].get("Global").is_some()
}

pub(super) async fn dispatch(
    store: &Store,
    caches: &Caches,
    live: &mut HashMap<String, Child>,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let resolved;
    let input = if action == "ModifyGlobalReplicationGroup"
        && (input.get("Engine").is_some() || input.get("EngineVersion").is_some())
    {
        let mut target = {
            let db = store.lock()?;
            let (_, global) = find(&db, ctx, required(input, "GlobalReplicationGroupId")?)?;
            primary(&db, &global, ctx)?.1
        };
        if let Some(engine) = input.get("Engine") {
            if target["Engine"] != *engine {
                target.as_object_mut().unwrap().remove("EngineVersion");
            }
            target["Engine"] = engine.clone();
        }
        if let Some(version) = input.get("EngineVersion") {
            target["EngineVersion"] = version.clone();
        }
        let runtime = caches.engine(&target).await?;
        resolved = {
            let mut request = input.clone();
            request["Engine"] = json!(runtime.engine);
            request["EngineVersion"] = json!(runtime.version);
            request
        };
        &resolved
    } else {
        input
    };
    if action == "DescribeGlobalReplicationGroups" {
        let db = store.lock()?;
        let docs = if let Some(id) = text(input, "GlobalReplicationGroupId") {
            vec![find(&db, ctx, id)?.1]
        } else {
            let mut stmt=db.prepare("SELECT document FROM elasticache_resources WHERE account=?1 AND kind=?2 ORDER BY name")?;
            stmt.query_map(params![ctx.account, KIND], |r| r.get::<_, String>(0))?
                .map(|r| Ok(serde_json::from_str(&r?)?))
                .collect::<Result<Vec<Value>, Error>>()?
        };
        let details = boolean(input, "ShowMemberInfo", false)?;
        return page(
            ctx,
            action,
            input,
            "GlobalReplicationGroups",
            docs.into_iter()
                .filter(|doc| {
                    doc["ARN"]
                        .as_str()
                        .is_some_and(|arn| arn.starts_with(&format!("arn:{}:", ctx.partition())))
                })
                .map(|doc| view(&db, ctx, doc, details))
                .collect::<Result<Vec<_>, _>>()?,
        );
    }
    if matches!(
        action,
        "IncreaseNodeGroupsInGlobalReplicationGroup"
            | "DecreaseNodeGroupsInGlobalReplicationGroup"
            | "RebalanceSlotsInGlobalReplicationGroup"
    ) {
        let result = {
            let mut db=store.lock()?;
            let tx=db.transaction()?;
            let (_,global)=find(&tx,ctx,required(input,"GlobalReplicationGroupId")?)?;
            resharding::change(&tx,ctx,&global,action,input)?;
            let result=view(&tx,ctx,global,true)?;
            tx.commit()?;
            result
        };
        super::replication::reconcile(store,caches,live).await?;
        return Ok(json!({"GlobalReplicationGroup":result}));
    }
    let mut retire = None;
    if action == "FailoverGlobalReplicationGroup" {
        let (source, target, initialized) = {
            let db = store.lock()?;
            let (_, global) = find(&db, ctx, required(input, "GlobalReplicationGroupId")?)?;
            let (owner, source_group) = primary(&db, &global, ctx)?;
            let source = load(
                &db,
                &owner,
                "cluster",
                required(&source_group["Local"], "Primary")?,
            )?;
            let mut owner = ctx.clone();
            owner.region = required(input, "PrimaryRegion")?.into();
            let group = load(
                &db,
                &owner,
                "replicationgroup",
                required(input, "PrimaryReplicationGroupId")?,
            )?;
            if group["Local"]["Global"] != global["GlobalReplicationGroupId"]
                || group["GlobalReplicationGroupInfo"]["GlobalReplicationGroupMemberRole"]
                    != "SECONDARY"
                || !matches!(group["Status"].as_str(), Some("available" | "modifying"))
            {
                return Err(state(
                    "Failover target must be an initialized secondary member",
                ));
            }
            let target = load(
                &db,
                &owner,
                "cluster",
                required(&group["Local"], "Primary")?,
            )?;
            let initialized = group["Local"]["GlobalSynced"] == target["Local"]["Id"]
                && group["Local"]["GlobalNeedsRejoin"] != true;
            (source, target, initialized)
        };
        let observed = super::replication::info(caches, &target).await?;
        if !initialized
            || observed.get("role").is_none_or(|role| role != "slave")
            || observed
                .get("master_sync_in_progress")
                .is_none_or(|value| value != "0")
            || !super::replication::persisted(caches, &target).await?
        {
            return Err(state(
                "Secondary must have completed and persisted an initial synchronization",
            ));
        }
        match super::replication::info(caches, &source).await {
            Ok(source_info) => {
                let offset = source_info
                    .get("master_repl_offset")
                    .and_then(|v| v.parse::<u64>().ok())
                    .unwrap_or(u64::MAX);
                if !super::replication::synced(&observed)
                    || observed
                        .get("slave_repl_offset")
                        .and_then(|v| v.parse::<u64>().ok())
                        .is_none_or(|value| value < offset)
                {
                    return Err(state(
                        "Secondary has not caught up with the primary replication offset",
                    ));
                }
            }
            Err(error) if error.code == "CacheRuntimeError" => {}
            Err(error) => return Err(error),
        }
        retire = Some(source);
    }
    let mut promote = None;
    let result = {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let (home, mut global) = if action == "CreateGlobalReplicationGroup" {
            let suffix = required(input, "GlobalReplicationGroupIdSuffix")?;
            if suffix.is_empty()
                || suffix.len() > 20
                || !suffix.as_bytes()[0].is_ascii_alphabetic()
                || suffix.ends_with('-')
                || suffix.contains("--")
                || !suffix
                    .bytes()
                    .all(|v| v.is_ascii_alphanumeric() || v == b'-')
            {
                return Err(invalid("Invalid global replication group suffix"));
            }
            let mut group = load(
                &tx,
                ctx,
                "replicationgroup",
                required(input, "PrimaryReplicationGroupId")?,
            )?;
            supported(&group)?;
            let prefix = match ctx.region.as_str() {
                "us-east-2" => "fpkhr",
                "us-east-1" => "ldgnf",
                "us-west-1" => "virxk",
                "us-west-2" => "sgaui",
                "ca-central-1" => "bxodz",
                "ap-south-1" => "erpgt",
                "ap-northeast-1" => "quwsw",
                "ap-northeast-2" => "lfqnh",
                "ap-northeast-3" => "nlapn",
                "ap-southeast-1" => "vlqxn",
                "ap-southeast-2" => "vbgxd",
                "eu-central-1" => "iudkw",
                "eu-west-1" => "gxeiz",
                "eu-west-2" => "okuqm",
                "eu-west-3" => "fgjhi",
                "sa-east-1" => "juxlw",
                "cn-north-1" => "emvgo",
                "cn-northwest-1" => "ckbem",
                "ap-east-1" => "knjmp",
                "us-gov-west-1" => "sgwui",
                _ => {
                    return Err(Error::unsupported(
                        "Global datastore Region prefix not in the documented native catalog",
                    ));
                }
            };
            let id = format!("{prefix}-{}", suffix.to_ascii_lowercase());
            if tx.query_row("SELECT EXISTS(SELECT 1 FROM elasticache_resources WHERE account=?1 AND kind=?2 AND name=?3)",params![ctx.account,KIND,id],|row|row.get::<_,bool>(0))? {
                return Err(Error::new("GlobalReplicationGroupAlreadyExistsFault","Global replication group already exists"));
            }
            if group["Status"] != "available" || owns(&group) {
                return Err(state(
                    "Primary must be available and not associated with a global datastore",
                ));
            }
            let parameter_template = parameters::template(&tx, ctx, &group)?;
            parameters::bind(&tx, ctx, &id, &group, &parameter_template)?;
            group["Local"]["Global"] = json!(id);
            group["GlobalReplicationGroupInfo"] =
                json!({"GlobalReplicationGroupId":id,"GlobalReplicationGroupMemberRole":"PRIMARY"});
            save(
                &tx,
                ctx,
                "replicationgroup",
                required(&group, "ReplicationGroupId")?,
                &group,
            )?;
            (
                ctx.clone(),
                json!({"GlobalReplicationGroupId":id,"GlobalReplicationGroupDescription":text(input,"GlobalReplicationGroupDescription").unwrap_or(""),
                "Status":"available","CacheNodeType":group["CacheNodeType"],"Engine":group["Engine"],"EngineVersion":group["EngineVersion"],
                "ClusterEnabled":group["ClusterEnabled"],"AuthTokenEnabled":false,"TransitEncryptionEnabled":false,"AtRestEncryptionEnabled":group["AtRestEncryptionEnabled"],
                "ARN":format!("arn:{}:elasticache::{}:globalreplicationgroup:{id}",ctx.partition(),ctx.account),"Tags":tags(input)?,"Local":{"Primary":group["ReplicationGroupId"],"PrimaryRegion":ctx.region}}),
            )
        } else {
            find(&tx, ctx, required(input, "GlobalReplicationGroupId")?)?
        };
        let id = required(&global, "GlobalReplicationGroupId")?.to_owned();
        match action {
            "CreateGlobalReplicationGroup" => {}
            "ModifyGlobalReplicationGroup" => {
                if let Some(node) = text(input, "CacheNodeType") {
                    node_type(node)?;
                }
                if !boolean(input, "ApplyImmediately", false)? {
                    return Err(Error::unsupported("Deferred global datastore changes"));
                }
                let mut regional = json!({"ApplyImmediately":"true"});
                for (key, value) in input.as_object().expect("query") {
                    match key.as_str() {
                        "Action" | "Version" | "GlobalReplicationGroupId" | "ApplyImmediately" => {}
                        "GlobalReplicationGroupDescription" => global[key] = value.clone(),
                        "CacheNodeType"
                        | "Engine"
                        | "EngineVersion"
                        | "CacheParameterGroupName"
                        | "AutomaticFailoverEnabled" => regional[key] = value.clone(),
                        _ => {
                            return Err(Error::unsupported(&format!(
                                "Global datastore modification {key}"
                            )));
                        }
                    }
                }
                let (_, source_group) = primary(&tx, &global, ctx)?;
                let source_owner = context(&source_group)?;
                let previous_template = parameters::template(&tx, &source_owner, &source_group)?;
                let mut parameter_template =
                    if let Some(name) = text(input, "CacheParameterGroupName") {
                        load(&tx, ctx, "parametergroup", name)?
                    } else {
                        parameters::template(&tx, &source_owner, &source_group)?
                    };
                if input.get("Engine").is_some() || input.get("EngineVersion").is_some() {
                    let engine = text(input, "Engine").unwrap_or(required(&global, "Engine")?);
                    let version =
                        text(input, "EngineVersion").unwrap_or(required(&global, "EngineVersion")?);
                    let family = super::engine::family(engine, version)?;
                    if input.get("CacheParameterGroupName").is_some() {
                        if parameter_template["CacheParameterGroupFamily"] != family {
                            return Err(invalid(
                                "Supply a parameter group matching the target engine family",
                            ));
                        }
                        for (name, value) in previous_template["Parameters"]
                            .as_object()
                            .into_iter()
                            .flatten()
                        {
                            if value["ChangeType"] == "requires-reboot"
                                && parameter_template["Parameters"][name]["ParameterValue"]
                                    != value["ParameterValue"]
                            {
                                return Err(invalid(
                                    "Static parameters must match during a global engine migration",
                                ));
                            }
                        }
                    } else {
                        if global["Engine"] == "redis"
                            && engine == "valkey"
                            && previous_template["Local"]["GlobalCustom"] == true
                        {
                            return Err(invalid(
                                "A custom Valkey parameter template is required to migrate custom global Redis parameters",
                            ));
                        }
                        parameter_template["CacheParameterGroupFamily"] = json!(family);
                    }
                }
                if regional.as_object().unwrap().len() > 1 {
                    for group in members(&tx, ctx, &id)? {
                        let owner = context(&group)?;
                        regional["ReplicationGroupId"] = group["ReplicationGroupId"].clone();
                        regional["CacheParameterGroupName"] = json!(parameters::bind(
                            &tx,
                            &owner,
                            &id,
                            &group,
                            &parameter_template
                        )?);
                        let group = super::replication::modify(&tx, &owner, &regional)?;
                        for field in ["Engine", "EngineVersion", "CacheNodeType"] {
                            global[field] = group[field].clone();
                        }
                    }
                }
            }
            "DisassociateGlobalReplicationGroup" => {
                let mut member = ctx.clone();
                member.region = required(input, "ReplicationGroupRegion")?.into();
                let mut group = load(
                    &tx,
                    &member,
                    "replicationgroup",
                    required(input, "ReplicationGroupId")?,
                )?;
                if group["Local"]["Global"] != id
                    || group["GlobalReplicationGroupInfo"]["GlobalReplicationGroupMemberRole"]
                        != "SECONDARY"
                {
                    return Err(state("Only a secondary member can be disassociated"));
                }
                parameters::detach(&tx, &member, &group)?;
                group["Local"].as_object_mut().unwrap().remove("Global");
                group
                    .as_object_mut()
                    .unwrap()
                    .remove("GlobalReplicationGroupInfo");
                group["Status"] = json!("modifying");
                save(
                    &tx,
                    &member,
                    "replicationgroup",
                    required(&group, "ReplicationGroupId")?,
                    &group,
                )?;
            }
            "FailoverGlobalReplicationGroup" => {
                let mut target = ctx.clone();
                target.region = required(input, "PrimaryRegion")?.into();
                let group = load(
                    &tx,
                    &target,
                    "replicationgroup",
                    required(input, "PrimaryReplicationGroupId")?,
                )?;
                if group["Local"]["Global"] != id
                    || group["GlobalReplicationGroupInfo"]["GlobalReplicationGroupMemberRole"]
                        != "SECONDARY"
                    || !matches!(group["Status"].as_str(), Some("available" | "modifying"))
                {
                    return Err(state(
                        "Failover target must be an available secondary member",
                    ));
                }
                promote = Some(load(
                    &tx,
                    &target,
                    "cluster",
                    required(&group["Local"], "Primary")?,
                )?);
                global["Local"]["Primary"] = group["ReplicationGroupId"].clone();
                global["Local"]["PrimaryRegion"] = json!(target.region);
                for mut member in members(&tx, ctx, &id)? {
                    let owner = context(&member)?;
                    member["GlobalReplicationGroupInfo"]["GlobalReplicationGroupMemberRole"] =
                        json!(if member["ARN"] == group["ARN"] {
                            "PRIMARY"
                        } else {
                            "SECONDARY"
                        });
                    member["Status"] = json!("modifying");
                    member["Local"]["GlobalNeedsRejoin"] = json!(member["ARN"] != group["ARN"]);
                    save(
                        &tx,
                        &owner,
                        "replicationgroup",
                        required(&member, "ReplicationGroupId")?,
                        &member,
                    )?;
                }
            }
            "DeleteGlobalReplicationGroup" => {
                if !boolean(input, "RetainPrimaryReplicationGroup", false)? {
                    return Err(invalid("RetainPrimaryReplicationGroup must be true"));
                }
                if members(&tx, ctx, &id)?.len() != 1 {
                    return Err(state(
                        "Disassociate secondary members before deleting a global datastore",
                    ));
                }
                let (owner, mut group) = primary(&tx, &global, ctx)?;
                parameters::detach(&tx, &owner, &group)?;
                group["Local"].as_object_mut().unwrap().remove("Global");
                group
                    .as_object_mut()
                    .unwrap()
                    .remove("GlobalReplicationGroupInfo");
                save(
                    &tx,
                    &owner,
                    "replicationgroup",
                    required(&group, "ReplicationGroupId")?,
                    &group,
                )?;
                remove(&tx, &home, KIND, &id)?;
            }
            _ => return Err(Error::unsupported(action)),
        }
        if action != "DeleteGlobalReplicationGroup" {
            save(&tx, &home, KIND, &id, &global)?;
        }
        let result = view(&tx, ctx, global, true)?;
        tx.commit()?;
        result
    };
    if let Some(previous) = retire {
        // The new role intent is durable. Stop the former writer before exposing its replacement.
        let owner = context(&previous)?;
        let group = load(
            &*store.lock()?,
            &owner,
            "replicationgroup",
            required(&previous, "ReplicationGroupId")?,
        )?;
        if let Some(endpoints) = caches.endpoints.lock().await.get(required(&group, "ARN")?) {
            endpoints.close_connections();
        }
        if let Some(mut child) = live.remove(required(&previous["Local"], "Id")?) {
            child
                .kill()
                .await
                .map_err(|error| runtime_error(error.to_string()))?;
        }
    }
    if let Some(primary) = promote {
        command(
            caches,
            &primary,
            &["REPLICAOF".into(), "NO".into(), "ONE".into()],
        )
        .await?;
    }
    super::replication::reconcile(store, caches, live).await?;
    Ok(json!({"GlobalReplicationGroup":result}))
}
