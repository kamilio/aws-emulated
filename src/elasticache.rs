//! Persistent ElastiCache configuration and native Redis cache clusters.
use crate::{Context, Error, Store};
use axum::http::StatusCode;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
mod auth;
mod automatic;
mod client;
mod cluster;
mod endpoints;
mod engine;
mod events;
mod iam;
mod network;
mod node_types;
mod rbac;
mod replication;
mod migration;
mod reserved;
mod global;
#[cfg(feature = "discovery")]
mod role;
mod runtime;
mod scaling;
mod resharding;
mod serverless;
mod serverless_migration;
mod snapshots;
#[cfg(feature = "s3")]
mod redistribute;
mod transport;
mod updates;
pub use runtime::{Caches, dispatch, dispatch_discovered};
mod protocol;
pub use protocol::{respond, router};

/// Handle configuration operations; cluster execution uses `dispatch` and `Caches`.
pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    handle_checked(store, ctx, action, input, None)
}

/// Resolve subnet references through their independently owned EC2 service.
#[cfg(feature = "discovery")]
pub async fn handle_discovered(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    let prepared = if matches!(action, "CreateCacheSubnetGroup" | "ModifyCacheSubnetGroup") {
        network::prepare(store, ctx, action, input, services).await?
    } else {
        None
    };
    handle_checked(store, ctx, action, input, prepared.as_ref())
}

fn handle_checked(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    prepared: Option<&network::Prepared>,
) -> Result<Value, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    network::recheck(&tx, ctx, prepared)?;
    let result = match action {
        "DescribeReservedCacheNodes" | "DescribeReservedCacheNodesOfferings" | "PurchaseReservedCacheNodesOffering" => reserved::handle(&tx,ctx,action,input)?,
        "DescribeServiceUpdates" | "DescribeUpdateActions" | "BatchApplyUpdateAction" | "BatchStopUpdateAction" => updates::handle(&tx,ctx,action,input)?,
        "DescribeEvents" => events::describe(&tx, ctx, input)?,
        "ListAllowedNodeTypeModifications" => node_types::describe(&tx, ctx, input)?,
        "DescribeCacheClusters" => {
            let docs = if let Some(id) = text(input, "CacheClusterId") {
                vec![load(&tx, ctx, "cluster", &id.to_lowercase())?]
            } else {
                list(&tx, ctx, "cluster")?
            };
            let nodes = boolean(input, "ShowCacheNodeInfo", false)?;
            let standalone = boolean(input, "ShowCacheClustersNotInReplicationGroups", false)?;
            let docs = docs
                .into_iter()
                .filter(|doc| {
                    doc["Local"].get("Serverless").is_none()
                        && (!standalone || doc.get("ReplicationGroupId").is_none())
                })
                .map(|doc| {
                    let mut doc = public(doc);
                    if !nodes {
                        doc.as_object_mut().expect("cluster").remove("CacheNodes");
                    }
                    doc
                })
                .collect();
            page(ctx, action, input, "CacheClusters", docs)?
        }
        "DescribeReplicationGroups" => {
            let groups = if let Some(name) = text(input, "ReplicationGroupId") {
                vec![load(&tx, ctx, "replicationgroup", &name.to_lowercase())?]
            } else {
                list(&tx, ctx, "replicationgroup")?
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
            )?
        }
        "DescribeServerlessCaches" => serverless::describe(&tx, ctx, input)?,
        "DescribeGlobalReplicationGroups" => global::describe(&tx, ctx, input)?,
        "DescribeServerlessCacheSnapshots" => snapshots::describe_serverless(&tx, ctx, input)?,
        "DescribeSnapshots" => snapshots::describe(&tx, ctx, input)?,
        "CreateCacheSubnetGroup" | "ModifyCacheSubnetGroup" => {
            let name = name(input, "CacheSubnetGroupName")?;
            let mut doc = if action.starts_with("Create") {
                absent(&tx, ctx, "subnetgroup", &name)?;
                json!({"CacheSubnetGroupName":name,"ARN":arn(ctx,"subnetgroup",&name),"Tags":tags(input)?,"SupportedNetworkTypes":["ipv4"]})
            } else {
                check_group_use(&tx, ctx, "subnetgroup", &name)?;
                load(&tx, ctx, "subnetgroup", &name)?
            };
            if action.starts_with("Create") || input.get("CacheSubnetGroupDescription").is_some() {
                doc["CacheSubnetGroupDescription"] =
                    json!(description(input, "CacheSubnetGroupDescription")?);
            }
            if action.starts_with("Create")
                || input
                    .as_object()
                    .expect("query")
                    .keys()
                    .any(|k| k.starts_with("SubnetIds."))
            {
                if doc.get("Local").is_none() {
                    doc["Local"] = json!({"Id":uuid::Uuid::new_v4().to_string(),"NetworkSource":if prepared.is_some() {"ec2"} else {"local"}});
                }
                if doc["Local"]["NetworkSource"] == "ec2" && prepared.is_none() {
                    return Err(Error::new(
                        "ServiceDisabled",
                        "The subnet group requires EC2 discovery",
                    ));
                }
                let mut subnets = vec![];
                let mut vpc = None;
                let mut seen = BTreeSet::new();
                for value in members(input, "SubnetIds")?.into_values() {
                    let id = required(&value, "Value")?;
                    if !seen.insert(id.to_owned()) {
                        return Err(invalid("Duplicate subnet"));
                    }
                    let subnet = network::resource(&tx, ctx, "subnet", id, prepared)?;
                    let current = required(&subnet, "vpcId")?;
                    if vpc.as_deref().is_some_and(|v| v != current) {
                        return Err(Error::new(
                            "InvalidSubnet",
                            format!(
                                "Subnets {} and {id} are not in the same VPC.",
                                required(&subnets[0], "SubnetIdentifier")?
                            ),
                        ));
                    }
                    vpc = Some(current.to_owned());
                    subnets.push(json!({"SubnetIdentifier":id,"SubnetAvailabilityZone":{"Name":subnet["availabilityZone"]},"SupportedNetworkTypes":["ipv4"]}));
                }
                if subnets.is_empty() || subnets.len() > 50 {
                    return Err(invalid("Supply 1 to 50 subnets"));
                }
                doc["VpcId"] = json!(vpc);
                doc["Subnets"] = json!(subnets);
            }
            save(&tx, ctx, "subnetgroup", &name, &doc)?;
            json!({"CacheSubnetGroup":public(doc)})
        }
        "CreateCacheParameterGroup" => {
            let name = name(input, "CacheParameterGroupName")?;
            let family = required(input, "CacheParameterGroupFamily")?;
            if !engine::FAMILIES.contains(&family) {
                return Err(invalid("Unsupported parameter group family"));
            }
            absent(&tx, ctx, "parametergroup", &name)?;
            let doc = json!({"CacheParameterGroupName":name,"CacheParameterGroupFamily":family,"Description":description(input,"Description")?,"IsGlobal":false,"ARN":arn(ctx,"parametergroup",&name),"Tags":tags(input)?,"Parameters":{}});
            save(&tx, ctx, "parametergroup", &name, &doc)?;
            json!({"CacheParameterGroup":public(doc)})
        }
        "CreateCacheSecurityGroup" => {
            let name = required(input, "CacheSecurityGroupName")?.to_ascii_lowercase();
            if name == "default" || name.len() > 255 || !name.bytes().all(|b| b.is_ascii_alphanumeric()) {
                return Err(invalid("Invalid CacheSecurityGroupName"));
            }
            absent(&tx, ctx, "securitygroup", &name)?;
            let doc = json!({
                "CacheSecurityGroupName": name, "OwnerId": ctx.account,
                "Description": description(input, "Description")?,
                "EC2SecurityGroups": [], "ARN": arn(ctx, "securitygroup", &name),
                "Tags": tags(input)?
            });
            save(&tx, ctx, "securitygroup", &name, &doc)?;
            json!({"CacheSecurityGroup":public(doc)})
        }
        "AuthorizeCacheSecurityGroupIngress" | "RevokeCacheSecurityGroupIngress" => {
            let name = required(input, "CacheSecurityGroupName")?.to_ascii_lowercase();
            let group = required(input, "EC2SecurityGroupName")?;
            let owner = required(input, "EC2SecurityGroupOwnerId")?;
            let owner = if owner.len() == 14 && owner.as_bytes()[4] == b'-' && owner.as_bytes()[9] == b'-' {
                owner.replace('-', "")
            } else {
                owner.to_owned()
            };
            if owner.len() != 12 || !owner.bytes().all(|b| b.is_ascii_digit()) {
                return Err(invalid("Invalid EC2SecurityGroupOwnerId"));
            }
            let mut doc = load(&tx, ctx, "securitygroup", &name)?;
            let grants = doc["EC2SecurityGroups"].as_array().expect("classic group grants");
            let index = grants.iter().position(|v| v["EC2SecurityGroupName"] == group
                && v["EC2SecurityGroupOwnerId"] == owner);
            let mut response = public(doc.clone());
            let grants = doc["EC2SecurityGroups"].as_array_mut().unwrap();
            match (action.starts_with("Authorize"), index) {
                (true, Some(_)) => return Err(Error::new("AuthorizationAlreadyExists", "Group is already authorized")),
                (true, None) => {
                    let mut grant = json!({"EC2SecurityGroupName":group,"EC2SecurityGroupOwnerId":owner,"Status":"authorizing"});
                    response["EC2SecurityGroups"].as_array_mut().unwrap().push(grant.clone());
                    grant["Status"] = json!("authorized");
                    grants.push(grant);
                }
                (false, Some(index)) => {
                    response["EC2SecurityGroups"][index]["Status"] = json!("revoking");
                    grants.remove(index);
                }
                (false, None) => {
                    let mut error = Error::new("AuthorizationNotFound", "Group is not authorized");
                    error.status = StatusCode::NOT_FOUND;
                    return Err(error);
                }
            }
            save(&tx, ctx, "securitygroup", &name, &doc)?;
            json!({"CacheSecurityGroup":response})
        }
        "DescribeCacheSubnetGroups" | "DescribeCacheParameterGroups" | "DescribeCacheSecurityGroups" => {
            let (kind, key) = match action {
                "DescribeCacheSubnetGroups" => ("subnetgroup", "CacheSubnetGroup"),
                "DescribeCacheSecurityGroups" => ("securitygroup", "CacheSecurityGroup"),
                _ => ("parametergroup", "CacheParameterGroup"),
            };
            let mut values = if let Some(name) = text(input, &format!("{key}Name")) {
                vec![load(&tx, ctx, kind, &name.to_lowercase())?]
            } else {
                let mut values = list(&tx, ctx, kind)?;
                if kind == "securitygroup" && !values.iter().any(|v| v["CacheSecurityGroupName"] == "default") {
                    values.push(default_security_group(ctx));
                }
                if kind == "parametergroup" {
                    values.extend(engine::FAMILIES.iter().flat_map(|family| {
                        [
                            default_group(ctx, family),
                            default_group(ctx, &format!("{family}.cluster.on")),
                        ]
                    }));
                }
                values
            };
            values.sort_by_key(|v| {
                v[format!("{key}Name")]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned()
            });
            page(
                ctx,
                action,
                input,
                &format!("{key}s"),
                values
                    .into_iter()
                    .filter(|v| v["Local"].get("Serverless").is_none())
                    .map(public)
                    .collect(),
            )?
        }
        "DeleteCacheSubnetGroup" | "DeleteCacheParameterGroup" | "DeleteCacheSecurityGroup" => {
            let (kind, key) = match action {
                "DeleteCacheSubnetGroup" => ("subnetgroup", "CacheSubnetGroupName"),
                "DeleteCacheSecurityGroup" => ("securitygroup", "CacheSecurityGroupName"),
                _ => ("parametergroup", "CacheParameterGroupName"),
            };
            let name = required(input, key)?.to_lowercase();
            if kind == "securitygroup" && name == "default" {
                return Err(Error::new("InvalidCacheSecurityGroupState", "Cannot delete the default group"));
            }
            mutable(&name)?;
            load(&tx, ctx, kind, &name)?;
            check_group_use(&tx, ctx, kind, &name)?;
            remove(&tx, ctx, kind, &name)?;
            json!({})
        }
        "DescribeCacheParameters" | "DescribeEngineDefaultParameters" => {
            parameter_read(&tx, ctx, action, input)?
        }
        "ModifyCacheParameterGroup" | "ResetCacheParameterGroup" => {
            let name = required(input, "CacheParameterGroupName")?.to_lowercase();
            // A configuration-only router cannot apply updates to running native nodes.
            check_group_use(&tx, ctx, "parametergroup", &name)?;
            parameter_change(&tx, ctx, action, input)?.0
        }
        "DescribeCacheEngineVersions" => engine::describe(
            ctx,
            input,
            vec![
                json!({"Engine":"redis","EngineVersion":"7.0.15","CacheParameterGroupFamily":"redis7","CacheEngineDescription":"Redis","CacheEngineVersionDescription":"Redis 7.0.15"}),
            ],
        )?,
        "AddTagsToResource" | "RemoveTagsFromResource" | "ListTagsForResource" => {
            let (kind, name) = resource(ctx, required(input, "ResourceName")?)?;
            let global_owner;
            let ctx = if kind == "globalreplicationgroup" { global_owner=global::find(&tx,ctx,name)?.0; &global_owner } else {ctx};
            let mut doc = if kind == "serverlesscachesnapshot" {
                snapshots::serverless_snapshot(&tx,ctx,name)?
            } else { load(&tx,ctx,kind,name)? };
            let stored_name = if kind == "serverlesscachesnapshot" { required(&doc,"SnapshotName")?.to_owned() } else { name.to_owned() };
            let kind = if kind == "serverlesscachesnapshot" { "snapshot" } else { kind };
            let name = stored_name.as_str();
            if kind == "user" && name == "default" && action != "ListTagsForResource" {
                return Err(invalid("The built-in default user cannot be modified"));
            }
            let mut current: BTreeMap<String, String> =
                serde_json::from_value(doc["Tags"].clone())?;
            if action == "AddTagsToResource" {
                mutable(name)?;
                current.extend(tags(input)?);
            }
            if action == "RemoveTagsFromResource" {
                mutable(name)?;
                for value in members(input, "TagKeys")?.into_values() {
                    current.remove(required(&value, "Value")?);
                }
            }
            if current.len() > 50 {
                return Err(Error::new(
                    "TagQuotaPerResourceExceeded",
                    "At most 50 tags are allowed",
                ));
            }
            if action != "ListTagsForResource" {
                doc["Tags"] = json!(current);
                save(&tx, ctx, kind, name, &doc)?;
                if kind == "replicationgroup" {
                    for member in doc["MemberClusters"]
                        .as_array()
                        .ok_or_else(|| Error::internal("Invalid replication members"))?
                    {
                        let member = member
                            .as_str()
                            .ok_or_else(|| Error::internal("Invalid replication member"))?;
                        let mut cluster = load(&tx, ctx, "cluster", member)?;
                        let mut member_tags: BTreeMap<String, String> =
                            serde_json::from_value(cluster["Tags"].clone())?;
                        if action == "AddTagsToResource" {
                            member_tags.extend(tags(input)?);
                        } else {
                            for value in members(input, "TagKeys")?.into_values() {
                                member_tags.remove(required(&value, "Value")?);
                            }
                        }
                        if member_tags.len() > 50 {
                            return Err(Error::new(
                                "TagQuotaPerResourceExceeded",
                                "A member cluster would exceed 50 tags",
                            ));
                        }
                        cluster["Tags"] = json!(member_tags);
                        save(&tx, ctx, "cluster", member, &cluster)?;
                    }
                }
            }
            json!({"TagList":current.into_iter().map(|(k,v)|json!({"Key":k,"Value":v})).collect::<Vec<_>>()})
        }
        "DescribeUsers" | "DescribeUserGroups" | "CreateUserGroup" | "ModifyUserGroup"
        | "DeleteUserGroup" | "DeleteUser" => rbac::handle(&tx, ctx, action, input, false)?,
        _ => return Err(Error::unsupported(action)),
    };
    tx.commit()?;
    Ok(result)
}
fn default_group(ctx: &Context, family: &str) -> Value {
    let name = format!("default.{family}");
    let cluster = family.ends_with(".cluster.on");
    let family = family.strip_suffix(".cluster.on").unwrap_or(family);
    let mut doc = json!({"CacheParameterGroupName":name,"CacheParameterGroupFamily":family,"Description":format!("Default parameter group for {family}"),"IsGlobal":false,"ARN":arn(ctx,"parametergroup",&name),"Tags":{},"Parameters":{}});
    if cluster {
        let mut value = defaults().remove("cluster-enabled").expect("default");
        value["ParameterValue"] = json!("yes");
        doc["Parameters"]["cluster-enabled"] = value;
    }
    doc
}
fn defaults() -> BTreeMap<String, Value> {
    [("cluster-enabled","no","string","yes,no"),("maxmemory-policy","volatile-lru","string","volatile-lru,allkeys-lru,volatile-lfu,allkeys-lfu,volatile-random,allkeys-random,volatile-ttl,noeviction"),("timeout","0","integer","0-31536000"),("tcp-keepalive","300","integer","0-300"),("notify-keyspace-events","","string","AKEg$lshztdxe"),("maxmemory-samples","5","integer","1-10")].into_iter().map(|(n,v,t,a)|(n.into(),json!({"ParameterName":n,"ParameterValue":v,"Source":"system","DataType":t,"AllowedValues":a,"IsModifiable":true,"MinimumEngineVersion":"7.0","ChangeType":"immediate"}))).collect()
}
fn settings(doc: &Value) -> BTreeMap<String, String> {
    let mut values: BTreeMap<_, _> = defaults()
        .into_iter()
        .filter(|(k, _)| k != "cluster-enabled")
        .map(|(k, v)| (k, v["ParameterValue"].as_str().expect("default").into()))
        .collect();
    for (k, v) in doc["Parameters"].as_object().expect("parameters") {
        if k == "cluster-enabled" {
            continue;
        }
        values.insert(
            k.clone(),
            v["ParameterValue"].as_str().expect("parameter").into(),
        );
    }
    values
}
fn parameter_read(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let engine = action == "DescribeEngineDefaultParameters";
    let mut values = defaults();
    if engine {
        if !engine::FAMILIES.contains(&required(input, "CacheParameterGroupFamily")?) {
            return Err(invalid("Unsupported parameter group family"));
        }
    } else {
        let doc = load(
            db,
            ctx,
            "parametergroup",
            &required(input, "CacheParameterGroupName")?.to_lowercase(),
        )?;
        for (k, v) in doc["Parameters"].as_object().expect("parameters") {
            values.insert(k.clone(), v.clone());
        }
    }
    let source = text(input, "Source");
    if source.is_some_and(|v| !matches!(v, "user" | "system")) {
        return Err(invalid("Source must be user or system"));
    }
    let mut result = page(
        ctx,
        action,
        input,
        "Parameters",
        values
            .into_values()
            .filter(|v| source.is_none_or(|s| v["Source"] == s))
            .collect(),
    )?;
    result["CacheNodeTypeSpecificParameters"] = json!([]);
    if engine {
        result["CacheParameterGroupFamily"] = input["CacheParameterGroupFamily"].clone();
        Ok(json!({"EngineDefaults":result}))
    } else {
        Ok(result)
    }
}
fn parameter_change(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<(Value, Vec<Value>), Error> {
    let name = required(input, "CacheParameterGroupName")?.to_lowercase();
    mutable(&name)?;
    let mut doc = load(db, ctx, "parametergroup", &name)?;
    let reset = action == "ResetCacheParameterGroup";
    let all = boolean(input, "ResetAllParameters", false)?;
    let entries = members(input, "ParameterNameValues")?;
    if all && (!reset || !entries.is_empty()) {
        return Err(invalid("Choose ResetAllParameters or ParameterNameValues"));
    }
    if (!all && entries.is_empty()) || entries.len() > 20 {
        return Err(invalid("Supply 1 to 20 parameters"));
    }
    if all {
        doc["Parameters"] = json!({});
    }
    let catalog = defaults();
    let mut seen = BTreeSet::new();
    for parameter in entries.into_values() {
        let key = required(&parameter, "ParameterName")?;
        if !seen.insert(key.to_owned()) {
            return Err(invalid("Duplicate parameter"));
        }
        let mut definition = catalog
            .get(key)
            .cloned()
            .ok_or_else(|| invalid(format!("Unsupported Redis parameter {key}")))?;
        if reset {
            doc["Parameters"]
                .as_object_mut()
                .expect("parameters")
                .remove(key);
            continue;
        }
        let value =
            text(&parameter, "ParameterValue").ok_or_else(|| invalid("Missing ParameterValue"))?;
        let allowed = required(&definition, "AllowedValues")?;
        let valid = if definition["DataType"] == "integer" {
            let (low, high) = allowed.split_once('-').expect("range");
            value.parse::<u64>().is_ok_and(|v| {
                v >= low.parse().expect("minimum") && v <= high.parse().expect("maximum")
            })
        } else if key == "notify-keyspace-events" {
            value.bytes().all(|b| allowed.as_bytes().contains(&b))
        } else {
            allowed.split(',').any(|v| v == value)
        };
        if !valid {
            return Err(invalid(format!("Invalid value for {key}")));
        }
        definition["ParameterValue"] = json!(value);
        definition["Source"] = json!("user");
        doc["Parameters"][key] = definition;
    }
    if doc["Parameters"]["cluster-enabled"]
        != load(db, ctx, "parametergroup", &name)?["Parameters"]["cluster-enabled"]
    {
        check_group_use(db, ctx, "parametergroup", &name)?;
    }
    save(db, ctx, "parametergroup", &name, &doc)?;
    global::parameters::changed(db,ctx,&doc)?;
    let mut affected = Vec::new();
    for mut cluster in list(db, ctx, "cluster")? {
        if cluster["CacheParameterGroup"]["CacheParameterGroupName"] == name {
            cluster["CacheParameterGroup"]["ParameterApplyStatus"] = json!("applying");
            save(
                db,
                ctx,
                "cluster",
                required(&cluster, "CacheClusterId")?,
                &cluster,
            )?;
            affected.push(cluster);
        }
    }
    Ok((json!({"CacheParameterGroupName":name}), affected))
}
fn default_security_group(ctx: &Context) -> Value {
    json!({"CacheSecurityGroupName":"default","Description":"default","OwnerId":ctx.account,
        "ARN":arn(ctx,"securitygroup","default"),"Tags":{},"EC2SecurityGroups":[]})
}
fn load(db: &Connection, ctx: &Context, kind: &str, name: &str) -> Result<Value, Error> {
    if kind == "user" && name == "default" {
        return Ok(rbac::default_user(ctx));
    }
    if kind == "parametergroup"
        && let Some(family) = name.strip_prefix("default.")
        && engine::FAMILIES.contains(&family.strip_suffix(".cluster.on").unwrap_or(family))
    {
        return Ok(default_group(ctx, family));
    }
    let doc:Option<String>=db.query_row("SELECT document FROM elasticache_resources WHERE account=?1 AND region=?2 AND kind=?3 AND name=?4",params![ctx.account,ctx.region,kind,name],|r|r.get(0)).optional()?;
    if doc.is_none() && kind == "securitygroup" && name == "default" {
        return Ok(default_security_group(ctx));
    }
    let doc = doc.ok_or_else(|| {
        let mut error = Error::new(
            match kind {
                "reserved-instance" => "ReservedCacheNodeNotFound",
                "snapshot" => "SnapshotNotFoundFault",
                "serverlesscache" => "ServerlessCacheNotFoundFault",
                "user" => "UserNotFound",
                "usergroup" => "UserGroupNotFound",
                "cluster" => "CacheClusterNotFound",
                "replicationgroup" => "ReplicationGroupNotFoundFault",
                "globalreplicationgroup" => "GlobalReplicationGroupNotFoundFault",
                "parametergroup" => "CacheParameterGroupNotFound",
                "securitygroup" => "CacheSecurityGroupNotFound",
                _ => "CacheSubnetGroupNotFoundFault",
            },
            "ElastiCache resource does not exist",
        );
        error.status = StatusCode::NOT_FOUND;
        error
    })?;
    serde_json::from_str(&doc).map_err(Into::into)
}
fn absent(db: &Connection, ctx: &Context, kind: &str, name: &str) -> Result<(), Error> {
    match load(db, ctx, kind, name) {
        Ok(_) => Err(Error::new(
            match kind {
                "reserved-instance" => "ReservedCacheNodeAlreadyExists",
                "snapshot" => "SnapshotAlreadyExistsFault",
                "serverlesscache" => "ServerlessCacheAlreadyExistsFault",
                "user" => "UserAlreadyExists",
                "usergroup" => "UserGroupAlreadyExists",
                "cluster" => "CacheClusterAlreadyExists",
                "replicationgroup" => "ReplicationGroupAlreadyExists",
                "parametergroup" => "CacheParameterGroupAlreadyExists",
                "securitygroup" => "CacheSecurityGroupAlreadyExists",
                _ => "CacheSubnetGroupAlreadyExists",
            },
            "ElastiCache resource already exists",
        )),
        Err(e) if e.status == StatusCode::NOT_FOUND => Ok(()),
        Err(e) => Err(e),
    }
}
fn list(db: &Connection, ctx: &Context, kind: &str) -> Result<Vec<Value>, Error> {
    let mut stmt=db.prepare("SELECT document FROM elasticache_resources WHERE account=?1 AND region=?2 AND kind=?3 ORDER BY name")?;
    stmt.query_map(params![ctx.account, ctx.region, kind], |r| {
        r.get::<_, String>(0)
    })?
    .map(|r| Ok(serde_json::from_str(&r?)?))
    .collect()
}
fn save(db: &Connection, ctx: &Context, kind: &str, name: &str, doc: &Value) -> Result<(), Error> {
    let tx = db.is_autocommit().then(|| db.unchecked_transaction()).transpose()?;
    let previous: Option<String> = db.query_row("SELECT document FROM elasticache_resources WHERE account=?1 AND region=?2 AND kind=?3 AND name=?4", params![ctx.account,ctx.region,kind,name], |r| r.get(0)).optional()?;
    let previous = previous.map(|doc| serde_json::from_str::<Value>(&doc)).transpose()?;
    let previous = previous.or_else(|| {
        (kind == "securitygroup" && name == "default").then(|| default_security_group(ctx))
    });
    events::record(db, ctx, kind, name, previous.as_ref(), Some(doc))?;
    db.execute("INSERT INTO elasticache_resources(account,region,kind,name,document) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(account,region,kind,name) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.region,kind,name,doc.to_string()])?;
    if let Some(tx) = tx {
        tx.commit()?;
    }
    Ok(())
}
fn remove(db: &Connection, ctx: &Context, kind: &str, name: &str) -> Result<(), Error> {
    let tx = db.is_autocommit().then(|| db.unchecked_transaction()).transpose()?;
    match load(db, ctx, kind, name) {
        Ok(previous) => events::record(db, ctx, kind, name, Some(&previous), None)?,
        Err(error) if error.status == StatusCode::NOT_FOUND => {},
        Err(error) => return Err(error),
    }
    db.execute(
        "DELETE FROM elasticache_resources WHERE account=?1 AND region=?2 AND kind=?3 AND name=?4",
        params![ctx.account, ctx.region, kind, name],
    )?;
    if let Some(tx) = tx {
        tx.commit()?;
    }
    Ok(())
}
fn public(mut doc: Value) -> Value {
    for key in ["Tags", "Local", "Parameters"] {
        doc.as_object_mut().expect("document").remove(key);
    }
    doc
}
fn arn(ctx: &Context, kind: &str, name: &str) -> String {
    format!(
        "arn:{}:elasticache:{}:{}:{kind}:{name}",
        ctx.partition(),
        ctx.region,
        ctx.account
    )
}
fn resource<'a>(ctx: &Context, value: &'a str) -> Result<(&'a str, &'a str), Error> {
    let global = format!("arn:{}:elasticache::{}:globalreplicationgroup:",ctx.partition(),ctx.account);
    if let Some(name)=value.strip_prefix(&global).filter(|name|!name.is_empty()) { return Ok(("globalreplicationgroup",name)); }

    let prefix = format!(
        "arn:{}:elasticache:{}:{}:",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let (kind, name) = value
        .strip_prefix(&prefix)
        .and_then(|v| v.split_once(':'))
        .ok_or_else(|| invalid("ARN must belong to this account and region"))?;
    if !matches!(
        kind,
        "cluster"
            | "subnetgroup"
            | "securitygroup"
            | "parametergroup"
            | "replicationgroup"
            | "user"
            | "usergroup"
            | "snapshot"
            | "serverlesscache"
            | "serverlesscachesnapshot"
            | "reserved-instance"
    ) || name.is_empty()
    {
        return Err(invalid("Invalid ElastiCache ARN"));
    }
    Ok((kind, name))
}
fn name(input: &Value, key: &str) -> Result<String, Error> {
    let value = required(input, key)?.to_lowercase();
    if value.len() > if key == "CacheClusterId" { 50 } else { 255 }
        || !value.as_bytes()[0].is_ascii_alphabetic()
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        || value.ends_with('-')
        || value.contains("--")
    {
        return Err(invalid(format!("Invalid {key}")));
    }
    Ok(value)
}
fn mutable(name: &str) -> Result<(), Error> {
    if name.starts_with("default.") {
        Err(invalid(
            "Default parameter groups cannot be modified or deleted",
        ))
    } else {
        Ok(())
    }
}
fn description<'a>(input: &'a Value, key: &str) -> Result<&'a str, Error> {
    let value = required(input, key)?;
    if value.len() > 255 || value.chars().any(char::is_control) {
        return Err(invalid(
            "Descriptions require 1 to 255 printable characters",
        ));
    }
    Ok(value)
}
fn check_group_use(db: &Connection, ctx: &Context, kind: &str, name: &str) -> Result<(), Error> {
    if list(db, ctx, "cluster")?.iter().any(|v| {
        if kind == "parametergroup" {
            v["CacheParameterGroup"]["CacheParameterGroupName"] == name
        } else if kind == "securitygroup" {
            v["CacheSecurityGroups"].as_array().into_iter().flatten()
                .any(|group| group["CacheSecurityGroupName"] == name)
        } else {
            v["CacheSubnetGroupName"] == name
        }
    }) {
        Err(Error::new(
            if kind == "parametergroup" {
                "InvalidCacheParameterGroupState"
            } else if kind == "securitygroup" {
                "InvalidCacheSecurityGroupState"
            } else {
                "CacheSubnetGroupInUse"
            },
            "A cache cluster uses this group",
        ))
    } else {
        Ok(())
    }
}
fn boolean(input: &Value, key: &str, default: bool) -> Result<bool, Error> {
    match text(input, key) {
        None => Ok(default),
        Some("true") => Ok(true),
        Some("false") => Ok(false),
        _ => Err(invalid(format!("Invalid {key}"))),
    }
}
fn tags(input: &Value) -> Result<BTreeMap<String, String>, Error> {
    let mut tags = BTreeMap::new();
    for tag in members(input, "Tags")?.into_values() {
        let key = required(&tag, "Key")?;
        let value = text(&tag, "Value").unwrap_or_default();
        if key.chars().count() > 128
            || value.chars().count() > 256
            || key.to_lowercase().starts_with("aws:")
            || key.to_lowercase().starts_with("elasticache:")
            || !key
                .chars()
                .chain(value.chars())
                .all(|c| c.is_alphanumeric() || c.is_whitespace() || "_.:/=+-@".contains(c))
        {
            return Err(invalid("Invalid ElastiCache tag"));
        }
        if tags.insert(key.to_owned(), value.to_owned()).is_some() {
            return Err(invalid("Duplicate tag key"));
        }
    }
    if tags.len() > 50 {
        return Err(Error::new("TagQuotaPerResourceExceeded", "A resource can have at most 50 tags"));
    }
    Ok(tags)
}
fn members(input: &Value, prefix: &str) -> Result<BTreeMap<usize, Value>, Error> {
    let member = match prefix {
        "Tags" => "Tag",
        "Filters" => "member",
        "Values" => "member",
        "ParameterNameValues" => "ParameterNameValue",
        "SubnetIds" => "SubnetIdentifier",
        "SecurityGroupIds" => "SecurityGroupId",
        "CacheSecurityGroupNames" => "CacheSecurityGroupName",
        "PreferredCacheClusterAZs" => "AvailabilityZone",
        "CacheNodeIdsToReboot" => "CacheNodeId",
        "ReplicaConfiguration" => "ConfigureShard",
        "ReshardingConfiguration" => "ReshardingConfiguration",
        "RegionalConfigurations" => "RegionalConfiguration",
        "GlobalNodeGroupsToRemove" | "GlobalNodeGroupsToRetain" => "GlobalNodeGroupId",
        "NodeGroupsToRemove" => "NodeGroupToRemove",
        "NodeGroupsToRetain" => "NodeGroupToRetain",
        "SnapshotArns" | "SnapshotArnsToRestore" => "SnapshotArn",
        "NodeGroupConfiguration" => "NodeGroupConfiguration",
        "ReplicaAvailabilityZones" => "AvailabilityZone",
        "PreferredAvailabilityZones" => "PreferredAvailabilityZone",
        _ => "member",
    };
    let mut values = BTreeMap::new();
    for (key, value) in input
        .as_object()
        .ok_or_else(|| invalid("Expected Query fields"))?
    {
        if let Some(tail) = key
            .strip_prefix(&format!("{prefix}.{member}."))
            .or_else(|| {
                if prefix == "SubnetIds" {
                    key.strip_prefix("SubnetIds.SubnetId.")
                } else if prefix == "PreferredAvailabilityZones" {
                    key.strip_prefix("PreferredAvailabilityZones.AvailabilityZone.")
                } else {
                    None
                }
            })
        {
            let (index, field) = tail.split_once('.').unwrap_or((tail, "Value"));
            let index = index
                .parse::<usize>()
                .ok()
                .filter(|i| *i > 0)
                .ok_or_else(|| invalid("Invalid Query list index"))?;
            values.entry(index).or_insert_with(|| json!({}))[field] = value.clone();
        }
    }
    Ok(values)
}
fn page(
    ctx: &Context,
    action: &str,
    input: &Value,
    key: &str,
    values: Vec<Value>,
) -> Result<Value, Error> {
    let (limits, message) = if action == "DescribeServerlessCacheSnapshots" {
        (1..=50, "MaxResults must be 1 to 50")
    } else {
        (20..=100, "MaxRecords must be 20 to 100")
    };
    let limit = text(input, "MaxRecords")
        .map(|v| v.parse::<usize>().ok().filter(|n| limits.contains(n)).ok_or_else(|| invalid(message)))
        .transpose()?
        .unwrap_or(*limits.end());
    let mut query = input.clone();
    let query = query
        .as_object_mut()
        .ok_or_else(|| invalid("Expected Query fields"))?;
    query.remove("Marker");
    query.remove("MaxRecords");
    let binding = json!({"account":ctx.account,"region":ctx.region,"action":action,"query":query});
    let start = if let Some(marker) = text(input, "Marker") {
        let bytes = URL_SAFE_NO_PAD
            .decode(marker)
            .map_err(|_| invalid("Invalid Marker"))?;
        let token: Value = serde_json::from_slice(&bytes).map_err(|_| invalid("Invalid Marker"))?;
        if token["binding"] != binding {
            return Err(invalid("Marker belongs to another request"));
        }
        token["offset"]
            .as_u64()
            .and_then(|v| usize::try_from(v).ok())
            .filter(|n| *n <= values.len())
            .ok_or_else(|| invalid("Invalid Marker"))?
    } else {
        0
    };
    let end = start.saturating_add(limit).min(values.len());
    let mut result = json!({key:values[start..end]});
    if end < values.len() {
        result["Marker"] = json!(URL_SAFE_NO_PAD.encode(serde_json::to_vec(
            &json!({"binding":binding,"offset":end})
        )?));
    }
    Ok(result)
}
fn text<'a>(input: &'a Value, key: &str) -> Option<&'a str> {
    input[key].as_str()
}
fn required<'a>(input: &'a Value, key: &str) -> Result<&'a str, Error> {
    text(input, key)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| invalid(format!("Missing {key}")))
}
fn invalid(message: impl Into<String>) -> Error {
    Error::new("InvalidParameterValue", message)
}
