//! RDS PostgreSQL configuration resources, independently selectable with `rds`.
use crate::{Context, Error, Store};
use axum::http::StatusCode;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

mod subscriptions;
pub use subscriptions::deliver as deliver_events;
mod instances;
pub(crate) mod events;
mod network;
pub use instances::{Databases, dispatch, dispatch_discovered};
mod parameters;
mod options;
mod certificates;
mod protocol;
mod snapshots;
mod global;
mod backups;
mod maintenance;
mod recommendations;
mod capacity_reservations;
mod shard_groups;
mod exports;
mod integrations;
pub use protocol::{respond, router};

#[cfg(any(feature = "discovery", all(feature = "secretsmanager", feature = "kms")))]
pub(crate) fn secret_connection(instance: &Value) -> Value {
    if instance.get("DBClusterArn").is_some() {
        return json!({"engine":instance["Engine"],"host":instance["Endpoint"],"port":instance["Port"],"dbname":instance["DatabaseName"].as_str().unwrap_or(""),"dbClusterIdentifier":instance["DBClusterIdentifier"]});
    }
    json!({"engine":instance["Engine"],"host":instance["Endpoint"]["Address"],"port":instance["Endpoint"]["Port"],"dbname":instance["DBName"].as_str().unwrap_or(""),"dbInstanceIdentifier":instance["DBInstanceIdentifier"]})
}

/// Handle an RDS Query action. Input keys retain the AWS form field names.
pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    if subscriptions::is_action(action) { return subscriptions::handle(store, ctx, action, input); }
    handle_checked(store, ctx, action, input, None)
}

/// Validate network references through their independently owned EC2 service.
#[cfg(feature = "discovery")]
pub async fn handle_discovered(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    if subscriptions::is_action(action) { return subscriptions::dispatch(store, ctx, action, input, services).await; }
    let prepared = if matches!(action, "CreateDBSubnetGroup" | "ModifyDBSubnetGroup") {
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
    capacity_reservations::refresh(&tx, ctx)?;
    let result = match action {
        "CreateIntegration" | "DeleteIntegration" | "ModifyIntegration" | "DescribeIntegrations" => integrations::handle(&tx, ctx, action, input)?,
        "StartExportTask" | "CancelExportTask" | "DescribeExportTasks" => exports::handle(&tx, ctx, action, input)?,
        "CreateDBShardGroup" | "DescribeDBShardGroups" | "ModifyDBShardGroup" | "DeleteDBShardGroup" | "RebootDBShardGroup" => shard_groups::handle(&tx, ctx, action, input)?,
        "CreateDBCapacityReservation" | "DescribeDBCapacityReservations" | "ModifyDBCapacityReservation" | "CancelDBCapacityReservation" => capacity_reservations::handle(&tx, ctx, action, input)?,
        "DescribeDBRecommendations" | "ModifyDBRecommendation" => recommendations::handle(&tx, ctx, action, input)?,
        "DescribePendingMaintenanceActions" | "ApplyPendingMaintenanceAction" => maintenance::handle(&tx,ctx,action,input)?,
        "DescribeCertificates" | "ModifyCertificates" => certificates::handle(&tx, ctx, action, input)?,
        "DescribeEvents" => events::describe(&tx, ctx, input)?,
        "DescribeEventCategories" => events::categories(input)?,
        "DescribeDBClusterEndpoints" => {
            let clusters = if let Some(id) = text(input, "DBClusterIdentifier") {
                let id = if id.starts_with("arn:") {
                    let (kind, name) = resource(ctx, id)?;
                    if kind != "cluster" { return Err(invalid("Expected a DB cluster ARN")); }
                    name
                } else { id };
                vec![load(&tx, ctx, "cluster", &id.to_ascii_lowercase())?]
            } else { list(&tx, ctx, "cluster")? };
            let mut endpoints = Vec::new();
            // Built-in endpoints have no endpoint identifier, ARN, or custom
            // membership list. Those fields belong to custom endpoints only.
            if text(input, "DBClusterEndpointIdentifier").is_none_or(str::is_empty) {
                for cluster in clusters.iter().cloned().map(public) {
                    for (kind, field) in [("WRITER", "Endpoint"), ("READER", "ReaderEndpoint")] {
                        if let Some(host) = cluster[field].as_str() {
                            endpoints.push(json!({"DBClusterIdentifier":cluster["DBClusterIdentifier"],
                                "Endpoint":host,"Status":"available","EndpointType":kind}));
                        }
                    }
                }
            }
            for endpoint in list(&tx, ctx, "cluster-endpoint")? {
                if clusters.iter().any(|cluster| cluster["Local"]["Id"] == endpoint["Local"]["ClusterId"])
                    && text(input,"DBClusterEndpointIdentifier").filter(|id| !id.is_empty()).is_none_or(|id| endpoint["DBClusterEndpointIdentifier"] == id.to_ascii_lowercase()) {
                    endpoints.push(public(endpoint));
                }
            }
            for filter in members(input, "Filters")?.into_values() {
                let field = match required(&filter, "Name")? {
                    "db-cluster-endpoint-type" => "EndpointType",
                    "db-cluster-endpoint-custom-type" => "CustomEndpointType",
                    "db-cluster-endpoint-id" => "DBClusterEndpointIdentifier",
                    "db-cluster-endpoint-status" => "Status",
                    _ => return Err(invalid("Unsupported DB cluster endpoint filter")),
                };
                let values = members(&filter, "Values")?.into_values()
                    .map(|v| Ok(required(&v, "Value")?.to_owned())).collect::<Result<Vec<_>, Error>>()?;
                if values.is_empty() { return Err(invalid("Filter Values cannot be empty")); }
                endpoints.retain(|endpoint| endpoint[field].as_str().is_some_and(|value|
                    values.iter().any(|wanted| value.eq_ignore_ascii_case(wanted))));
            }
            page(ctx, action, input, "DBClusterEndpoints", endpoints)?
        }
        "DescribeGlobalClusters" => global::describe(&tx,ctx,input)?,
        "DescribeDBClusterAutomatedBackups" | "DescribeDBInstanceAutomatedBackups" => backups::describe(&tx, ctx, input, action == "DescribeDBClusterAutomatedBackups")?,
        "DescribeDBSnapshots" | "DescribeDBSnapshotAttributes" | "DescribeDBClusterSnapshots" | "DescribeDBClusterSnapshotAttributes" => {
            snapshots::describe(&tx, ctx, action, input)?
        }
        "ModifyDBSnapshotAttribute" | "ModifyDBClusterSnapshotAttribute" => snapshots::modify_attributes(&tx,ctx,action,input)?,
        "CreateOptionGroup" | "CopyOptionGroup" | "ModifyOptionGroup" | "DeleteOptionGroup" | "DescribeOptionGroups" | "DescribeOptionGroupOptions" => options::handle(&tx,ctx,action,input)?,
        "CreateDBSubnetGroup" | "ModifyDBSubnetGroup" => {
            let name = name(input, "DBSubnetGroupName")?;
            if action == "ModifyDBSubnetGroup" {
                check_group_use(&tx, ctx, "subgrp", &name)?;
            }
            let document = subnet_group(&tx, ctx, action, input, prepared)?;
            save(&tx, ctx, "subgrp", &name, &document)?;
            json!({"DBSubnetGroup":public(document)})
        }
        "CreateDBParameterGroup" | "CreateDBClusterParameterGroup" => {
            let cluster = action == "CreateDBClusterParameterGroup";
            let kind = if cluster { "cluster-pg" } else { "pg" };
            let key = if cluster { "DBClusterParameterGroup" } else { "DBParameterGroup" };
            let name = name(input, &format!("{key}Name"))?;
            parameters::family(required(input, "DBParameterGroupFamily")?, cluster)?;
            absent(&tx, ctx, kind, &name)?;
            let document = json!({(format!("{key}Name")):name,"DBParameterGroupFamily":required(input,"DBParameterGroupFamily")?,"Description":description(input,"Description")?,(format!("{key}Arn")):arn(ctx,kind,&name),"Tags":tags(input)?,"Parameters":{}});
            save(&tx, ctx, kind, &name, &document)?;
            json!({(key):public(document)})
        }
        "CopyDBParameterGroup" | "CopyDBClusterParameterGroup" => {
            let kind = if action == "CopyDBClusterParameterGroup" { "cluster-pg" } else { "pg" };
            let key = if kind == "cluster-pg" { "DBClusterParameterGroup" } else { "DBParameterGroup" };
            let source = required(input, &format!("Source{key}Identifier"))?;
            let source = if source.starts_with("arn:") {
                let (source_kind, name) = resource(ctx, source)?;
                if source_kind != kind {
                    return Err(invalid("Expected a parameter group ARN"));
                }
                name
            } else {
                source
            };
            if kind == "cluster-pg" { mutable(source)?; }
            let mut document = load(&tx, ctx, kind, &source.to_lowercase())?;
            let name = name(input, &format!("Target{key}Identifier"))?;
            absent(&tx, ctx, kind, &name)?;
            document[format!("{key}Name")] = json!(name);
            document[format!("{key}Arn")] = json!(arn(ctx, kind, &name));
            document["Description"] =
                json!(description(input, &format!("Target{key}Description"))?);
            document["Tags"] = json!(tags(input)?);
            save(&tx, ctx, kind, &name, &document)?;
            json!({(key):public(document)})
        }
        "DescribeDBSubnetGroups" | "DescribeDBParameterGroups" | "DescribeDBClusterParameterGroups" => {
            no_filters(input)?;
            let (kind, key) = if action == "DescribeDBSubnetGroups" {
                ("subgrp", "DBSubnetGroup")
            } else if action == "DescribeDBClusterParameterGroups" {
                ("cluster-pg", "DBClusterParameterGroup")
            } else {
                ("pg", "DBParameterGroup")
            };
            let values = if let Some(name) = text(input, &format!("{key}Name")) {
                vec![load(&tx, ctx, kind, &name.to_lowercase())?]
            } else {
                let mut values = list(&tx, ctx, kind)?;
                if kind == "cluster-pg" {
                    values.push(parameters::default_group(ctx, "aurora-postgresql16"));
                    values.push(parameters::default_group(ctx, "aurora-postgresql17"));
                    values.push(parameters::default_group(ctx, "aurora-postgresql18"));
                    values.push(parameters::default_group(ctx, "aurora-mysql8.0"));
                    values.push(parameters::default_group(ctx, "aurora-mysql8.4"));
                }
                if kind == "pg" {
                    values.push(parameters::default_group(ctx, "postgres16"));
                    values.push(parameters::default_group(ctx, "postgres17"));
                    values.push(parameters::default_group(ctx, "postgres18"));
                    values.push(parameters::default_group(ctx, "postgres19"));
                    values.push(parameters::default_group(ctx, "mysql8.0"));
                    values.push(parameters::default_group(ctx, "mysql8.4"));
                }
                values.sort_by_key(|v| {
                    v[format!("{key}Name")]
                        .as_str()
                        .unwrap_or_default()
                        .to_owned()
                });
                values
            };
            page(
                ctx,
                action,
                input,
                &format!("{key}s"),
                values.into_iter().map(public).collect(),
            )?
        }
        "DeleteDBSubnetGroup" | "DeleteDBParameterGroup" | "DeleteDBClusterParameterGroup" => {
            let (kind, key) = if action == "DeleteDBSubnetGroup" {
                ("subgrp", "DBSubnetGroupName")
            } else if action == "DeleteDBClusterParameterGroup" {
                ("cluster-pg", "DBClusterParameterGroupName")
            } else {
                ("pg", "DBParameterGroupName")
            };
            let name = required(input, key)?.to_lowercase();
            load(&tx, ctx, kind, &name)?;
            if matches!(kind, "pg" | "cluster-pg") {
                mutable(&name)?;
            }
            check_group_use(&tx, ctx, kind, &name)?;
            tx.execute(
                "DELETE FROM rds_resources WHERE account=?1 AND region=?2 AND kind=?3 AND name=?4",
                params![ctx.account, ctx.region, kind, name],
            )?;
            json!({})
        }
        "DescribeDBParameters" | "DescribeEngineDefaultParameters" | "DescribeDBClusterParameters" | "DescribeEngineDefaultClusterParameters" => {
            parameters::handle(&tx, ctx, action, input)?
        }
        "ModifyDBParameterGroup" | "ResetDBParameterGroup" | "ModifyDBClusterParameterGroup" | "ResetDBClusterParameterGroup" => {
            let cluster = action.contains("DBCluster");
            // The configuration-only router has no runtime manager to reload instances.
            check_group_use(
                &tx,
                ctx,
                if cluster { "cluster-pg" } else { "pg" },
                &required(input, if cluster { "DBClusterParameterGroupName" } else { "DBParameterGroupName" })?.to_lowercase(),
            )?;
            parameters::handle(&tx, ctx, action, input)?
        }
        "AddTagsToResource" | "RemoveTagsFromResource" | "ListTagsForResource" => {
            no_filters(input)?;
            let resource_name=required(input,"ResourceName")?;
            let global_name;
            let (kind,name)=if resource_name.contains(":global-cluster:"){global_name=global::identifier(ctx,resource_name)?;("global-cluster",global_name.as_str())}else{resource(ctx,resource_name)?};
            let global_context;
            let ctx=if kind=="global-cluster"{global_context=global::context(ctx);&global_context}else{ctx};
            let normalized;
            let name = if kind == "cluster-group" {
                normalized = instances::cluster_groups::identifier(&tx, ctx, resource_name)?;
                normalized.as_str()
            } else if matches!(kind, "auto-backup" | "cluster-auto-backup") {
                normalized = name.to_lowercase();
                normalized.as_str()
            } else { name };
            if kind=="og" && name.starts_with("default:") && action!="ListTagsForResource" { return Err(invalid("Default option groups cannot be modified")); }
            let mut document = load(&tx, ctx, kind, name)?;
            let mut current: BTreeMap<String, String> =
                serde_json::from_value(document["Tags"].clone())?;
            if action == "AddTagsToResource" {
                if matches!(kind, "pg" | "cluster-pg") {
                    mutable(name)?;
                }
                current.extend(tags(input)?);
                if current.len() > 50 {
                    return Err(invalid("A resource can have at most 50 tags"));
                }
            } else if action == "RemoveTagsFromResource" {
                if matches!(kind, "pg" | "cluster-pg") {
                    mutable(name)?;
                }
                for key in members(input, "TagKeys")?.into_values() {
                    current.remove(required(&key, "Value")?);
                }
            }
            if action != "ListTagsForResource" {
                document["Tags"] = json!(current);
                if kind == "data-group" {
                    let owner=required(&document,"DBClusterIdentifier")?;
                    let mut cluster=load(&tx,ctx,"cluster",owner)?;
                    if let Some(entry)=cluster["Local"]["DataGroups"].as_array_mut().and_then(|groups|groups.iter_mut().rev().find(|g|g["DataGroupIdentifier"]==name && g.get("End").is_none())) {
                        entry["Tags"]=document["Tags"].clone();
                        save(&tx,ctx,"cluster",owner,&cluster)?;
                    }
                }
                save(&tx, ctx, kind, name, &document)?;
                json!({})
            } else {
                json!({"TagList":current.into_iter().map(|(k,v)|json!({"Key":k,"Value":v})).collect::<Vec<_>>()})
            }
        }
        _ => return Err(Error::unsupported(action)),
    };
    tx.commit()?;
    Ok(result)
}

fn subnet_group(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    prepared: Option<&network::Prepared>,
) -> Result<Value, Error> {
    let name = name(input, "DBSubnetGroupName")?;
    let mut document = if action == "CreateDBSubnetGroup" {
        absent(db, ctx, "subgrp", &name)?;
        json!({"DBSubnetGroupName":name,"DBSubnetGroupArn":arn(ctx,"subgrp",&name),"Tags":tags(input)?,"SupportedNetworkTypes":["IPV4"]})
    } else {
        load(db, ctx, "subgrp", &name)?
    };
    if action == "CreateDBSubnetGroup" || input.get("DBSubnetGroupDescription").is_some() {
        document["DBSubnetGroupDescription"] = json!(description(input, "DBSubnetGroupDescription")?);
    }
    if action == "CreateDBSubnetGroup" {
        document["Local"] = json!({"Id":uuid::Uuid::new_v4().to_string(),"NetworkSource":if prepared.is_some() {"ec2"} else {"local"}});
    }
    if document["Local"]["NetworkSource"] == "ec2" && prepared.is_none() {
        return Err(Error::new("ServiceDisabled", "The subnet group requires EC2 discovery"));
    }
    let (vpc, subnets) = subnets(db, ctx, input, prepared)?;
    document["VpcId"] = json!(vpc);
    document["Subnets"] = json!(subnets);
    document["SubnetGroupStatus"] = json!("Complete");
    Ok(document)
}

fn subnets(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    prepared: Option<&network::Prepared>,
) -> Result<(String, Vec<Value>), Error> {
    let ids = members(input, "SubnetIds")?;
    if ids.is_empty() {
        return Err(invalid("SubnetIds is required"));
    }
    if ids.len() > 20 {
        return Err(Error::new(
            "DBSubnetQuotaExceededFault",
            "At most 20 subnets are supported",
        ));
    }
    let mut vpc = None;
    let mut zones = BTreeSet::new();
    let mut seen = BTreeSet::new();
    let mut values = Vec::new();
    for item in ids.into_values() {
        let id = required(&item, "Value")?;
        if !seen.insert(id.to_owned()) {
            continue;
        }
        let subnet = network::resource(db, ctx, "subnet", id, prepared)?;
        let subnet_vpc = required(&subnet, "vpcId")?.to_owned();
        if vpc.as_ref().is_some_and(|v| v != &subnet_vpc) {
            return Err(Error::new(
                "InvalidSubnet",
                "All subnets must belong to the same VPC",
            ));
        }
        vpc = Some(subnet_vpc);
        zones.insert(required(&subnet, "availabilityZone")?.to_owned());
        values.push(json!({"SubnetIdentifier":id,"SubnetAvailabilityZone":{"Name":subnet["availabilityZone"]},"SubnetStatus":"Active"}));
    }
    if zones.len() < 2 {
        return Err(Error::new(
            "DBSubnetGroupDoesNotCoverEnoughAZs",
            "Subnets must cover at least two availability zones",
        ));
    }
    values.sort_by_key(|v| {
        v["SubnetIdentifier"]
            .as_str()
            .unwrap_or_default()
            .to_owned()
    });
    Ok((vpc.expect("validated subnets"), values))
}

fn load(db: &Connection, ctx: &Context, kind: &str, name: &str) -> Result<Value, Error> {
    if kind=="og" && matches!(name,"default:mysql-8-0"|"default:mysql-8-4") { return Ok(options::default_group(ctx,if name.ends_with("8-0"){"8.0"}else{"8.4"})); }
    if kind == "pg" && matches!(name, "default.postgres16" | "default.postgres17" | "default.postgres18" | "default.postgres19" | "default.mysql8.0" | "default.mysql8.4") {
        return Ok(parameters::default_group(
            ctx,
            name.strip_prefix("default.").unwrap(),
        ));
    }
    if kind == "cluster-pg" && matches!(name, "default.aurora-postgresql16" | "default.aurora-postgresql17" | "default.aurora-postgresql18" | "default.aurora-mysql8.0" | "default.aurora-mysql8.4") {
        return Ok(parameters::default_group(ctx, name.strip_prefix("default.").unwrap()));
    }
    let document: Option<String> = db.query_row("SELECT document FROM rds_resources WHERE account=?1 AND region=?2 AND kind=?3 AND name=?4",params![ctx.account,ctx.region,kind,name],|r|r.get(0)).optional()?;
    let document = document.ok_or_else(|| {
        let mut error = Error::new(
            if kind == "branch" {
                "BranchNotFound"
            } else if kind == "integration" {
                "IntegrationNotFoundFault"
            } else if kind == "shard-group" {
                "DBShardGroupNotFoundFault"
            } else if kind == "og" {
                "OptionGroupNotFoundFault"
            } else if kind == "es" {
                "SubscriptionNotFound"
            } else if matches!(kind, "pg" | "cluster-pg") {
                "DBParameterGroupNotFound"
            } else if kind == "cluster-auto-backup" || kind == "cluster-restore" {
                "DBClusterAutomatedBackupNotFoundFault"
            } else if kind == "auto-backup" || kind == "db-restore" {
                "DBInstanceAutomatedBackupNotFound"
            } else if kind == "data-group" {
                "DataGroupNotFoundFault"
            } else if kind == "cluster-group" {
                "DBClusterGroupNotFound"
            } else if kind == "cluster-group-snapshot" {
                "DBClusterGroupSnapshotNotFound"
            } else if kind == "cluster-snapshot" {
                "DBClusterSnapshotNotFoundFault"
            } else if kind == "snapshot" {
                "DBSnapshotNotFound"
            } else if kind == "cluster-endpoint" {
                "DBClusterEndpointNotFoundFault"
            } else if kind == "global-cluster" {
                "GlobalClusterNotFoundFault"
            } else if kind == "cluster" {
                "DBClusterNotFoundFault"
            } else if kind == "db" {
                "DBInstanceNotFound"
            } else if kind == "blue-green-deployment" {
                "BlueGreenDeploymentNotFoundFault"
            } else if kind == "ri" {
                "ReservedDBInstanceNotFound"
            } else if kind == "db-proxy" {
                "DBProxyNotFoundFault"
            } else if kind == "db-proxy-endpoint" {
                "DBProxyEndpointNotFoundFault"
            } else {
                "DBSubnetGroupNotFoundFault"
            },
            "RDS resource does not exist",
        );
        error.status = StatusCode::NOT_FOUND;
        error
    })?;
    Ok(serde_json::from_str(&document)?)
}
fn list(db: &Connection, ctx: &Context, kind: &str) -> Result<Vec<Value>, Error> {
    let mut statement=db.prepare("SELECT document FROM rds_resources WHERE account=?1 AND region=?2 AND kind=?3 ORDER BY name")?;
    statement
        .query_map(params![ctx.account, ctx.region, kind], |r| {
            r.get::<_, String>(0)
        })?
        .map(|v| Ok(serde_json::from_str(&v?)?))
        .collect()
}
fn absent(db: &Connection, ctx: &Context, kind: &str, name: &str) -> Result<(), Error> {
    match load(db, ctx, kind, name) {
        Ok(_) => Err(Error::new(
            if kind == "shard-group" {
                "DBShardGroupAlreadyExistsFault"
            } else if kind == "og" {
                "OptionGroupAlreadyExistsFault"
            } else if matches!(kind, "pg" | "cluster-pg") {
                "DBParameterGroupAlreadyExists"
            } else if kind == "cluster-group" {
                "DBClusterGroupAlreadyExists"
            } else if kind == "cluster-group-snapshot" {
                "DBClusterGroupSnapshotAlreadyExists"
            } else if kind == "cluster-snapshot" {
                "DBClusterSnapshotAlreadyExistsFault"
            } else if kind == "snapshot" {
                "DBSnapshotAlreadyExists"
            } else if kind == "cluster-endpoint" {
                "DBClusterEndpointAlreadyExistsFault"
            } else if kind == "global-cluster" {
                "GlobalClusterAlreadyExistsFault"
            } else if kind == "cluster" {
                "DBClusterAlreadyExistsFault"
            } else if kind == "db" {
                "DBInstanceAlreadyExists"
            } else {
                "DBSubnetGroupAlreadyExists"
            },
            "RDS resource already exists",
        )),
        Err(error) if error.status == StatusCode::NOT_FOUND => Ok(()),
        Err(error) => Err(error),
    }
}
fn save(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    name: &str,
    document: &Value,
) -> Result<(), Error> {
    db.execute("INSERT INTO rds_resources(account,region,kind,name,document) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(account,region,kind,name) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.region,kind,name,document.to_string()])?;
    Ok(())
}
fn public(mut document: Value) -> Value {
    if let Some(window) = document["BacktrackWindow"].as_i64().filter(|window| *window > 0)
        && let Ok(earliest) = backups::time(&document["Local"]["BacktrackEarliest"])
    {
        document["EarliestBacktrackTime"] = json!(earliest.max(chrono::Utc::now() - chrono::Duration::seconds(window)).to_rfc3339());
    }
    if document.get("DBClusterArn").is_some()
        && text(&document, "Engine").is_some_and(|engine| engine.starts_with("aurora-"))
        && document.get("ServerlessV2ScalingConfiguration").is_some()
    {
        document["ServerlessV2PlatformVersion"] = json!(instances::SERVERLESS_V2_PLATFORM_VERSION);
    }
    // Preserve proxies created before the PostgreSQL engine enum was corrected.
    if document.get("DBProxyName").is_some() && document["EngineFamily"] == "POSTGRES" {
        document["EngineFamily"] = json!("POSTGRESQL");
    }
    if document.get("DBClusterArn").is_some() && document["ReaderEndpoint"] == document["Endpoint"]
        && document["DBClusterMembers"].as_array().is_some_and(|members| members.iter().any(|member| member["IsClusterWriter"] == false))
    {
        document.as_object_mut().unwrap().remove("ReaderEndpoint");
    }
    if (document.get("DBClusterArn").is_some() && matches!(text(&document, "Status"), Some("available" | "stopped" | "failed"))
        || document.get("DBClusterIdentifier").is_none() && matches!(text(&document, "DBInstanceStatus"), Some("available" | "stopped" | "failed")))
        && document["BackupRetentionPeriod"].as_u64().unwrap_or(0) > 0
        && let Ok(window) = backups::window(&document)
        && window.get("EarliestTime").is_some()
    {
        document["EarliestRestorableTime"] = window["EarliestTime"].clone();
        document["LatestRestorableTime"] = window["LatestTime"].clone();
    }
    if let Some(map) = document.as_object_mut() {
        if let Some(tags) = map.remove("Tags")
            && (map.contains_key("DBInstanceIdentifier") || map.contains_key("DBClusterIdentifier") || map.contains_key("DBClusterGroupIdentifier") || map.contains_key("BranchName"))
            && !map.contains_key("DBClusterEndpointIdentifier")
            && let Some(tags) = tags.as_object()
        {
            map.insert(
                "TagList".into(),
                json!(
                    tags.iter()
                        .map(|(key, value)| json!({"Key":key,"Value":value}))
                        .collect::<Vec<_>>()
                ),
            );
        }
        map.remove("Local");
        map.remove("Parameters");
    }
    document
}
fn arn(ctx: &Context, kind: &str, name: &str) -> String {
    format!(
        "arn:{}:rds:{}:{}:{kind}:{name}",
        ctx.partition(),
        ctx.region,
        ctx.account
    )
}
fn resource<'a>(ctx: &Context, value: &'a str) -> Result<(&'a str, &'a str), Error> {
    let prefix = format!(
        "arn:{}:rds:{}:{}:",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let (kind, name) = value
        .strip_prefix(&prefix)
        .and_then(|v| v.split_once(':'))
        .ok_or_else(|| invalid("Resource ARN does not belong to this account and region"))?;
    if !matches!(kind, "branch" | "integration" | "shard-group" | "og" | "es" | "pg" | "cluster-pg" | "subgrp" | "db" | "cluster" | "snapshot" | "data-group" | "cluster-group" | "cluster-group-snapshot" | "cluster-snapshot" | "db-proxy" | "db-proxy-endpoint" | "cluster-endpoint" | "auto-backup" | "cluster-auto-backup" | "ri" | "blue-green-deployment") || name.is_empty() {
        return Err(invalid("Unsupported RDS resource ARN"));
    }
    Ok((kind, name))
}
fn mutable(name: &str) -> Result<(), Error> {
    if name.starts_with("default.") {
        return Err(invalid(
            "Default parameter groups cannot be modified or deleted",
        ));
    }
    Ok(())
}
fn name(input: &Value, key: &str) -> Result<String, Error> {
    let value = required(input, key)?.to_lowercase();
    let subnet = key == "DBSubnetGroupName";
    if value.len() > 255
        || !value.as_bytes()[0].is_ascii_alphabetic()
        || !value.bytes().all(|b| {
            b.is_ascii_alphanumeric()
                || if subnet {
                    b" ._-".contains(&b)
                } else {
                    b == b'-'
                }
        })
        || (!subnet && (value.ends_with('-') || value.contains("--")))
        || (value == "default"
            && !matches!(
                key,
                "DBSnapshotIdentifier" | "TargetDBSnapshotIdentifier" | "FinalDBSnapshotIdentifier"
            ))
    {
        return Err(invalid(format!("Invalid {key}")));
    }
    Ok(value)
}
fn description<'a>(input: &'a Value, key: &str) -> Result<&'a str, Error> {
    let value = required(input, key)?;
    if value.len() > 255 || value.chars().any(char::is_control) {
        return Err(invalid(
            "Descriptions must contain 1 to 255 printable characters",
        ));
    }
    Ok(value)
}
fn tags(input: &Value) -> Result<BTreeMap<String, String>, Error> {
    let mut tags = BTreeMap::new();
    for tag in members(input, "Tags")?.into_values() {
        let key = required(&tag, "Key")?;
        let value = text(&tag, "Value").unwrap_or_default();
        if key.chars().count() > 128
            || value.chars().count() > 256
            || key.to_lowercase().starts_with("aws:")
            || key.to_lowercase().starts_with("rds:")
            || !key
                .chars()
                .chain(value.chars())
                .all(|c| c.is_alphanumeric() || c.is_whitespace() || "_.:/=+-@".contains(c))
        {
            return Err(invalid("Invalid RDS tag"));
        }
        if tags.insert(key.to_owned(), value.to_owned()).is_some() {
            return Err(invalid("Duplicate tag key"));
        }
    }
    if tags.len() > 50 {
        return Err(invalid("A resource can have at most 50 tags"));
    }
    Ok(tags)
}
fn members(input: &Value, prefix: &str) -> Result<BTreeMap<usize, Value>, Error> {
    let member = match prefix {
        "MemberClusterOverrides" => "MemberClusterOverride",
        "DataGroupRestoreConfigurations" => "DataGroupRestoreConfiguration",
        "Tags" => "Tag",
        "AdditionalEncryptionContext" => "entry",
        "EventCategories" => "EventCategory",
        "SourceIds" => "SourceId",
        "Filters" => "Filter",
        "Values" => "Value",
        "ValuesToAdd" | "ValuesToRemove" => "AttributeValue",
        "Parameters" => "Parameter",
        "OptionsToInclude" => "OptionConfiguration",
        "OptionSettings" => "OptionSetting",
        "SubnetIds" => "SubnetIdentifier",
        "AvailabilityZones" => "AvailabilityZone",
        "VpcSecurityGroupIds" => "VpcSecurityGroupId",
        _ => "member",
    };
    let mut values = BTreeMap::new();
    for (key, value) in input
        .as_object()
        .ok_or_else(|| invalid("Expected Query fields"))?
    {
        if let Some(tail) = key.strip_prefix(&format!("{prefix}.{member}."))
            .or_else(|| key.strip_prefix(&format!("{prefix}.member."))) {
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
fn no_filters(input: &Value) -> Result<(), Error> {
    if input
        .as_object()
        .is_some_and(|v| v.keys().any(|k| k.starts_with("Filters.")))
    {
        return Err(invalid("Filters are not supported for this action"));
    }
    Ok(())
}
fn page(
    ctx: &Context,
    action: &str,
    input: &Value,
    key: &str,
    values: Vec<Value>,
) -> Result<Value, Error> {
    let (minimum, maximum, default) = match action {
        "DescribeDBLogFiles" => (1, usize::MAX, 100),
        "DescribeOrderableDBInstanceOptions" => (20, 1000, 100),
        "DescribeServerlessV2PlatformVersions" => (1, 200, 20),
        _ => (20, 100, 100),
    };
    let limit = text(input, "MaxRecords")
        .map(|v| {
            v.parse::<usize>()
                .ok()
                .filter(|n| (minimum..=maximum).contains(n))
                .ok_or_else(|| invalid(format!("MaxRecords must be {minimum} to {maximum}")))
        })
        .transpose()?
        .unwrap_or(default);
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

fn check_group_use(db: &Connection, ctx: &Context, kind: &str, name: &str) -> Result<(), Error> {
    if kind == "cluster-pg" {
        if list(db, ctx, "cluster")?.iter().any(|cluster| cluster["DBClusterParameterGroup"] == name) {
            return Err(Error::new("InvalidDBParameterGroupState", "A DB cluster uses this group"));
        }
        return Ok(());
    }
    if kind == "subgrp" && list(db, ctx, "cluster")?.iter().any(|cluster| cluster["DBSubnetGroup"] == name) {
        return Err(Error::new("InvalidDBSubnetGroupStateFault", "A DB cluster uses this group"));
    }
    for instance in list(db, ctx, "db")? {
        let referenced = if kind == "pg" {
            instance["DBParameterGroups"]
                .as_array()
                .is_some_and(|groups| groups.iter().any(|g| g["DBParameterGroupName"] == name))
        } else {
            instance["DBSubnetGroup"]["DBSubnetGroupName"] == name
        };
        if referenced {
            return Err(Error::new(
                if kind == "pg" {
                    "InvalidDBParameterGroupState"
                } else {
                    "InvalidDBSubnetGroupStateFault"
                },
                "A DB instance uses this group",
            ));
        }
    }
    Ok(())
}
