//! Persistent ECS clusters and immutable task-definition revisions.
use crate::{Context, Error, Store};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::collections::BTreeSet;

mod balancers;
mod alarms;
mod capacity;
mod scaling;
mod settings;
pub use scaling::handle as scaling_capacity;
mod credentials;
#[cfg(all(feature = "scheduler", feature = "discovery"))]
pub(crate) use credentials::PreparedRun;
mod definitions;
mod daemon_definitions;
mod daemons;
mod dependencies;
mod deployments;
mod discovery;
mod dns;
pub mod endpoints;
mod forward;
mod health;
mod images;
mod instances;
mod logs;
mod metrics;
mod network;
mod protection;
mod agent;
mod restart;
mod runtime;
mod state_changes;
mod native;
mod local;
#[cfg(feature = "discovery")]
mod role;
#[cfg(feature = "discovery")]
pub use role::reconcile as reconcile_roles;
mod secrets;
mod express;
mod gateways;
mod gateway_routes;
pub(crate) mod services;
mod service_connect;
mod volumes;
mod traffic;
mod tasksets;
pub use runtime::Tasks;

pub fn handle(store: &Store, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    handle_checked(store, ctx, action, input, &[], false, None, None, None)
}
#[cfg(feature = "discovery")]
pub async fn handle_discovered(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    if action == "CreateCluster" {
        return role::create(store, ctx, input, services).await;
    }
    let _role_operation = if action == "DeleteCluster" { Some(store.ecs_roles.lock().await) } else { None };
    let _traffic_operation = if matches!(action, "DeleteService" | "ContinueServiceDeployment" | "StopServiceDeployment") {
        Some(store.ecs_balancers.lock().await)
    } else { None };
    let external_service = if action == "CreateService" { tasksets::external(input) }
        else if action == "UpdateService" {
            let db = store.lock()?;
            let cluster = cluster(&db, ctx, input["cluster"].as_str().unwrap_or("default"))?;
            services::load_optional(&db, ctx, required(&cluster, "clusterArn")?, required(input, "service")?)?.is_some_and(|(doc,_)| tasksets::external(&doc))
        } else { false };
    if external_service { return handle_checked(store, ctx, action, input, &[], services.is_some(), None, None, None); }
    let zones = discovery::check(store, ctx, action, input, services).await?;
    let network = network::check(store, ctx, action, input, services).await?;
    let balancers = balancers::discovered::check(store, ctx, action, input, network.as_ref(), services).await?;
    handle_checked(store, ctx, action, input, &zones, services.is_some(), network.as_ref(), balancers.as_ref().map(|v| &v.checked), None)
}
fn handle_checked(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    zones: &[Value],
    discovery: bool,
    network: Option<&Value>,
    balancers: Option<&Value>,
    role_token: Option<&str>,
) -> Result<Value, Error> {
    if !input.is_object() {
        return Err(invalid("Expected a JSON object"));
    }
    if matches!(action, "CreateService" | "UpdateService") {
        // The Go SDK truncates epoch timestamps to milliseconds. Terraform
        // compares deployment creation with its request start; an instantaneous
        // local mutation can look older and bypass its deployment-health waiter.
        // Advance the clock before taking the store lock, preserving real times.
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let mut result = match action {
        "CreateExpressGatewayService" | "DescribeExpressGatewayService" | "UpdateExpressGatewayService" | "DeleteExpressGatewayService" =>
            express::handle(&tx, ctx, action, input, discovery)?,
        "CreateGateway" | "DescribeGateway" | "DeleteGateway" | "ListGateways" | "UpdateGateway" =>
            gateways::handle(&tx, ctx, action, input)?,
        "TagResource" | "UntagResource" | "ListTagsForResource"
            if input["resourceArn"].as_str().is_some_and(|arn| arn.contains(":gateway/")) =>
            gateways::handle(&tx, ctx, action, input)?,
        "AssociateGatewayWithCluster" | "DisassociateGatewayFromCluster" | "ListGatewayClusterAssociations"
        | "DescribeGatewayResources" | "DescribeGatewayRoute" | "ListGatewayRoutes" =>
            gateway_routes::handle(&tx, ctx, action, input)?,
        "UpdateContainerAgent"|"RegisterContainerInstance"|"DescribeContainerInstances"|"ListContainerInstances"|"UpdateContainerInstancesState"|"DeregisterContainerInstance"|"PutAttributes"|"ListAttributes"|"DeleteAttributes"=>instances::handle(&tx,ctx,action,input)?,
        "DescribeCapacityProviders" => capacity::describe(&tx,ctx,input)?,
        "CreateCapacityProvider" | "UpdateCapacityProvider" | "DeleteCapacityProvider" => capacity::change(&tx,ctx,action,input)?,
        "PutAccountSetting" | "PutAccountSettingDefault" | "DeleteAccountSetting" | "ListAccountSettings" => settings::handle(&tx,ctx,action,input)?,
        "CreateCluster" => {
            let name = cluster_name(input)?;
            let arn = arn(ctx, "cluster", name);
            let bound: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM ecs_clusters WHERE account=?1 AND region=?2 AND arn=?3 AND json_extract(document,'$.status')='ACTIVE' AND role_token IS NOT NULL)",params![ctx.account,ctx.region,arn],|r|r.get(0))?;
            #[cfg(feature = "iam")]
            if role_token.is_none() && !bound {
                crate::iam::ensure_service_linked_role(&tx, ctx, "ecs.amazonaws.com", None)?;
            }
            if let Some(existing) = load_cluster(&tx, ctx, name)?
                && existing["status"] == "ACTIVE"
            {
                if role_token.is_some() && !bound {
                    tx.execute("UPDATE ecs_clusters SET role_token=?1 WHERE account=?2 AND region=?3 AND arn=?4",params![role_token,ctx.account,ctx.region,arn])?;
                }
                json!({"cluster":existing})
            } else {
                let mut cluster = new_cluster(&tx, ctx, input)?;
                settings::cluster_defaults(&tx,ctx,&mut cluster)?;
                save_cluster(&tx, ctx, &cluster)?;
                tx.execute("UPDATE ecs_clusters SET role_token=?1 WHERE account=?2 AND region=?3 AND arn=?4",params![role_token,ctx.account,ctx.region,arn])?;
                json!({"cluster":cluster})
            }
        }
        "DescribeClusters" => {
            let requested = input.get("clusters").cloned().unwrap_or(json!(["default"]));
            let requested = strings(&requested, 100)?;
            let include = includes(
                input,
                &[
                    "ATTACHMENTS",
                    "CONFIGURATIONS",
                    "SETTINGS",
                    "STATISTICS",
                    "TAGS",
                ],
            )?;
            let mut found = Vec::new();
            let mut failures = Vec::new();
            for name in requested {
                match load_cluster(&tx, ctx, &name)? {
                    Some(mut cluster) => {
                        if include.contains(&"STATISTICS") {
                            let mut statistics = vec![];
                            for (name, launch, table, field, status) in [
                                (
                                    "runningEC2TasksCount",
                                    "EC2",
                                    "ecs_tasks",
                                    "lastStatus",
                                    "RUNNING",
                                ),
                                (
                                    "runningFargateTasksCount",
                                    "FARGATE",
                                    "ecs_tasks",
                                    "lastStatus",
                                    "RUNNING",
                                ),
                                (
                                    "pendingEC2TasksCount",
                                    "EC2",
                                    "ecs_tasks",
                                    "lastStatus",
                                    "PENDING",
                                ),
                                (
                                    "pendingFargateTasksCount",
                                    "FARGATE",
                                    "ecs_tasks",
                                    "lastStatus",
                                    "PENDING",
                                ),
                                (
                                    "activeEC2ServiceCount",
                                    "EC2",
                                    "ecs_services",
                                    "status",
                                    "ACTIVE",
                                ),
                                (
                                    "activeFargateServiceCount",
                                    "FARGATE",
                                    "ecs_services",
                                    "status",
                                    "ACTIVE",
                                ),
                                (
                                    "drainingEC2ServiceCount",
                                    "EC2",
                                    "ecs_services",
                                    "status",
                                    "DRAINING",
                                ),
                                (
                                    "drainingFargateServiceCount",
                                    "FARGATE",
                                    "ecs_services",
                                    "status",
                                    "DRAINING",
                                ),
                            ] {
                                let count: i64 = tx.query_row(&format!("SELECT count(*) FROM {table} WHERE cluster=?1 AND json_extract(document,'$.{field}')=?2 AND coalesce(json_extract(document,'$.launchType'), CASE WHEN json_extract(document,'$.capacityProviderStrategy[0].capacityProvider') IN ('FARGATE','FARGATE_SPOT') THEN 'FARGATE' WHEN EXISTS(SELECT 1 FROM ecs_capacity_providers cp WHERE cp.account={table}.account AND cp.region={table}.region AND json_extract(cp.document,'$.name')=json_extract({table}.document,'$.capacityProviderStrategy[0].capacityProvider') AND json_extract(cp.document,'$.type')='MANAGED_INSTANCES') THEN 'MANAGED_INSTANCES' ELSE 'EC2' END)=?3"),params![required(&cluster,"clusterArn")?,status,launch],|r|r.get(0))?;
                                statistics.push(json!({"name":name,"value":count.to_string()}));
                            }
                            cluster["statistics"] = json!(statistics);
                        }
                        if include.contains(&"ATTACHMENTS") {
                            cluster["attachments"] = json!([]);
                        }
                        for (field, flag) in [
                            ("configuration", "CONFIGURATIONS"),
                            ("settings", "SETTINGS"),
                            ("tags", "TAGS"),
                        ] {
                            if !include.contains(&flag) {
                                cluster.as_object_mut().expect("cluster").remove(field);
                            }
                        }
                        found.push(cluster);
                    }
                    None => failures.push(json!({"arn":name,"reason":"MISSING"})),
                }
            }
            json!({"clusters":found,"failures":failures})
        }
        "ListClusters" => {
            let mut stmt=tx.prepare("SELECT arn FROM ecs_clusters WHERE account=?1 AND region=?2 AND json_extract(document,'$.status')='ACTIVE' ORDER BY arn")?;
            let values = stmt
                .query_map(params![ctx.account, ctx.region], |row| {
                    row.get::<_, String>(0)
                })?
                .map(|v| v.map(Value::String))
                .collect::<Result<Vec<_>, _>>()?;
            page(ctx, action, input, "clusterArns", values)?
        }
        "UpdateCluster" | "UpdateClusterSettings" | "PutClusterCapacityProviders" => {
            let mut cluster = cluster(&tx, ctx, required(input, "cluster")?)?;
            if cluster["status"] != "ACTIVE" {
                return Err(missing_cluster());
            }
            if action == "UpdateClusterSettings" && input.get("settings").is_none() {
                return Err(invalid("settings is required"));
            }
            if action == "PutClusterCapacityProviders"
                && (input.get("capacityProviders").is_none()
                    || input.get("defaultCapacityProviderStrategy").is_none())
            {
                return Err(invalid(
                    "capacityProviders and defaultCapacityProviderStrategy are required",
                ));
            }
            update_cluster(&tx, ctx, &mut cluster, input)?;
            let in_use: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM ecs_services, json_each(ecs_services.document,'$.capacityProviderStrategy') AS strategy WHERE cluster=?1 AND json_extract(ecs_services.document,'$.status')!='INACTIVE' AND NOT EXISTS(SELECT 1 FROM json_each(?2) WHERE value=json_extract(strategy.value,'$.capacityProvider'))) OR EXISTS(SELECT 1 FROM ecs_services, json_each(ecs_services.document,'$.taskSets') AS taskset, json_each(taskset.value,'$.capacityProviderStrategy') AS strategy WHERE cluster=?1 AND json_extract(ecs_services.document,'$.status')!='INACTIVE' AND NOT EXISTS(SELECT 1 FROM json_each(?2) WHERE value=json_extract(strategy.value,'$.capacityProvider'))) OR EXISTS(SELECT 1 FROM ecs_tasks WHERE cluster=?1 AND json_extract(document,'$.lastStatus')!='STOPPED' AND json_extract(document,'$.capacityProviderName') IS NOT NULL AND NOT EXISTS(SELECT 1 FROM json_each(?2) WHERE value=json_extract(ecs_tasks.document,'$.capacityProviderName')))",params![required(&cluster,"clusterArn")?,cluster["capacityProviders"].to_string()],|r|r.get(0))?;
            let daemon_use:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM ecs_daemons d,json_each(d.internal,'$.providers') p WHERE d.cluster=?1 AND NOT EXISTS(SELECT 1 FROM json_each(?2) provider WHERE p.value=?3||provider.value))",params![required(&cluster,"clusterArn")?,cluster["capacityProviders"].to_string(),arn(ctx,"capacity-provider","")],|r|r.get(0))?;
            if in_use || daemon_use {
                return Err(Error::new(
                    "ClientException",
                    "A removed capacity provider is still used by a service, daemon or task",
                ));
            }
            save_cluster(&tx, ctx, &cluster)?;
            json!({"cluster":cluster})
        }
        "DeleteCluster" => {
            let mut cluster = cluster(&tx, ctx, required(input, "cluster")?)?;
            let daemons:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM ecs_daemons WHERE cluster=?1)",[required(&cluster,"clusterArn")?],|r|r.get(0))?;
            if daemons{return Err(Error::new("ClusterContainsServicesException","Delete cluster daemons first"));}
            if cluster["registeredContainerInstancesCount"].as_u64().unwrap_or(0)>0 {
                return Err(Error::new("ClusterContainsContainerInstancesException","Deregister container instances before deleting the cluster"));
            }
            let active: bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM ecs_services WHERE cluster=?1 AND json_extract(document,'$.status')!='INACTIVE')",[required(&cluster,"clusterArn")?],|r|r.get(0))?;
            if active {
                return Err(Error::new(
                    "ClusterContainsServicesException",
                    "Delete the cluster services first",
                ));
            }
            let running: bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM ecs_tasks WHERE cluster=?1 AND json_extract(document,'$.lastStatus')!='STOPPED')",[required(&cluster,"clusterArn")?],|r|r.get(0))?;
            if running {
                return Err(Error::new(
                    "ClusterContainsTasksException",
                    "Stop the cluster tasks before deleting it",
                ));
            }
            tx.execute(
                "DELETE FROM ecs_requests WHERE cluster=?1",
                [required(&cluster, "clusterArn")?],
            )?;
            tx.execute("DELETE FROM ecs_gateway_clusters WHERE cluster=?1", [required(&cluster, "clusterArn")?])?;
            cluster["status"] = json!("INACTIVE");
            save_cluster(&tx, ctx, &cluster)?;
            tx.execute("UPDATE ecs_clusters SET role_token=NULL WHERE account=?1 AND region=?2 AND arn=?3",params![ctx.account,ctx.region,required(&cluster,"clusterArn")?])?;
            json!({"cluster":cluster})
        }
        "CreateTaskSet" | "DescribeTaskSets" | "UpdateTaskSet" | "DeleteTaskSet" | "UpdateServicePrimaryTaskSet" => tasksets::handle(&tx, ctx, action, input, discovery, network)?,
        "UpdateTaskProtection" | "GetTaskProtection" => protection::handle(&tx, ctx, action, input)?,
        "ListServicesByNamespace" => service_connect::list(&tx,ctx,input)?,
        "CreateService" | "DescribeServices" | "ListServices" | "UpdateService"
        | "DeleteService" => services::handle(&tx, ctx, action, input, zones, discovery, network, balancers)?,
        "ContinueServiceDeployment" | "StopServiceDeployment" => traffic::control(&tx, ctx, action, input)?,
        "ListServiceDeployments" | "DescribeServiceDeployments" | "DescribeServiceRevisions" => {
            deployments::handle(&tx, ctx, action, input)?
        }
        "TagResource" | "UntagResource" | "ListTagsForResource" if input["resourceArn"].as_str().is_some_and(|s|s.contains(":daemon/")) => daemons::handle(&tx,ctx,action,input,None)?,
        action if daemons::handles(action) => daemons::handle(&tx,ctx,action,input,None)?,
        "RegisterDaemonTaskDefinition" | "DescribeDaemonTaskDefinition" | "ListDaemonTaskDefinitions" | "DeleteDaemonTaskDefinition" => daemon_definitions::handle(&tx,ctx,action,input)?,
        "TagResource" | "UntagResource" | "ListTagsForResource" if input["resourceArn"].as_str().is_some_and(|s|s.contains(":daemon-task-definition/")) => daemon_definitions::handle(&tx,ctx,action,input)?,
        "RegisterTaskDefinition"
        | "DescribeTaskDefinition"
        | "ListTaskDefinitions"
        | "ListTaskDefinitionFamilies"
        | "DeregisterTaskDefinition"
        | "DeleteTaskDefinitions" => definitions::handle(&tx, ctx, action, input)?,
        "TagResource" | "UntagResource" | "ListTagsForResource" => {
            let resource = required(input, "resourceArn")?;
            if !resource.starts_with("arn:") {
                return Err(invalid("resourceArn must be an ARN"));
            }
            let is_instance=resource_name(ctx,"container-instance",resource).is_some();
            let is_cluster = resource_name(ctx, "cluster", resource).is_some();
            let is_provider = resource_name(ctx, "capacity-provider", resource).is_some();
            let is_task = resource_name(ctx, "task", resource).is_some();
            let is_service = resource_name(ctx, "service", resource).is_some();
            let is_task_set = resource_name(ctx, "task-set", resource).is_some();
            let mut value = if is_instance {instances::resource(&tx,ctx,resource)?} else if is_cluster {
                cluster(&tx, ctx, resource)?
            } else if is_provider {
                capacity::load(&tx,ctx,resource)?
            } else if is_task_set {
                let (doc, _, i) = tasksets::resource(&tx, ctx, resource)?;
                doc["taskSets"][i].clone()
            } else if is_service {
                let saved:Option<String>=tx.query_row("SELECT document FROM ecs_services WHERE account=?1 AND region=?2 AND arn=?3",params![ctx.account,ctx.region,resource],|r|r.get(0)).optional()?;
                serde_json::from_str(
                    &saved.ok_or_else(|| {
                        Error::new("ServiceNotFoundException", "Service not found")
                    })?,
                )?
            } else if is_task {
                let saved: Option<String> = tx
                    .query_row(
                        "SELECT document FROM ecs_tasks WHERE account=?1 AND region=?2 AND arn=?3",
                        params![ctx.account, ctx.region, resource],
                        |r| r.get(0),
                    )
                    .optional()?;
                serde_json::from_str(&saved.ok_or_else(|| invalid("Task not found"))?)?
            } else {
                definitions::load(&tx, ctx, resource)?
            };
            let mut current = value
                .get("tags")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            if action == "TagResource" {
                for tag in tags(&input["tags"])?.as_array().expect("tags") {
                    current.retain(|old| old["key"] != tag["key"]);
                    current.push(tag.clone());
                }
                if current
                    .iter()
                    .filter(|tag| {
                        !tag["key"]
                            .as_str()
                            .unwrap_or_default()
                            .to_ascii_lowercase()
                            .starts_with("aws:")
                    })
                    .count()
                    > 50
                {
                    return Err(invalid("A resource can have at most 50 tags"));
                }
            } else if action == "UntagResource" {
                let keys = strings(&input["tagKeys"], 50)?;
                if keys
                    .iter()
                    .any(|key| key.to_ascii_lowercase().starts_with("aws:"))
                {
                    return Err(invalid("AWS-managed tags cannot be removed"));
                }
                current.retain(|tag| !keys.iter().any(|key| tag["key"] == *key));
            }
            value["tags"] = json!(current);
            if action == "ListTagsForResource" {
                json!({"tags":current})
            } else {
                if is_instance {instances::save(&tx,ctx,&value)?;} else if is_cluster {
                    save_cluster(&tx, ctx, &value)?;
                } else if is_provider {
                    capacity::save(&tx,ctx,&value)?;
                } else if is_task_set {
                    let (mut doc, private, i) = tasksets::resource(&tx, ctx, resource)?;
                    doc["taskSets"][i] = value;
                    services::save(&tx, ctx, &doc, &private)?;
                } else if is_service {
                    tx.execute(
                        "UPDATE ecs_services SET document=?1 WHERE arn=?2",
                        params![value.to_string(), resource],
                    )?;
                } else if is_task {
                    tx.execute(
                        "UPDATE ecs_tasks SET document=?1 WHERE arn=?2",
                        params![value.to_string(), resource],
                    )?;
                } else {
                    definitions::save(&tx, ctx, &value)?;
                }
                json!({})
            }
        }
        _ => return Err(Error::unsupported(action)),
    };
    if action == "CreateService" {
        metrics::bind(
            &tx,
            ctx,
            required(&result["service"], "serviceArn")?,
            discovery,
        )?;
    }
    // ECS exposes connector details on service revisions, not the service itself.
    if matches!(action, "CreateService" | "UpdateService" | "DescribeServices" | "DeleteService") {
        let services = if action == "DescribeServices" {
            result["services"].as_array_mut().expect("services").as_mut_slice()
        } else {
            std::slice::from_mut(&mut result["service"])
        };
        for service in services {
            if let Some(fields) = service.as_object_mut() {
                fields.remove("gatewayConnectors");
                fields.remove("gatewayConnections");
            }
        }
    }
    tx.commit()?;
    Ok(result)
}

fn cluster_name(input: &Value) -> Result<&str, Error> {
    let name = input.get("clusterName").map_or(Ok("default"), |v| {
        v.as_str().ok_or_else(|| invalid("clusterName must be a string"))
    })?;
    valid_name(name, 255)?;
    Ok(name)
}
fn new_cluster(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let name=cluster_name(input)?;
    let mut cluster=json!({"clusterArn":arn(ctx,"cluster",name),"clusterName":name,"status":"ACTIVE",
        "registeredContainerInstancesCount":0,"runningTasksCount":0,"pendingTasksCount":0,"activeServicesCount":0,
        "settings":[],"capacityProviders":[],"defaultCapacityProviderStrategy":[],"tags":[]});
    update_cluster(db, ctx, &mut cluster,input)?;
    if let Some(value)=input.get("tags") { cluster["tags"]=tags(value)?; }
    Ok(cluster)
}
fn update_cluster(db: &Connection, ctx: &Context, cluster: &mut Value, input: &Value) -> Result<(), Error> {
    if let Some(settings) = input.get("settings") {
        let settings = settings
            .as_array()
            .ok_or_else(|| invalid("settings must be a list"))?;
        let mut names = BTreeSet::new();
        for setting in settings {
            if required(setting, "name")? != "containerInsights"
                || !matches!(
                    required(setting, "value")?,
                    "enabled" | "disabled" | "enhanced"
                )
                || !names.insert(required(setting, "name")?)
            {
                return Err(invalid("Invalid or duplicate cluster setting"));
            }
        }
    }
    if let Some(providers) = input.get("capacityProviders") {
        let mut seen = BTreeSet::new();
        for provider in strings(providers, 20)? {
            valid_name(&provider, 255)?;
            if !seen.insert(provider.clone()) { return Err(invalid("Duplicate capacity provider")); }
            if !matches!(provider.as_str(), "FARGATE" | "FARGATE_SPOT") {
                let found = capacity::load(db, ctx, &provider)?;
                if found.get("cluster").is_some_and(|v|v!=&cluster["clusterArn"]) {return Err(invalid("Managed Instances provider belongs to another cluster"));}
                if found["status"] != "ACTIVE" { return Err(invalid("Capacity provider is not active")); }
                let associated: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM ecs_clusters,json_each(ecs_clusters.document,'$.capacityProviders') p WHERE account=?1 AND region=?2 AND arn!=?3 AND json_extract(ecs_clusters.document,'$.status')='ACTIVE' AND p.value=?4)",params![ctx.account,ctx.region,required(cluster,"clusterArn")?,provider],|r|r.get(0))?;
                if associated { return Err(invalid("Capacity provider already belongs to another cluster")); }

            }
        }
    }
    for field in ["configuration", "serviceConnectDefaults"] {
        if let Some(value) = input.get(field)
            && !value.is_object()
        {
            return Err(invalid(format!("{field} must be an object")));
        }
    }
    for field in [
        "configuration",
        "serviceConnectDefaults",
        "settings",
        "capacityProviders",
        "defaultCapacityProviderStrategy",
    ] {
        if let Some(value) = input.get(field) {
            cluster[field] = if field == "serviceConnectDefaults" { service_connect::defaults(db,ctx,value)? } else { value.clone() };
        }
    }
    capacity::validate(db, ctx, cluster, &cluster["defaultCapacityProviderStrategy"])?;
    Ok(())
}
fn load_cluster(db: &Connection, ctx: &Context, name: &str) -> Result<Option<Value>, Error> {
    let id = if name.starts_with("arn:") {
        name.to_owned()
    } else {
        arn(ctx, "cluster", name)
    };
    // Older nonstandard-region catalogs used arn:aws. Keep those identities
    // reachable by name without rewriting saved references or Terraform state.
    let legacy = (!name.starts_with("arn:")).then(||format!("arn:aws:ecs:{}:{}:cluster/{name}",ctx.region,ctx.account));
    let saved: Option<String> = db
        .query_row(
            "SELECT document FROM ecs_clusters WHERE account=?1 AND region=?2 AND (arn=?3 OR arn=?4) ORDER BY arn=?3 DESC LIMIT 1",
            params![ctx.account, ctx.region, id, legacy],
            |r| r.get(0),
        )
        .optional()?;
    let Some(saved) = saved else { return Ok(None) };
    let mut value: Value = serde_json::from_str(&saved)?;
    let (running,pending):(i64,i64)=db.query_row("SELECT coalesce(sum(json_extract(document,'$.lastStatus')='RUNNING'),0),coalesce(sum(json_extract(document,'$.lastStatus')='PENDING'),0) FROM ecs_tasks WHERE cluster=?1",[required(&value,"clusterArn")?],|r|Ok((r.get(0)?,r.get(1)?)))?;
    let services:i64=db.query_row("SELECT count(*) FROM ecs_services WHERE cluster=?1 AND json_extract(document,'$.status')='ACTIVE'",[required(&value,"clusterArn")?],|r|r.get(0))?;
    let instances:i64=db.query_row("SELECT count(*) FROM ecs_container_instances WHERE account=?1 AND region=?2 AND cluster=?3 AND json_extract(document,'$.status')!='INACTIVE'",params![ctx.account,ctx.region,required(&value,"clusterArn")?],|r|r.get(0))?;
    value["registeredContainerInstancesCount"]=json!(instances);
    value["activeServicesCount"] = json!(services);
    value["runningTasksCount"] = json!(running);
    value["pendingTasksCount"] = json!(pending);
    Ok(Some(value))
}
fn cluster(db: &Connection, ctx: &Context, name: &str) -> Result<Value, Error> {
    load_cluster(db, ctx, name)?.ok_or_else(missing_cluster)
}
fn save_cluster(db: &Connection, ctx: &Context, value: &Value) -> Result<(), Error> {
    db.execute("INSERT INTO ecs_clusters(account,region,arn,document) VALUES (?1,?2,?3,?4) ON CONFLICT(account,region,arn) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.region,required(value,"clusterArn")?,value.to_string()])?;
    Ok(())
}
fn arn(ctx: &Context, kind: &str, name: &str) -> String {
    format!("arn:{}:ecs:{}:{}:{kind}/{name}", ctx.partition(), ctx.region, ctx.account)
}
fn resource_name<'a>(ctx: &Context, kind: &str, reference: &'a str) -> Option<&'a str> {
    reference.strip_prefix(&arn(ctx, kind, "")).or_else(||reference.strip_prefix(&format!("arn:aws:ecs:{}:{}:{kind}/",ctx.region,ctx.account)))
}
fn invalid(message: impl Into<String>) -> Error {
    Error::new("InvalidParameterException", message)
}
fn missing_cluster() -> Error {
    Error::new("ClusterNotFoundException", "Cluster not found")
}
fn required<'a>(input: &'a Value, field: &str) -> Result<&'a str, Error> {
    input[field]
        .as_str()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid(format!("{field} is required")))
}
fn valid_name(name: &str, max: usize) -> Result<(), Error> {
    if name.is_empty()
        || name.len() > max
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        Err(invalid(
            "Names must contain letters, digits, hyphens or underscores",
        ))
    } else {
        Ok(())
    }
}
fn strings(value: &Value, max: usize) -> Result<Vec<String>, Error> {
    let values = value
        .as_array()
        .filter(|v| v.len() <= max)
        .ok_or_else(|| invalid("Invalid list length"))?;
    values
        .iter()
        .map(|v| {
            v.as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .ok_or_else(|| invalid("Expected nonempty strings"))
        })
        .collect()
}
fn includes<'a>(input: &'a Value, allowed: &[&str]) -> Result<Vec<&'a str>, Error> {
    let Some(value) = input.get("include") else {
        return Ok(vec![]);
    };
    value
        .as_array()
        .ok_or_else(|| invalid("Invalid include list"))?
        .iter()
        .map(|v| {
            v.as_str()
                .filter(|v| allowed.contains(v))
                .ok_or_else(|| invalid("Invalid include value"))
        })
        .collect()
}
fn tags(value: &Value) -> Result<Value, Error> {
    let tags = value
        .as_array()
        .filter(|v| v.len() <= 50)
        .ok_or_else(|| invalid("Expected at most 50 tags"))?;
    let mut keys = BTreeSet::new();
    let mut result = vec![];
    for tag in tags {
        let key = required(tag, "key")?;
        let value = tag.get("value").map_or(Ok(""), |v| {
            v.as_str()
                .ok_or_else(|| invalid("Tag values must be strings"))
        })?;
        if key.chars().count() > 128
            || key.to_ascii_lowercase().starts_with("aws:")
            || value.chars().count() > 256
            || !keys.insert(key)
        {
            return Err(invalid("Invalid or duplicate tag"));
        }
        result.push(json!({"key":key,"value":value}));
    }
    Ok(json!(result))
}
fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}
fn page(
    ctx: &Context,
    action: &str,
    input: &Value,
    field: &str,
    values: Vec<Value>,
) -> Result<Value, Error> {
    let limit = input.get("maxResults").map_or(Ok(100), |v| {
        v.as_u64()
            .filter(|n| *n > 0 && *n <= 100)
            .ok_or_else(|| invalid("maxResults must be between 1 and 100"))
    })? as usize;
    let mut filters = input.clone();
    filters
        .as_object_mut()
        .ok_or_else(|| invalid("Expected an object"))?
        .remove("nextToken");
    filters
        .as_object_mut()
        .expect("object")
        .remove("maxResults");
    let scope = json!([ctx.account, ctx.region, action, filters]);
    let offset = if let Some(token) = input.get("nextToken") {
        let bad = || invalid("Invalid nextToken");
        let raw = URL_SAFE_NO_PAD
            .decode(token.as_str().filter(|s| s.len() <= 8192).ok_or_else(bad)?)
            .map_err(|_| bad())?;
        let decoded: Value = serde_json::from_slice(&raw).map_err(|_| bad())?;
        if decoded["scope"] != scope {
            return Err(bad());
        }
        decoded["offset"]
            .as_u64()
            .filter(|n| *n <= values.len() as u64)
            .ok_or_else(bad)? as usize
    } else {
        0
    };
    let end = offset.saturating_add(limit).min(values.len());
    let mut result = json!({field:values[offset..end]});
    if end < values.len() {
        result["nextToken"] =
            json!(URL_SAFE_NO_PAD.encode(json!({"scope":scope,"offset":end}).to_string()));
    }
    Ok(result)
}
