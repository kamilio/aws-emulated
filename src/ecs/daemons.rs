//! Daemons execute installed telemetry programs only with --ecs-local.
//! Instance provider comes from its ecs.capacity-provider attribute or the sole
//! managed provider associated with its cluster; ambiguous placement is skipped.
//! Managed-host replacement, critical daemons, alarms and staged drain/bake are unsupported.
use super::*;

pub(super) fn handles(action: &str) -> bool {
    matches!(
        action,
        "CreateDaemon"
            | "UpdateDaemon"
            | "DeleteDaemon"
            | "DescribeDaemon"
            | "ListDaemons"
            | "DescribeDaemonRevisions"
            | "DescribeDaemonDeployments"
            | "ListDaemonDeployments"
    )
}
fn load(db: &Connection, ctx: &Context, id: &str) -> Result<(Value, Value), Error> {
    let row:Option<(String,String)>=db.query_row("SELECT document,internal FROM ecs_daemons WHERE partition=?1 AND account=?2 AND region=?3 AND arn=?4",params![ctx.partition(),ctx.account,ctx.region,id],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let (doc, internal) =
        row.ok_or_else(|| Error::new("ClientException", "Daemon does not exist"))?;
    Ok((
        serde_json::from_str(&doc)?,
        serde_json::from_str(&internal)?,
    ))
}
fn save(db: &Connection, ctx: &Context, doc: &Value, internal: &Value) -> Result<(), Error> {
    db.execute("UPDATE ecs_daemons SET document=?1,internal=?2 WHERE partition=?3 AND account=?4 AND region=?5 AND arn=?6",params![doc.to_string(),internal.to_string(),ctx.partition(),ctx.account,ctx.region,required(doc,"daemonArn")?])?;
    Ok(())
}
fn definition(db: &Connection, ctx: &Context, reference: &str) -> Result<Value, Error> {
    let doc = daemon_definitions::load(db, ctx, reference)?;
    if doc["status"] != "ACTIVE" {
        return Err(invalid("Daemon definition must be ACTIVE"));
    }
    for key in ["taskRoleArn", "executionRoleArn"] {
        if doc.get(key).is_some() {
            return Err(Error::unsupported("Local daemon roles"));
        }
    }
    if doc["pidMode"] != "none"
        || doc["ipcMode"] != "none"
        || doc["volumes"].as_array().is_some_and(|v| !v.is_empty())
    {
        return Err(Error::unsupported(
            "Local daemons require isolated default namespaces and no volumes",
        ));
    }
    if doc["containerDefinitions"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|c| {
            c["privileged"] == true
                || c.get("secrets").is_some()
                || c.get("repositoryCredentials").is_some()
                || c.get("logConfiguration").is_some()
        })
    {
        return Err(Error::unsupported(
            "Local daemon privileged mode, credentials and remote logging",
        ));
    }
    let mut runtime = doc.clone();
    runtime["taskDefinitionArn"] = doc["daemonTaskDefinitionArn"].clone();
    runtime.as_object_mut().unwrap().remove("pidMode");
    runtime.as_object_mut().unwrap().remove("ipcMode");
    runtime["networkMode"] = json!("host");
    definitions::validate(&mut runtime)?;
    Ok(runtime)
}
fn providers(
    db: &Connection,
    ctx: &Context,
    cluster: &Value,
    input: &Value,
) -> Result<Vec<String>, Error> {
    let providers = strings(&input["capacityProviderArns"], 20)?;
    if providers.is_empty() {
        return Err(invalid("At least one capacity provider is required"));
    }
    let mut seen = BTreeSet::new();
    for provider in &providers {
        if !provider.starts_with(&arn(ctx, "capacity-provider", "")) || !seen.insert(provider) {
            return Err(invalid("Invalid or duplicate capacity provider ARN"));
        }
        let doc = capacity::load(db, ctx, provider)?;
        if doc["type"] != "MANAGED_INSTANCES"
            || doc["status"] != "ACTIVE"
            || doc["cluster"] != cluster["clusterArn"]
        {
            return Err(invalid(
                "Daemons require active managed instance providers in this cluster",
            ));
        }
    }
    Ok(providers)
}
fn configuration(input: &Value) -> Result<(), Error> {
    if input.get("critical").is_none_or(|v| v != false) {
        return Err(Error::unsupported(
            "Local daemons require critical=false; replacing managed host instances is unavailable",
        ));
    }
    if input
        .get("enableExecuteCommand")
        .is_some_and(|v| v != false)
    {
        return Err(Error::unsupported("Daemon execute command"));
    }
    if input
        .get("propagateTags")
        .is_some_and(|v| !matches!(v.as_str(), Some("DAEMON" | "NONE")))
    {
        return Err(invalid("Invalid propagateTags"));
    }
    if input
        .get("enableECSManagedTags")
        .is_some_and(|v| !v.is_boolean())
    {
        return Err(invalid("enableECSManagedTags must be boolean"));
    }
    if let Some(config) = input.get("deploymentConfiguration") {
        if !config.is_object() {
            return Err(invalid("Invalid deploymentConfiguration"));
        }
        if config.get("alarms").is_some()
            || config.get("bakeTimeInMinutes").is_some_and(|v| v != 0)
            || config
                .get("drainPercent")
                .is_some_and(|v| v.as_f64() != Some(100.0))
        {
            return Err(Error::unsupported(
                "Local daemon deployments require drainPercent=100, zero bake time and no alarms",
            ));
        }
    }
    Ok(())
}
fn scoped_page(
    ctx: &Context,
    action: &str,
    input: &Value,
    key: &str,
    rows: Vec<Value>,
) -> Result<Value, Error> {
    let mut input = input.clone();
    input["_partition"] = json!(ctx.partition());
    page(ctx, action, &input, key, rows)
}
fn response(doc: &Value) -> Value {
    let mut result = json!({"daemonArn":doc["daemonArn"],"status":doc["status"],"createdAt":doc["createdAt"],"deploymentArn":doc["deploymentArn"]});
    if let Some(at) = doc.get("updatedAt") {
        result["updatedAt"] = at.clone();
    }
    result
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
    tasks: Option<&runtime::Tasks>,
) -> Result<Value, Error> {
    if matches!(action, "CreateDaemon" | "UpdateDaemon") {
        let tasks=tasks.filter(|tasks|tasks.local.is_some()).ok_or_else(||Error::unsupported("Daemon scheduling requires explicit --ecs-local manifest; VM and container runtimes are unsupported"))?;
        let creating = action == "CreateDaemon";
        let (mut doc, mut internal) = if creating {
            valid_name(required(input, "daemonName")?, 255)?;
            let cluster = cluster(db, ctx, input["clusterArn"].as_str().unwrap_or("default"))?;
            if cluster["status"] != "ACTIVE" {
                return Err(missing_cluster());
            }
            let name = required(input, "daemonName")?;
            let existing:Option<String>=db.query_row("SELECT arn FROM ecs_daemons WHERE partition=?1 AND account=?2 AND region=?3 AND cluster=?4 AND name=?5",params![ctx.partition(),ctx.account,ctx.region,cluster["clusterArn"].as_str(),name],|r|r.get(0)).optional()?;
            if let Some(existing) = existing {
                let (doc, internal) = load(db, ctx, &existing)?;
                if input.get("clientToken").is_some() && internal["createInput"] == *input {
                    return Ok(response(&doc));
                }
                return Err(Error::new("ClientException", "Daemon name already exists"));
            }
            let daemon = arn(
                ctx,
                "daemon",
                &format!("{}/{}", required(&cluster, "clusterName")?, name),
            );
            (
                json!({"daemonArn":daemon,"clusterArn":cluster["clusterArn"],"status":"ACTIVE","createdAt":now(),"currentRevisions":[]}),
                json!({"name":name,"createInput":input,"tags":tags(input.get("tags").unwrap_or(&json!([])))?}),
            )
        } else {
            load(db, ctx, required(input, "daemonArn")?)?
        };
        if doc["status"] != "ACTIVE" {
            return Err(invalid("Daemon is being deleted"));
        }
        if let Some(token) = input.get("clientToken") {
            if !token.as_str().is_some_and(|s| {
                !s.is_empty() && s.len() <= 36 && s.bytes().all(|b| (33..=126).contains(&b))
            }) {
                return Err(invalid("Invalid clientToken"));
            }
        }
        let mut config=internal.get("config").cloned().unwrap_or_else(||json!({"critical":true,"propagateTags":"NONE","enableECSManagedTags":false,"enableExecuteCommand":false}));
        for key in [
            "critical",
            "propagateTags",
            "enableECSManagedTags",
            "enableExecuteCommand",
            "deploymentConfiguration",
            "daemonTaskDefinitionArn",
            "capacityProviderArns",
        ] {
            if let Some(v) = input.get(key) {
                config[key] = v.clone();
            }
        }
        configuration(&config)?;
        let cluster = cluster(db, ctx, required(&doc, "clusterArn")?)?;
        let providers = providers(db, ctx, &cluster, &config)?;
        let definition = definition(db, ctx, required(input, "daemonTaskDefinitionArn")?)?;
        runtime::validate_run(db, ctx, &json!({"launchType":"EC2"}), &definition)?;
        tasks.local.as_ref().unwrap().validate(&definition, db, 1)?;
        let name = required(&internal, "name")?;
        let cluster_name = required(&cluster, "clusterName")?;
        let revision = arn(
            ctx,
            "daemon-revision",
            &format!("{cluster_name}/{name}/{}", uuid::Uuid::new_v4().simple()),
        );
        let deployment = arn(
            ctx,
            "daemon-deployment",
            &format!("{cluster_name}/{name}/{}", uuid::Uuid::new_v4().simple()),
        );
        let revision_doc = json!({"daemonRevisionArn":revision,"daemonArn":doc["daemonArn"],"clusterArn":doc["clusterArn"],"daemonTaskDefinitionArn":definition["daemonTaskDefinitionArn"],"createdAt":now(),"containerImages":[],"critical":false,"propagateTags":config["propagateTags"],"enableECSManagedTags":config["enableECSManagedTags"],"enableExecuteCommand":false});
        let deployment_doc = json!({"daemonDeploymentArn":deployment,"clusterArn":doc["clusterArn"],"status":"IN_PROGRESS","statusReason":"Waiting for eligible local instances and observed task state","createdAt":now(),"startedAt":now(),"targetDaemonRevision":{"arn":revision,"capacityProviders":[],"totalRunningInstanceCount":0,"totalWithoutDaemonInstanceCount":0,"totalDrainingInstanceCount":0},"sourceDaemonRevisions":[],"deploymentConfiguration":{"drainPercent":100.0,"bakeTimeInMinutes":0}});
        let mut deployment_doc = deployment_doc;
        deployment_doc["sourceDaemonRevisions"]=json!(doc["currentRevisions"].as_array().into_iter().flatten().map(|r|json!({"arn":r["arn"],"capacityProviders":[],"totalRunningInstanceCount":r["totalRunningCount"],"totalWithoutDaemonInstanceCount":r["totalWithoutDaemonCount"],"totalDrainingInstanceCount":r["totalRunningCount"]})).collect::<Vec<_>>());
        if let Some(previous) = doc["deploymentArn"].as_str() {
            db.execute("UPDATE ecs_daemon_deployments SET document=json_set(document,'$.status','STOPPED','$.stoppedAt',?2,'$.statusReason','Superseded by a newer deployment') WHERE arn=?1 AND json_extract(document,'$.status')='IN_PROGRESS'",params![previous,now()])?;
        }
        doc["deploymentArn"] = json!(deployment);
        doc["updatedAt"] = json!(now());
        internal["config"] = config;
        internal["providers"] = json!(providers);
        internal["definition"] = definition;
        internal["revision"] = json!(revision);
        internal["retries"] = json!({});
        internal["endpoint"] = json!(ctx.endpoint);
        if creating {
            db.execute("INSERT INTO ecs_daemons(partition,account,region,arn,cluster,name,document,internal) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",params![ctx.partition(),ctx.account,ctx.region,doc["daemonArn"].as_str(),doc["clusterArn"].as_str(),internal["name"].as_str(),doc.to_string(),internal.to_string()])?;
        } else {
            save(db, ctx, &doc, &internal)?;
        }
        for (table, resource, value) in [
            ("ecs_daemon_revisions", revision, revision_doc),
            ("ecs_daemon_deployments", deployment, deployment_doc),
        ] {
            db.execute(&format!("INSERT INTO {table}(partition,account,region,arn,daemon,document) VALUES(?1,?2,?3,?4,?5,?6)"),params![ctx.partition(),ctx.account,ctx.region,resource,doc["daemonArn"].as_str(),value.to_string()])?;
        }
        return Ok(response(&doc));
    }
    match action {
        "TagResource" | "UntagResource" | "ListTagsForResource" => {
            let (doc, mut internal) = load(db, ctx, required(input, "resourceArn")?)?;
            if action == "ListTagsForResource" {
                return Ok(json!({"tags":internal["tags"]}));
            }
            if doc["status"] != "ACTIVE" {
                return Err(invalid("Daemon is being deleted"));
            }
            let mut current = internal["tags"].as_array().cloned().unwrap_or_default();
            if action == "TagResource" {
                for tag in tags(&input["tags"])?.as_array().unwrap() {
                    current.retain(|old| old["key"] != tag["key"]);
                    current.push(tag.clone());
                }
            } else {
                let keys = strings(&input["tagKeys"], 50)?;
                current.retain(|tag| !keys.iter().any(|key| tag["key"] == *key));
            }
            internal["tags"] = tags(&json!(current))?;
            save(db, ctx, &doc, &internal)?;
            Ok(json!({}))
        }
        "DescribeDaemon" => Ok(json!({"daemon":load(db,ctx,required(input,"daemonArn")?)?.0})),
        "DeleteDaemon" => {
            if tasks.is_none_or(|tasks| tasks.local.is_none()) {
                return Err(Error::unsupported(
                    "Daemon deletion requires the local process scheduler",
                ));
            }
            let (mut doc, internal) = load(db, ctx, required(input, "daemonArn")?)?;
            if doc["status"] != "ACTIVE" {
                return Err(invalid("Daemon must be ACTIVE to delete"));
            }
            doc["status"] = json!("DELETE_IN_PROGRESS");
            doc["updatedAt"] = json!(now());
            save(db, ctx, &doc, &internal)?;
            Ok(response(&doc))
        }
        "ListDaemons" => {
            let cluster = cluster(db, ctx, input["clusterArn"].as_str().unwrap_or("default"))?;
            let filter = input
                .get("capacityProviderArns")
                .map(|v| strings(v, 20))
                .transpose()?
                .unwrap_or_default();
            let mut statement=db.prepare("SELECT document,internal FROM ecs_daemons WHERE partition=?1 AND account=?2 AND region=?3 AND cluster=?4 ORDER BY arn")?;
            let mut rows = vec![];
            for row in statement.query_map(
                params![
                    ctx.partition(),
                    ctx.account,
                    ctx.region,
                    cluster["clusterArn"].as_str()
                ],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
            )? {
                let (doc, internal) = row?;
                let doc: Value = serde_json::from_str(&doc)?;
                let internal: Value = serde_json::from_str(&internal)?;
                if !filter.is_empty()
                    && !internal["providers"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|p| filter.iter().any(|f| p == f))
                {
                    continue;
                }
                let mut summary = response(&doc);
                summary.as_object_mut().unwrap().remove("deploymentArn");
                rows.push(summary);
            }
            scoped_page(ctx, action, input, "daemonSummariesList", rows)
        }
        "DescribeDaemonRevisions" | "DescribeDaemonDeployments" => {
            let revisions = action == "DescribeDaemonRevisions";
            let field = if revisions {
                "daemonRevisionArns"
            } else {
                "daemonDeploymentArns"
            };
            let table = if revisions {
                "ecs_daemon_revisions"
            } else {
                "ecs_daemon_deployments"
            };
            let ids = strings(&input[field], 20)?;
            if ids.is_empty() {
                return Err(invalid("At least one ARN is required"));
            }
            let mut values = vec![];
            let mut failures = vec![];
            for id in ids {
                let raw:Option<String>=db.query_row(&format!("SELECT document FROM {table} WHERE partition=?1 AND account=?2 AND region=?3 AND arn=?4"),params![ctx.partition(),ctx.account,ctx.region,id],|r|r.get(0)).optional()?;
                if let Some(raw) = raw {
                    values.push(serde_json::from_str::<Value>(&raw)?);
                } else {
                    failures.push(json!({"arn":id,"reason":"MISSING"}));
                }
            }
            Ok(
                json!({if revisions{"daemonRevisions"}else{"daemonDeployments"}:values,"failures":failures}),
            )
        }
        "ListDaemonDeployments" => {
            let id = required(input, "daemonArn")?;
            load(db, ctx, id)?;
            let statuses = input
                .get("status")
                .map(|v| strings(v, 8))
                .transpose()?
                .unwrap_or_default();
            if statuses.iter().any(|s| {
                !matches!(
                    s.as_str(),
                    "PENDING"
                        | "SUCCESSFUL"
                        | "STOPPED"
                        | "STOP_REQUESTED"
                        | "IN_PROGRESS"
                        | "ROLLBACK_IN_PROGRESS"
                        | "ROLLBACK_SUCCESSFUL"
                        | "ROLLBACK_FAILED"
                )
            }) {
                return Err(invalid("Invalid deployment status"));
            }
            let mut statement=db.prepare("SELECT document FROM ecs_daemon_deployments WHERE partition=?1 AND account=?2 AND region=?3 AND daemon=?4 ORDER BY json_extract(document,'$.createdAt'),arn")?;
            let mut rows = vec![];
            for raw in statement
                .query_map(params![ctx.partition(), ctx.account, ctx.region, id], |r| {
                    r.get::<_, String>(0)
                })?
            {
                let doc: Value = serde_json::from_str(&raw?)?;
                if !statuses.is_empty() && !statuses.iter().any(|s| doc["status"] == *s) {
                    continue;
                }
                let at = doc["createdAt"].as_f64().unwrap_or(0.0);
                if input["createdAt"]["before"]
                    .as_f64()
                    .is_some_and(|v| at >= v)
                    || input["createdAt"]["after"]
                        .as_f64()
                        .is_some_and(|v| at <= v)
                {
                    continue;
                }
                let mut summary = doc.clone();
                summary.as_object_mut().unwrap().retain(|k, _| {
                    [
                        "daemonDeploymentArn",
                        "clusterArn",
                        "status",
                        "statusReason",
                        "createdAt",
                        "startedAt",
                        "stoppedAt",
                        "finishedAt",
                    ]
                    .contains(&k.as_str())
                });
                summary["daemonArn"] = json!(id);
                summary["targetDaemonRevisionArn"] = doc["targetDaemonRevision"]["arn"].clone();
                rows.push(summary);
            }
            scoped_page(ctx, action, input, "daemonDeployments", rows)
        }
        _ => Err(Error::unsupported(action)),
    }
}

pub(super) fn reconcile(tasks: &runtime::Tasks) -> Result<(), Error> {
    let mut db = tasks.store.lock()?;
    let tx = db.transaction()?;
    let mut statement =
        tx.prepare("SELECT account,region,document,internal FROM ecs_daemons ORDER BY arn")?;
    let rows = statement
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    drop(statement);
    for (account, region, raw, private) in rows {
        tx.execute_batch("SAVEPOINT daemon_reconcile")?;
        let outcome = (|| -> Result<(), Error> {
            let ctx = Context {
                account,
                region,
                endpoint: String::new(),
                identity: None,
                access_key: String::new(),
            };
            let mut doc: Value = serde_json::from_str(&raw)?;
            let mut internal: Value = serde_json::from_str(&private)?;
            let mut ctx = ctx;
            ctx.endpoint = internal["endpoint"].as_str().unwrap_or_default().into();
            let before_doc = doc.clone();
            let before_internal = internal.clone();
            let id = required(&doc, "daemonArn")?.to_owned();
            let revision = required(&internal, "revision")?.to_owned();
            let cluster = required(&doc, "clusterArn")?.to_owned();
            let cluster_doc = super::cluster(&tx, &ctx, &cluster)?;
            let mut cluster_providers = vec![];
            for provider in cluster_doc["capacityProviders"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
            {
                if let Ok(provider) = capacity::load(&tx, &ctx, provider) {
                    if provider["type"] == "MANAGED_INSTANCES" && provider["status"] == "ACTIVE" {
                        cluster_providers.push(provider["capacityProviderArn"].clone());
                    }
                }
            }
            let mut statement=tx.prepare("SELECT document FROM ecs_container_instances WHERE account=?1 AND region=?2 AND cluster=?3 ORDER BY arn")?;
            let mut eligible = BTreeSet::new();
            let mut placements = std::collections::BTreeMap::new();
            for raw in statement.query_map(params![ctx.account, ctx.region, cluster], |r| {
                r.get::<_, String>(0)
            })? {
                let instance: Value = serde_json::from_str(&raw?)?;
                let explicit = instance["capacityProviderName"].as_str().or_else(|| {
                    instance["attributes"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .find(|a| {
                            matches!(
                                a["name"].as_str(),
                                Some("ecs.capacity-provider" | "aws-emulated.capacity-provider")
                            )
                        })
                        .and_then(|a| a["value"].as_str())
                });
                let provider = explicit
                    .map(|value| {
                        if value.starts_with("arn:") {
                            json!(value)
                        } else {
                            json!(arn(&ctx, "capacity-provider", value))
                        }
                    })
                    .or_else(|| {
                        if cluster_providers.len() == 1 {
                            Some(cluster_providers[0].clone())
                        } else {
                            None
                        }
                    });
                if doc["status"] == "ACTIVE"
                    && cluster_doc["status"] == "ACTIVE"
                    && instance["status"] == "ACTIVE"
                    && instance["agentConnected"] == true
                    && provider.as_ref().is_some_and(|provider| {
                        cluster_providers.contains(provider)
                            && internal["providers"].as_array().unwrap().contains(provider)
                    })
                {
                    let id = required(&instance, "containerInstanceArn")?.to_owned();
                    placements.insert(id.clone(), provider.unwrap());
                    eligible.insert(id);
                }
            }
            drop(statement);
            let mut statement=tx.prepare("SELECT document,internal FROM ecs_tasks WHERE json_extract(internal,'$.daemonArn')=?1 AND json_extract(document,'$.lastStatus')!='STOPPED' ORDER BY arn")?;
            let live = statement
                .query_map([&id], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                })?
                .map(|row| {
                    let (doc, internal) = row?;
                    Ok((
                        serde_json::from_str::<Value>(&doc)?,
                        serde_json::from_str::<Value>(&internal)?,
                    ))
                })
                .collect::<Result<Vec<_>, Error>>()?;
            drop(statement);
            let live_instances = live
                .iter()
                .filter_map(|(task, _)| task["containerInstanceArn"].as_str())
                .collect::<BTreeSet<_>>();
            let mut occupied = BTreeSet::new();
            let mut running = 0;
            for (task, owned) in &live {
                let instance = required(task, "containerInstanceArn")?;
                let keep = eligible.contains(instance)
                    && owned["daemonRevisionArn"] == revision
                    && occupied.insert(instance.to_owned());
                if !keep && task["desiredStatus"] != "STOPPED" {
                    tasks.request(&tx,&ctx,"StopTask",&json!({"cluster":cluster,"task":task["taskArn"],"reason":"Daemon lifecycle replacement or instance no longer eligible"}),false)?;
                }
                if keep && task["lastStatus"] == "RUNNING" && task["desiredStatus"] == "RUNNING" {
                    running += 1;
                }
            }
            if doc["status"] == "DELETE_IN_PROGRESS" && live.is_empty() {
                tx.execute("UPDATE ecs_daemon_deployments SET document=json_set(document,'$.status','STOPPED','$.stoppedAt',?2,'$.statusReason','Daemon deleted') WHERE daemon=?1 AND json_extract(document,'$.status')='IN_PROGRESS'",params![id,now()])?;
                tx.execute("DELETE FROM ecs_daemons WHERE arn=?1", [&id])?;
                return Ok(());
            }
            let mut reason = internal["admissionError"]
                .as_str()
                .unwrap_or("Waiting for observed local task state")
                .to_owned();
            if internal.get("retries").is_none() {
                internal["retries"] = json!({});
            }
            for (task, _) in &live {
                if task["lastStatus"] == "RUNNING"
                    && now() - task["startedAt"].as_f64().unwrap_or(now()) >= 30.0
                {
                    internal["retries"]
                        .as_object_mut()
                        .unwrap()
                        .remove(required(task, "containerInstanceArn")?);
                }
            }
            internal["retries"]
                .as_object_mut()
                .unwrap()
                .retain(|instance, _| eligible.contains(instance));
            for instance in &eligible {
                if live_instances.contains(instance.as_str())
                    || now()
                        < internal["retries"][instance]["next"]
                            .as_f64()
                            .unwrap_or(0.0)
                {
                    continue;
                }
                let input = json!({"cluster":cluster,"taskDefinition":internal["definition"]["taskDefinitionArn"],"containerInstances":[instance],"group":format!("daemon:{}",internal["name"].as_str().unwrap()),"startedBy":revision.rsplit('/').next().unwrap(),"tags":if internal["config"]["propagateTags"]=="DAEMON"{internal["tags"].clone()}else{json!([])},"enableECSManagedTags":internal["config"]["enableECSManagedTags"]});
                tx.execute_batch("SAVEPOINT daemon_admit")?;
                match tasks.request_daemon(&tx, &ctx, &input, &internal["definition"]) {
                    Ok(result) => {
                        internal.as_object_mut().unwrap().remove("admissionError");
                        reason = "Waiting for observed local task state".to_owned();
                        for task in result["tasks"].as_array().into_iter().flatten() {
                            tx.execute("UPDATE ecs_tasks SET internal=json_set(internal,'$.daemonArn',?2,'$.daemonRevisionArn',?3) WHERE arn=?1",params![task["taskArn"].as_str(),id,revision])?;
                        }
                    }
                    Err(error) => {
                        tx.execute_batch("ROLLBACK TO daemon_admit")?;
                        reason = format!("Local admission failed: {}", error.message);
                        internal["admissionError"] = json!(reason);
                    }
                }
                tx.execute_batch("RELEASE daemon_admit")?;
                let attempts = internal["retries"][instance]["attempts"]
                    .as_u64()
                    .unwrap_or(0)
                    .saturating_add(1)
                    .min(6);
                internal["retries"][instance] =
                    json!({"attempts":attempts,"next":now()+(1u64<<attempts).min(60) as f64});
            }
            let provider_counts=internal["providers"].as_array().unwrap().iter().map(|provider|{
            let total=placements.values().filter(|p|*p==provider).count();
            let running=live.iter().filter(|(task,owned)|owned["daemonRevisionArn"]==revision && task["lastStatus"]=="RUNNING" && task["desiredStatus"]=="RUNNING" && placements.get(task["containerInstanceArn"].as_str().unwrap_or_default())==Some(provider)).count();
            json!({"arn":provider,"runningCount":running,"withoutDaemonCount":total.saturating_sub(running)})
        }).collect::<Vec<_>>();
            let deployment_counts=provider_counts.iter().map(|p|json!({"arn":p["arn"],"runningInstanceCount":p["runningCount"],"withoutDaemonInstanceCount":p["withoutDaemonCount"],"drainingInstanceCount":0})).collect::<Vec<_>>();
            doc["currentRevisions"] = json!([{"arn":revision,"capacityProviders":provider_counts,"totalRunningCount":running,"totalWithoutDaemonCount":eligible.len().saturating_sub(running)}]);
            let mut source_counts = std::collections::BTreeMap::<String, (usize, usize)>::new();
            for (task, owned) in &live {
                let source = owned["daemonRevisionArn"].as_str().unwrap_or_default();
                if source != revision {
                    let count = source_counts.entry(source.into()).or_default();
                    if task["lastStatus"] == "RUNNING" {
                        count.0 += 1;
                    }
                    if task["desiredStatus"] == "STOPPED" {
                        count.1 += 1;
                    }
                }
            }
            for (source, (running, _)) in &source_counts {
                doc["currentRevisions"].as_array_mut().unwrap().push(json!({"arn":source,"capacityProviders":[],"totalRunningCount":running,"totalWithoutDaemonCount":0}));
            }
            let complete = doc["status"] == "ACTIVE"
                && running == eligible.len()
                && live.len() == eligible.len();
            let deployment = required(&doc, "deploymentArn")?;
            let raw: String = tx.query_row(
                "SELECT document FROM ecs_daemon_deployments WHERE arn=?1",
                [deployment],
                |r| r.get(0),
            )?;
            let mut current: Value = serde_json::from_str(&raw)?;
            let original = current.clone();
            current["targetDaemonRevision"]["totalRunningInstanceCount"] = json!(running);
            current["targetDaemonRevision"]["totalWithoutDaemonInstanceCount"] =
                json!(eligible.len().saturating_sub(running));
            current["targetDaemonRevision"]["capacityProviders"] = json!(deployment_counts);
            for source in current["sourceDaemonRevisions"]
                .as_array_mut()
                .into_iter()
                .flatten()
            {
                let (running, draining) = source_counts
                    .get(source["arn"].as_str().unwrap_or_default())
                    .copied()
                    .unwrap_or_default();
                source["totalRunningInstanceCount"] = json!(running);
                source["totalDrainingInstanceCount"] = json!(draining);
                source["totalWithoutDaemonInstanceCount"] = json!(0);
            }
            if current["status"] == "IN_PROGRESS" {
                current["statusReason"] = json!(reason);
            }
            if complete && current["status"] == "IN_PROGRESS" {
                current["status"] = json!("SUCCESSFUL");
                current["finishedAt"] = json!(now());
                current["statusReason"] =
                    json!("All eligible local instances have running daemon tasks");
            }
            if current != original {
                tx.execute(
                    "UPDATE ecs_daemon_deployments SET document=?2 WHERE arn=?1",
                    params![deployment, current.to_string()],
                )?;
            }
            if doc != before_doc || internal != before_internal {
                save(&tx, &ctx, &doc, &internal)?;
            }
            Ok(())
        })();
        if let Err(error) = outcome {
            tx.execute_batch("ROLLBACK TO daemon_reconcile")?;
            tracing::warn!(%error,"Local daemon reconciliation failed");
        }
        tx.execute_batch("RELEASE daemon_reconcile")?;
    }
    tx.commit()?;
    Ok(())
}
