use super::{
    App, Broker, Context, Error, bad, cluster, configuration_properties, missing, required,
    runtime_error, save_cluster, timestamp,
};
use base64::Engine;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::sync::Arc;

pub(super) fn update(app: &Arc<App>, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let arn = required(input, "clusterArn")?;
    let broker_type=action=="UpdateBrokerType";
    let kafka_version = action == "UpdateClusterKafkaVersion";
    let reboot = if action == "RebootBroker" {
        let ids = input["brokerIds"].as_array().filter(|v| v.len() == 1)
            .ok_or_else(|| bad("RebootBroker requires exactly one broker ID"))?;
        Some(ids[0].as_str()
            .filter(|v| !v.is_empty() && v.bytes().all(|b| b.is_ascii_digit()))
            .and_then(|v| v.parse::<usize>().ok())
            .ok_or_else(|| bad("Invalid broker ID"))?)
    } else {
        None
    };
    // Register work under the same lock used by deletion before releasing it.
    let mut tasks = app
        .brokers
        .tasks
        .lock()
        .map_err(|_| runtime_error("Broker task lock poisoned"))?;
    let (operation_arn, brokers, properties, previous) = {
        let mut db = app.store.lock()?;
        let tx = db.transaction()?;
        let mut info = cluster(&tx, ctx, arn)?;
        super::serverless::provisioned(&info)?;
        if info["state"] != "ACTIVE" {
            return Err(bad(
                "The cluster must be ACTIVE before updating",
            ));
        }
        if reboot.is_none() && info["currentVersion"] != required(input, "currentVersion")? {
            return Err(bad(
                "The supplied currentVersion does not match the cluster",
            ));
        }
        let previous = configuration_properties(&tx, ctx, info.get("configurationInfo"))?;
        let (target,source,properties)=if reboot.is_some() {
            (json!({}),json!({}),previous.clone())
        } else if kafka_version {
            let target = required(input, "targetKafkaVersion")?;
            let source = required(&info["currentBrokerSoftwareInfo"], "kafkaVersion")?;
            if !super::compatible_kafka_versions(source).contains(&target) {
                return Err(bad("Target Kafka version is not a compatible upgrade in the local catalog (3.9.x); native Redpanda binaries are unchanged"));
            }
            let configuration = input.get("configurationInfo").or_else(|| info.get("configurationInfo"));
            let properties = configuration_properties(&tx, ctx, configuration)?;
            if let Some(configuration) = configuration {
                let saved = super::configuration(&tx, ctx, required(configuration, "arn")?)?;
                if let Some(versions) = saved["kafkaVersions"].as_array()
                    && !versions.is_empty() && !versions.iter().any(|v| v == target)
                {
                    return Err(bad("Configuration does not support the target Kafka version"));
                }
            }
            let mut target_info = json!({"kafkaVersion":target});
            let mut source_info = json!({"kafkaVersion":source});
            if let Some(configuration) = configuration { target_info["configurationInfo"] = configuration.clone(); }
            if let Some(configuration) = info.get("configurationInfo") { source_info["configurationInfo"] = configuration.clone(); }
            (target_info, source_info, properties)
        } else if broker_type {
            let target=required(input,"targetInstanceType")?;
            let parts=target.split('.').collect::<Vec<_>>();
            if parts.len()!=3 || parts[0]!="kafka" || !parts[1..].iter().all(|v|!v.is_empty() && v.bytes().all(|b|b.is_ascii_alphanumeric())) {
                return Err(bad("Invalid targetInstanceType"));
            }
            let supported=parts[1]=="t3" && parts[2]=="small" || matches!(parts[1],"m5"|"m7g") && matches!(parts[2],"large"|"xlarge"|"2xlarge"|"4xlarge"|"8xlarge"|"12xlarge"|"16xlarge") || parts[1]=="m5" && parts[2]=="24xlarge";
            if !supported {
                if matches!(parts[1],"t3"|"m5"|"m7g") {return Err(bad("Invalid targetInstanceType size for its broker family"));}
                return Err(Error::unsupported("MSK broker type; local standard types are kafka.t3.small and kafka.m5/m7g sizes"));
            }
            let source=required(&info["brokerNodeGroupInfo"],"instanceType")?;
            if source==target {return Err(bad("Target broker type must differ from the current type"));}
            (json!({"instanceType":target}),json!({"instanceType":source}),previous.clone())
        } else {
            let target=input.get("configurationInfo").filter(|v|v.is_object()).ok_or_else(||bad("configurationInfo is required"))?;
            let properties=configuration_properties(&tx,ctx,Some(target))?;
            let mut source=json!({});
            if let Some(configuration)=info.get("configurationInfo") {source["configurationInfo"]=configuration.clone();}
            (json!({"configurationInfo":target}),source,properties)
        };
        let saved: String = tx.query_row(
            "SELECT brokers FROM msk_clusters WHERE arn=?1",
            [arn],
            |r| r.get(0),
        )?;
        let brokers: Vec<Broker> = serde_json::from_str(&saved)?;
        if reboot.is_some_and(|id| id >= brokers.len()) {
            return Err(bad("Broker ID does not belong to this cluster"));
        }
        let operation_arn = format!(
            "{}/{}",
            arn.replacen(":cluster/", ":cluster-operation/", 1),
            uuid::Uuid::new_v4()
        );
        let operation = json!({"operationArn":operation_arn,"clusterArn":arn,
            "creationTime":timestamp(),"operationState":"UPDATE_IN_PROGRESS",
            "operationType":if reboot.is_some() {"REBOOT_BROKER"} else if broker_type {"UPDATE_BROKER_TYPE"} else if kafka_version {"UPDATE_CLUSTER_KAFKA_VERSION"}else{"UPDATE_CLUSTER_CONFIGURATION"},"sourceClusterInfo":source,
            "targetClusterInfo":target});
        tx.execute("INSERT INTO msk_operations(account,region,arn,cluster_arn,info) VALUES (?1,?2,?3,?4,?5)",
            params![ctx.account,ctx.region,operation_arn,arn,operation.to_string()])?;
        info["state"] = json!("UPDATING");
        info["activeOperationArn"] = json!(operation_arn);
        save_cluster(&tx, arn, &info)?;
        tx.commit()?;
        (operation_arn, brokers, properties, previous)
    };
    let context = Context {
        identity: None,
        access_key: String::new(),
        account: ctx.account.clone(),
        region: ctx.region.clone(),
        endpoint: ctx.endpoint.clone(),
    };
    let task_app = Arc::clone(app);
    let task_arn = arn.to_owned();
    let task_operation = operation_arn.clone();
    let task = tokio::spawn(async move {
        let result = if let Some(index) = reboot {
            task_app.brokers.reboot(&task_arn, &brokers, index).await
        } else if broker_type || kafka_version {
            // Local types model the AWS control plane, not new host CPU/memory
            // allocations. Require every actual broker to be ready before success.
            if kafka_version {
                tracing::info!(arn=%task_arn,"MSK Kafka version update models API compatibility metadata only; native Redpanda binary and protocol behavior are unchanged");
            } else {
                tracing::info!(arn=%task_arn,"MSK broker type uses best-effort local CPU/memory sizing; native processes and data stay in place");
            }
            async {
                if brokers.is_empty() {return Err(runtime_error("No native brokers are registered"));}
                for broker in &brokers {
                    let response=task_app.brokers.http.get(format!("http://127.0.0.1:{}/v1/status/ready",broker.admin))
                        .send().await.and_then(reqwest::Response::error_for_status).map_err(runtime_error)?;
                    let ready:Value=response.json().await.map_err(runtime_error)?;
                    if ready["status"]!="ready" {return Err(runtime_error("Native broker is not ready for an update"));}
                }
                if kafka_version { task_app.brokers.configure(&brokers, &properties).await?; }
                Ok(())
            }.await
        } else {task_app.brokers.configure(&brokers, &properties).await};
        let usable = if result.is_err() && (broker_type || reboot.is_some()) {false} else if result.is_err() {
            task_app
                .brokers
                .configure(&brokers, &previous)
                .await
                .is_ok()
        } else {
            true
        };
        let recorded = (|| -> Result<(), Error> {
            let mut db = task_app.store.lock()?;
            let tx = db.transaction()?;
            finish(
                &tx,
                &context,
                &task_arn,
                &task_operation,
                result.as_ref().map(|_| ()),
                usable,
            )?;
            tx.commit()?;
            Ok(())
        })();
        if let Err(error) = recorded {
            tracing::error!(%error, arn=%task_arn, "Cannot record MSK configuration update");
        }
        // The monitor stops failed brokers after this task has returned. Calling
        // stop here would abort and await this task itself.
    });
    tasks.insert(arn.to_owned(), task);
    Ok(json!({"clusterArn":arn,"clusterOperationArn":operation_arn}))
}

pub(super) fn scale(app: &Arc<App>, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let arn = required(input, "clusterArn")?;
    let mut tasks = app
        .brokers
        .tasks
        .lock()
        .map_err(|_| runtime_error("Broker task lock poisoned"))?;
    let (operation_arn, brokers, properties, info, existing) = {
        let mut db = app.store.lock()?;
        let tx = db.transaction()?;
        let mut info = cluster(&tx, ctx, arn)?;
        super::serverless::provisioned(&info)?;
        if info["state"] != "ACTIVE" {
            return Err(bad("The cluster must be ACTIVE before scaling"));
        }
        if info["currentVersion"] != required(input, "currentVersion")? {
            return Err(bad(
                "The supplied currentVersion does not match the cluster",
            ));
        }
        let existing = info["numberOfBrokerNodes"]
            .as_u64()
            .ok_or_else(|| runtime_error("Missing broker count"))? as usize;
        let count = input["targetNumberOfBrokerNodes"]
            .as_u64()
            .filter(|n| *n > 0 && *n <= 30)
            .ok_or_else(|| bad("targetNumberOfBrokerNodes must be between 1 and 30"))?
            as usize;
        if count <= existing {
            return Err(bad(
                "Target broker count must increase; scale-down is not implemented",
            ));
        }
        let subnets = info["brokerNodeGroupInfo"]["clientSubnets"]
            .as_array()
            .ok_or_else(|| runtime_error("Missing cluster subnets"))?;
        if subnets.is_empty() || !count.is_multiple_of(subnets.len()) {
            return Err(bad("Broker count must be a multiple of the subnet count"));
        }
        let saved: String = tx.query_row(
            "SELECT brokers FROM msk_clusters WHERE arn=?1",
            [arn],
            |row| row.get(0),
        )?;
        let mut brokers: Vec<Broker> = serde_json::from_str(&saved)?;
        if brokers.len() != existing {
            return Err(runtime_error(
                "Saved broker count differs from the active cluster",
            ));
        }
        let template = brokers
            .first()
            .ok_or_else(|| runtime_error("Missing existing brokers"))?
            .clone();
        let mut reservations = Vec::new();
        let mut allocate = |bind| -> Result<u16, Error> {
            let listener = std::net::TcpListener::bind((bind, 0)).map_err(runtime_error)?;
            let port = listener.local_addr().map_err(runtime_error)?.port();
            reservations.push(listener);
            Ok(port)
        };
        let loopback = std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST);
        for _ in existing..count {
            brokers.push(Broker {
                kafka: template
                    .kafka
                    .map(|_| allocate(app.brokers.bind))
                    .transpose()?,
                backend: template.backend.map(|_| allocate(loopback)).transpose()?,
                kafka_tls: template
                    .kafka_tls
                    .map(|_| allocate(app.brokers.bind))
                    .transpose()?,
                backend_tls: template
                    .backend_tls
                    .map(|_| allocate(loopback))
                    .transpose()?,
                kafka_scram: template
                    .kafka_scram
                    .map(|_| allocate(app.brokers.bind))
                    .transpose()?,
                backend_scram: template
                    .backend_scram
                    .map(|_| allocate(loopback))
                    .transpose()?,
                kafka_iam: template
                    .kafka_iam
                    .map(|_| allocate(app.brokers.bind))
                    .transpose()?,
                backend_iam: template
                    .backend_iam
                    .map(|_| allocate(loopback))
                    .transpose()?,
                rpc: allocate(loopback)?,
                admin: allocate(loopback)?,
                control: Some(allocate(loopback)?),
            });
        }
        let properties = configuration_properties(&tx, ctx, info.get("configurationInfo"))?;
        let operation_arn = format!(
            "{}/{}",
            arn.replacen(":cluster/", ":cluster-operation/", 1),
            uuid::Uuid::new_v4()
        );
        let operation = json!({"operationArn":operation_arn,"clusterArn":arn,"creationTime":timestamp(),"operationState":"UPDATE_IN_PROGRESS","operationType":"UPDATE_BROKER_COUNT","sourceClusterInfo":{"numberOfBrokerNodes":existing},"targetClusterInfo":{"numberOfBrokerNodes":count}});
        tx.execute("INSERT INTO msk_operations(account,region,arn,cluster_arn,info) VALUES (?1,?2,?3,?4,?5)",params![ctx.account,ctx.region,operation_arn,arn,operation.to_string()])?;
        info["state"] = json!("UPDATING");
        info["activeOperationArn"] = json!(operation_arn);
        save_cluster(&tx, arn, &info)?;
        tx.execute(
            "UPDATE msk_clusters SET brokers=?1 WHERE arn=?2",
            params![serde_json::to_string(&brokers)?, arn],
        )?;
        tx.commit()?;
        (operation_arn, brokers, properties, info, existing)
    };
    let context = ctx.clone();
    let task_app = Arc::clone(app);
    let task_arn = arn.to_owned();
    let task_operation = operation_arn.clone();
    let task = tokio::spawn(async move {
        let mut ready = false;
        loop {
            let result = if ready {
                Ok(())
            } else {
                task_app
                    .brokers
                    .start(
                        &task_app.store,
                        &task_arn,
                        &brokers,
                        &properties,
                        &info,
                        existing,
                    )
                    .await
            };
            ready = result.is_ok();
            let recorded = (|| -> Result<bool, Error> {
                let mut db = task_app.store.lock()?;
                let tx = db.transaction()?;
                let mut info = cluster(&tx, &context, &task_arn)?;
                if info["state"] != "UPDATING" || info["activeOperationArn"] != task_operation {
                    return Ok(true);
                }
                if ready {
                    finish(&tx, &context, &task_arn, &task_operation, Ok(()), true)?;
                } else if let Err(error) = &result {
                    // Joining nodes may already hold replicas. Retry their saved
                    // identities and directories instead of rolling back membership.
                    info["stateInfo"] =
                        json!({"code":"BROKER_SCALE_RETRY","message":error.message});
                    save_cluster(&tx, &task_arn, &info)?;
                }
                tx.commit()?;
                Ok(ready)
            })();
            match recorded {
                Ok(true) => return,
                Ok(false) => {}
                Err(error) => {
                    tracing::error!(%error, arn=%task_arn, "Cannot record MSK broker scale-out")
                }
            }
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        }
    });
    tasks.insert(arn.to_owned(), task);
    Ok(json!({"clusterArn":arn,"clusterOperationArn":operation_arn}))
}

pub(super) fn load(db: &Connection, ctx: &Context, arn: &str) -> Result<Value, Error> {
    let saved: String = db
        .query_row(
            "SELECT info FROM msk_operations WHERE account=?1 AND region=?2 AND arn=?3",
            params![ctx.account, ctx.region, arn],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(missing)?;
    Ok(serde_json::from_str(&saved)?)
}

pub(super) fn finish(
    db: &Connection,
    ctx: &Context,
    arn: &str,
    operation_arn: &str,
    result: Result<(), &Error>,
    usable: bool,
) -> Result<(), Error> {
    let mut info = cluster(db, ctx, arn)?;
    if info["state"] != "UPDATING" || info["activeOperationArn"] != operation_arn {
        return Ok(());
    }
    let mut operation = load(db, ctx, operation_arn)?;
    operation["endTime"] = json!(timestamp());
    match result {
        Ok(()) => {
            if operation["operationType"] == "UPDATE_BROKER_COUNT" {
                info["numberOfBrokerNodes"] =
                    operation["targetClusterInfo"]["numberOfBrokerNodes"].clone();
            } else if operation["operationType"] == "UPDATE_BROKER_TYPE" {
                info["brokerNodeGroupInfo"]["instanceType"]=operation["targetClusterInfo"]["instanceType"].clone();
            } else if operation["operationType"] == "UPDATE_CLUSTER_KAFKA_VERSION" {
                info["currentBrokerSoftwareInfo"]["kafkaVersion"] = operation["targetClusterInfo"]["kafkaVersion"].clone();
                if let Some(target) = operation["targetClusterInfo"].get("configurationInfo") {
                    info["configurationInfo"] = target.clone();
                    info["currentBrokerSoftwareInfo"]["configurationArn"] = target["arn"].clone();
                    info["currentBrokerSoftwareInfo"]["configurationRevision"] = target["revision"].clone();
                }
            } else if operation["operationType"] == "UPDATE_SECURITY" {
                for field in ["clientAuthentication", "encryptionInfo"] {
                    if let Some(value) = operation["targetClusterInfo"].get(field) {
                        info[field] = value.clone();
                    }
                }
            } else if operation["operationType"] != "REBOOT_BROKER" {
                let target = &operation["targetClusterInfo"]["configurationInfo"];
                info["configurationInfo"] = target.clone();
                info["currentBrokerSoftwareInfo"]["configurationArn"] = target["arn"].clone();
                info["currentBrokerSoftwareInfo"]["configurationRevision"] =
                    target["revision"].clone();
            }
            info["currentVersion"] = json!(uuid::Uuid::new_v4().simple().to_string());
            info["state"] = json!("ACTIVE");
            info.as_object_mut().expect("cluster").remove("stateInfo");
            operation["operationState"] = json!("UPDATE_COMPLETE");
        }
        Err(error) => {
            operation["operationState"] = json!("UPDATE_FAILED");
            operation["errorInfo"] = json!({"errorCode":error.code,"errorString":error.message});
            info["state"] = json!(if usable { "ACTIVE" } else { "FAILED" });
            if !usable {
                info["stateInfo"] = json!({"code":if operation["operationType"] == "UPDATE_SECURITY" {"SECURITY_UPDATE_FAILED"} else if operation["operationType"]=="UPDATE_BROKER_TYPE" {"BROKER_TYPE_UPDATE_FAILED"} else if operation["operationType"]=="REBOOT_BROKER" {"BROKER_REBOOT_FAILED"} else if operation["operationType"]=="UPDATE_CLUSTER_KAFKA_VERSION" {"KAFKA_VERSION_UPDATE_FAILED"} else {"CONFIGURATION_UPDATE_FAILED"},"message":error.message});
            }
        }
    }
    info.as_object_mut()
        .expect("cluster")
        .remove("activeOperationArn");
    save_cluster(db, arn, &info)?;
    db.execute(
        "UPDATE msk_operations SET info=?1 WHERE arn=?2",
        params![operation.to_string(), operation_arn],
    )?;
    Ok(())
}

pub(super) fn control(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action.starts_with("Describe") {
        let info = load(db, ctx, required(input, "clusterOperationArn")?)?;
        return Ok(
            json!({"clusterOperationInfo":if action.ends_with("V2") { v2(info,true) } else { info }}),
        );
    }
    let arn = required(input, "clusterArn")?;
    cluster(db, ctx, arn)?;
    let limit = match input.get("maxResults") {
        None => 100,
        Some(value) => value
            .as_i64()
            .or_else(|| value.as_str()?.parse().ok())
            .filter(|n| (1..=100).contains(n))
            .ok_or_else(|| bad("maxResults must be between 1 and 100"))?,
    };
    let mut before = i64::MAX;
    if let Some(token) = input.get("nextToken") {
        let invalid = || bad("Invalid nextToken for this operation list");
        let token = token
            .as_str()
            .filter(|s| s.len() <= 4096)
            .ok_or_else(invalid)?;
        let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(token)
            .map_err(|_| invalid())?;
        let decoded: Value = serde_json::from_slice(&decoded).map_err(|_| invalid())?;
        if decoded["scope"] != json!([ctx.account, ctx.region, arn, action]) {
            return Err(invalid());
        }
        before = decoded["before"]
            .as_i64()
            .filter(|n| *n > 0)
            .ok_or_else(invalid)?;
    }
    let mut statement=db.prepare("SELECT rowid,info FROM msk_operations WHERE account=?1 AND region=?2 AND cluster_arn=?3 AND rowid<?4 ORDER BY rowid DESC LIMIT ?5")?;
    let mut rows = statement
        .query_map(
            params![ctx.account, ctx.region, arn, before, limit + 1],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?)),
        )?
        .collect::<Result<Vec<_>, _>>()?;
    let more = rows.len() > limit as usize;
    rows.truncate(limit as usize);
    let mut output = json!({"clusterOperationInfoList":rows.iter().map(|(_,value)|{
        let info:Value=serde_json::from_str(value)?;
        Ok(if action.ends_with("V2") {v2(info,false)} else {info})
    }).collect::<Result<Vec<_>,serde_json::Error>>()?});
    if more {
        let token = json!({"scope":[ctx.account,ctx.region,arn,action],"before":rows.last().expect("nonempty page").0});
        output["nextToken"] =
            json!(base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(token.to_string()));
    }
    Ok(output)
}

fn v2(info: Value, detailed: bool) -> Value {
    let mut result = json!({"clusterType":"PROVISIONED","startTime":info["creationTime"]});
    for name in [
        "clusterArn",
        "endTime",
        "operationArn",
        "operationState",
        "operationType",
        "errorInfo",
    ] {
        if let Some(value) = info.get(name) {
            result[name] = value.clone();
        }
    }
    if detailed {
        result["provisioned"] = json!({"sourceClusterInfo":info["sourceClusterInfo"],"targetClusterInfo":info["targetClusterInfo"]});
    } else {
        result
            .as_object_mut()
            .expect("operation")
            .remove("errorInfo");
    }
    result
}
