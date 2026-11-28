use super::{
    App, Broker, Context, Error, bad, cluster, configuration_properties, required, runtime_error,
    save_cluster, timestamp,
};
use rusqlite::params;
use serde_json::{Value, json};
use std::{
    net::{IpAddr, Ipv4Addr, TcpListener},
    sync::Arc,
};

// UpdateSecurity patches only the submitted authentication and encryption fields.
fn merge(current: &mut Value, patch: &Value) {
    if let Some(fields) = patch.as_object() {
        if !current.is_object() {
            *current = json!({});
        }
        for (key, value) in fields {
            merge(&mut current[key], value);
        }
    } else {
        *current = patch.clone();
    }
}

pub(super) fn update(app: &Arc<App>, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let arn = required(input, "clusterArn")?;
    let mut tasks = app
        .brokers
        .tasks
        .lock()
        .map_err(|_| runtime_error("Broker task lock poisoned"))?;
    let (operation_arn, previous, target, old_brokers, brokers, properties) = {
        let mut db = app.store.lock()?;
        let tx = db.transaction()?;
        let mut info = cluster(&tx, ctx, arn)?;
        super::serverless::provisioned(&info)?;
        if info["state"] != "ACTIVE" {
            return Err(bad("The cluster must be ACTIVE before updating security"));
        }
        if info["currentVersion"] != required(input, "currentVersion")? {
            return Err(bad(
                "The supplied currentVersion does not match the cluster",
            ));
        }
        let previous = info.clone();
        let mut target = info.clone();
        let mut source_fields = json!({});
        let mut target_fields = json!({});
        for field in ["clientAuthentication", "encryptionInfo"] {
            if let Some(patch) = input.get(field) {
                if !patch.is_object() {
                    return Err(bad(format!("{field} must be an object")));
                }
                if let Some(old) = info.get(field) {
                    source_fields[field] = old.clone();
                }
                if field == "clientAuthentication" && target[field]["unauthenticated"].is_null() {
                    let anonymous = target[field]["sasl"]["scram"]["enabled"] != true
                        && target[field]["sasl"]["iam"]["enabled"] != true;
                    if !target[field].is_object() {
                        target[field] = json!({});
                    }
                    target[field]["unauthenticated"] = json!({"enabled":anonymous});
                }
                merge(&mut target[field], patch);
                target_fields[field] = target[field].clone();
            }
        }
        if target_fields
            .as_object()
            .expect("security fields")
            .is_empty()
        {
            return Err(bad("Supply clientAuthentication or encryptionInfo"));
        }
        if target["encryptionInfo"]["encryptionInTransit"]["inCluster"]
            != info["encryptionInfo"]["encryptionInTransit"]["inCluster"]
        {
            return Err(bad("Inter-broker encryption cannot be changed"));
        }
        if target["encryptionInfo"]["encryptionAtRest"]
            != info["encryptionInfo"]["encryptionAtRest"]
        {
            return Err(bad("Encryption at rest cannot be changed"));
        }
        let transport = super::transport(&target)?;
        let scram = target["clientAuthentication"]["sasl"]["scram"]["enabled"] == true;
        let iam = target["clientAuthentication"]["sasl"]["iam"]["enabled"] == true;
        if (scram || iam) && (transport["clientBroker"] != "TLS" || transport["inCluster"] != true)
        {
            return Err(bad(
                "SASL authentication requires TLS client and inter-broker encryption",
            ));
        }
        let anonymous = target["clientAuthentication"]["unauthenticated"]["enabled"]
            .as_bool()
            .unwrap_or(!scram && !iam);
        let saved: String = tx.query_row(
            "SELECT brokers FROM msk_clusters WHERE arn=?1",
            [arn],
            |row| row.get(0),
        )?;
        let old_brokers: Vec<Broker> = serde_json::from_str(&saved)?;
        let mut brokers = old_brokers.clone();
        let mut reservations = Vec::new();
        let mut allocate = |bind| -> Result<u16, Error> {
            let listener = TcpListener::bind((bind, 0)).map_err(runtime_error)?;
            let port = listener.local_addr().map_err(runtime_error)?.port();
            reservations.push(listener);
            Ok(port)
        };
        for broker in &mut brokers {
            for (enabled, port, backend) in [
                (
                    anonymous && transport["clientBroker"] != "TLS",
                    &mut broker.kafka,
                    &mut broker.backend,
                ),
                (
                    anonymous && transport["clientBroker"] != "PLAINTEXT",
                    &mut broker.kafka_tls,
                    &mut broker.backend_tls,
                ),
                (scram, &mut broker.kafka_scram, &mut broker.backend_scram),
                (iam, &mut broker.kafka_iam, &mut broker.backend_iam),
            ] {
                if enabled {
                    if port.is_none() {
                        *port = Some(allocate(app.brokers.bind)?);
                    }
                    if backend.is_none() {
                        *backend = Some(allocate(IpAddr::V4(Ipv4Addr::LOCALHOST))?);
                    }
                } else {
                    *port = None;
                    *backend = None;
                }
            }
        }
        let properties = configuration_properties(&tx, ctx, info.get("configurationInfo"))?;
        let operation_arn = format!(
            "{}/{}",
            arn.replacen(":cluster/", ":cluster-operation/", 1),
            uuid::Uuid::new_v4()
        );
        let operation = json!({"operationArn":operation_arn,"clusterArn":arn,"creationTime":timestamp(),"operationState":"UPDATE_IN_PROGRESS","operationType":"UPDATE_SECURITY","sourceClusterInfo":source_fields,"targetClusterInfo":target_fields});
        tx.execute("INSERT INTO msk_operations(account,region,arn,cluster_arn,info) VALUES (?1,?2,?3,?4,?5)", params![ctx.account,ctx.region,operation_arn,arn,operation.to_string()])?;
        info["state"] = json!("UPDATING");
        info["activeOperationArn"] = json!(operation_arn);
        save_cluster(&tx, arn, &info)?;
        // Persist listener identities with the intent, before touching native processes.
        tx.execute(
            "UPDATE msk_clusters SET brokers=?1 WHERE arn=?2",
            params![serde_json::to_string(&brokers)?, arn],
        )?;
        tx.commit()?;
        (
            operation_arn,
            previous,
            target,
            old_brokers,
            brokers,
            properties,
        )
    };
    let task_app = Arc::clone(app);
    let task_arn = arn.to_owned();
    let task_operation = operation_arn.clone();
    let context = ctx.clone();
    let task = tokio::spawn(async move {
        let (result, usable) = {
            let _scram = task_app.brokers.scram_changes.lock().await;
            let _stopping = task_app.brokers.stopping.lock().await;
            task_app.brokers.stop_runtime(&task_arn).await;
            let result = task_app
                .brokers
                .start(
                    &task_app.store,
                    &task_arn,
                    &brokers,
                    &properties,
                    &target,
                    0,
                )
                .await;
            let usable = if result.is_err() {
                task_app
                    .brokers
                    .start(
                        &task_app.store,
                        &task_arn,
                        &old_brokers,
                        &properties,
                        &previous,
                        0,
                    )
                    .await
                    .is_ok()
            } else {
                true
            };
            (result, usable)
        };
        loop {
            let recorded = (|| -> Result<(), Error> {
                let mut db = task_app.store.lock()?;
                let tx = db.transaction()?;
                let info = cluster(&tx, &context, &task_arn)?;
                if info["state"] != "UPDATING" || info["activeOperationArn"] != task_operation {
                    return Ok(());
                }
                if result.is_err() {
                    tx.execute(
                        "UPDATE msk_clusters SET brokers=?1 WHERE arn=?2",
                        params![serde_json::to_string(&old_brokers)?, task_arn],
                    )?;
                }
                super::operations::finish(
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
            match recorded {
                Ok(()) => break,
                Err(error) => {
                    tracing::error!(%error, arn=%task_arn, "Cannot record MSK security update")
                }
            }
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        }
    });
    tasks.insert(arn.to_owned(), task);
    Ok(json!({"clusterArn":arn,"clusterOperationArn":operation_arn}))
}
