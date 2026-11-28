use super::*;
use crate::eks::nodegroups;

impl Clusters {
    async fn worker_object(
        &self,
        kind: &str,
        name: &str,
        cluster: &Value,
        group: &Value,
        node: &Value,
    ) -> Result<Option<Value>, Error> {
        let result = self.inspect(kind, name, required(cluster, "id")?).await?;
        if let Some(value) = &result {
            let labels = if kind == "container" {
                &value["Config"]["Labels"]
            } else {
                &value["Labels"]
            };
            if labels["aws-emulated.eks.nodegroup"] != group["id"]
                || labels["aws-emulated.eks.node"] != node["id"]
            {
                return Err(Error::new(
                    "ContainerOwnershipConflict",
                    "Worker runtime object is owned by another node group or node",
                ));
            }
        }
        Ok(result)
    }
    fn worker_name(&self, cluster: &Value, node: &Value) -> String {
        format!(
            "{}-node-{}",
            self.container(cluster),
            node["id"].as_str().expect("node id")
        )
    }
    #[allow(clippy::too_many_arguments)]
    async fn prepare_worker(
        &self,
        ctx: &Context,
        cluster: &Value,
        doc: &Value,
        group: &Value,
        node: &Value,
        api: &reqwest::Client,
        server: &str,
    ) -> Result<bool, Error> {
        let container = self.worker_name(cluster, node);
        let volume = format!("{container}-data");
        let cluster_id = required(cluster, "id")?;
        let labels = self.labels(cluster_id);
        let group_label = format!("aws-emulated.eks.nodegroup={}", required(group, "id")?);
        let node_label = format!("aws-emulated.eks.node={}", required(node, "id")?);
        if self
            .worker_object("volume", &volume, cluster, group, node)
            .await?
            .is_none()
        {
            if node["state"] != "CREATING" {
                return Err(Error::new(
                    "WorkerDataMissing",
                    "Worker data volume is missing",
                ));
            }
            self.command(&[
                "volume",
                "create",
                "--label",
                &labels[0],
                "--label",
                &labels[1],
                "--label",
                &group_label,
                "--label",
                &node_label,
                &volume,
            ])
            .await?;
        }
        if self
            .worker_object("container", &container, cluster, group, node)
            .await?
            .is_none()
        {
            self.command(&[
                "create",
                "--name",
                &container,
                "--hostname",
                required(node, "name")?,
                "--privileged",
                "--network",
                &format!("{}-network", self.container(cluster)),
                "--label",
                &labels[0],
                "--label",
                &labels[1],
                "--label",
                &group_label,
                "--label",
                &node_label,
                "--mount",
                &format!("type=volume,src={volume},dst=/var/lib/rancher/k3s"),
                // k3s stores its node password outside its data directory. Retain
                // it in the same owned volume when the container is recreated.
                "--mount",
                &format!("type=volume,src={volume},dst=/etc/rancher/node"),
                IMAGE,
                "agent",
            ])
            .await?;
        }
        let custom = doc["labels"].as_object().expect("labels");
        let mut managed = custom.clone();
        let ordinal = node["ordinal"].as_u64().unwrap_or(0) as usize;
        let zones = group["zones"].as_array().expect("zones");
        managed.insert(
            "eks.amazonaws.com/nodegroup".into(),
            doc["nodegroupName"].clone(),
        );
        managed.insert(
            "eks.amazonaws.com/capacityType".into(),
            doc["capacityType"].clone(),
        );
        managed.insert(
            "node.kubernetes.io/instance-type".into(),
            doc["instanceTypes"][ordinal
                % doc["instanceTypes"]
                    .as_array()
                    .expect("instance types")
                    .len()]
            .clone(),
        );
        managed.insert("topology.kubernetes.io/region".into(), json!(ctx.region));
        managed.insert(
            "topology.kubernetes.io/zone".into(),
            zones[ordinal % zones.len()].clone(),
        );
        let taints=doc["taints"].as_array().expect("taints").iter().map(|v|json!({"key":v["key"],"value":v["value"].as_str().unwrap_or_default(),"effect":nodegroups::effect(v["effect"].as_str().expect("effect"))})).collect::<Vec<_>>();
        let mut native = self
            .worker_object("container", &container, cluster, group, node)
            .await?
            .ok_or_else(|| Error::internal("Worker container disappeared"))?;
        if native["State"]["Paused"] == true {
            return Ok(false);
        }
        if native["State"]["Running"] != true {
            let token = self
                .command(&[
                    "exec",
                    &self.container(cluster),
                    "cat",
                    "/var/lib/rancher/k3s/server/agent-token",
                ])
                .await?;
            let token = std::str::from_utf8(&token)
                .map_err(|_| Error::internal("Invalid worker join token"))?
                .trim();
            let config = json!({"server":"https://control-plane:6443","token":token,"node-name":node["name"],"node-label":managed.iter().map(|(k,v)|format!("{k}={}",v.as_str().expect("label"))).collect::<Vec<_>>(),"node-taint":taints.iter().map(|v|format!("{}={}:{}",v["key"].as_str().expect("key"),v["value"].as_str().expect("value"),v["effect"].as_str().expect("effect"))).collect::<Vec<_>>()});
            self.copy_config(&container, "rancher/k3s/config.yaml", &config)
                .await?;
            self.command(&["start", &container]).await?;
            native = self
                .worker_object("container", &container, cluster, group, node)
                .await?
                .ok_or_else(|| Error::internal("Worker disappeared after start"))?;
        }
        let response = api
            .get(format!("{server}/api/v1/nodes/{}", required(node, "name")?))
            .send()
            .await
            .map_err(|e| Error::internal(e.to_string()))?;
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(false);
        }
        let current: Value = response
            .error_for_status()
            .map_err(|e| Error::internal(e.to_string()))?
            .json()
            .await
            .map_err(|e| Error::internal(e.to_string()))?;
        let ready = current["status"]["conditions"].as_array().is_some_and(|v| {
            v.iter()
                .any(|v| v["type"] == "Ready" && v["status"] == "True")
        });
        if !ready {
            return Ok(false);
        }
        let lease = api
            .get(format!(
                "{server}/apis/coordination.k8s.io/v1/namespaces/kube-node-lease/leases/{}",
                required(node, "name")?
            ))
            .send()
            .await
            .map_err(|e| Error::internal(e.to_string()))?;
        if !lease.status().is_success() {
            return Ok(false);
        }
        let lease: Value = lease
            .json()
            .await
            .map_err(|e| Error::internal(e.to_string()))?;
        let parse = |v: &Value| {
            v.as_str()
                .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
                .map(|v| v.timestamp_millis())
        };
        let Some(renewed) = parse(&lease["spec"]["renewTime"]) else {
            return Ok(false);
        };
        if renewed < parse(&native["State"]["StartedAt"]).unwrap_or(i64::MAX)
            || now() * 1000.0 - renewed as f64 > 60000.0
        {
            return Ok(false);
        }
        let generation = group["generation"].as_i64().unwrap_or(0);
        if node["appliedGeneration"] != generation
            || node["kubernetesUid"] != current["metadata"]["uid"]
        {
            let mut patch = managed.clone();
            if let Some(old) = node["appliedLabels"].as_object() {
                for key in old.keys() {
                    if !patch.contains_key(key) {
                        patch.insert(key.clone(), Value::Null);
                    }
                }
            }
            let mut all_taints = current["spec"]["taints"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            let old = node["appliedTaints"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            all_taints.retain(|v| {
                !old.iter()
                    .chain(taints.iter())
                    .any(|t| t["key"] == v["key"] && t["effect"] == v["effect"])
            });
            all_taints.extend(taints.clone());
            let response=api.patch(format!("{server}/api/v1/nodes/{}",required(node,"name")?)).header("Content-Type","application/merge-patch+json").json(&json!({"metadata":{"resourceVersion":current["metadata"]["resourceVersion"],"labels":patch},"spec":{"taints":all_taints}})).send().await.map_err(|e|Error::internal(e.to_string()))?;
            if response.status() == reqwest::StatusCode::CONFLICT {
                return Ok(false);
            }
            response
                .error_for_status()
                .map_err(|e| Error::internal(e.to_string()))?;
            self.store.lock()?.execute("UPDATE eks_nodegroup_nodes SET document=json_set(document,'$.state','ACTIVE','$.appliedGeneration',?1,'$.appliedLabels',json(?2),'$.appliedTaints',json(?3),'$.kubernetesUid',?4) WHERE account=?5 AND region=?6 AND cluster=?7 AND nodegroup=?8 AND id=?9 AND json_extract(document,'$.state')!='DELETING'",params![generation,Value::Object(managed).to_string(),json!(taints).to_string(),current["metadata"]["uid"].as_str(),ctx.account,ctx.region,doc["clusterName"].as_str(),doc["nodegroupName"].as_str(),node["id"].as_str()])?;
        }
        Ok(true)
    }
    async fn cleanup_worker(
        &self,
        cluster: &Value,
        group: &Value,
        node: &Value,
        api: &reqwest::Client,
        server: &str,
    ) -> Result<bool, Error> {
        // Refuse foreign runtime objects before draining any Kubernetes workloads.
        let container = self.worker_name(cluster, node);
        let volume = format!("{container}-data");
        self.worker_object("container", &container, cluster, group, node)
            .await?;
        self.worker_object("volume", &volume, cluster, group, node)
            .await?;
        let name = required(node, "name")?;
        let response = api
            .patch(format!("{server}/api/v1/nodes/{name}"))
            .header("Content-Type", "application/merge-patch+json")
            .json(&json!({"spec":{"unschedulable":true}}))
            .send()
            .await
            .map_err(|e| Error::internal(e.to_string()))?;
        if response.status() != reqwest::StatusCode::NOT_FOUND {
            response
                .error_for_status()
                .map_err(|e| Error::internal(e.to_string()))?;
        }
        let pods: Value = api
            .get(format!("{server}/api/v1/pods"))
            .query(&[("fieldSelector", format!("spec.nodeName={name}"))])
            .send()
            .await
            .map_err(|e| Error::internal(e.to_string()))?
            .error_for_status()
            .map_err(|e| Error::internal(e.to_string()))?
            .json()
            .await
            .map_err(|e| Error::internal(e.to_string()))?;
        // Scaling changes do not honor PDBs. Preserve termination grace;
        // AWS permits 15 minutes for scale-in and five for group deletion.
        let forced = node["deleteDeadline"].as_f64().is_some_and(|v| now() >= v);
        let mut pending = false;
        for pod in pods["items"]
            .as_array()
            .ok_or_else(|| Error::internal("Invalid Kubernetes pod list"))?
        {
            if pod["metadata"]["annotations"]
                .get("kubernetes.io/config.mirror")
                .is_some()
                || pod["metadata"]["ownerReferences"]
                    .as_array()
                    .is_some_and(|v| v.iter().any(|v| v["kind"] == "DaemonSet"))
            {
                continue;
            }
            let namespace = required(&pod["metadata"], "namespace")?;
            let pod_name = required(&pod["metadata"], "name")?;
            let mut options = json!({"apiVersion":"v1","kind":"DeleteOptions","preconditions":{"uid":pod["metadata"]["uid"]}});
            if forced {
                options["gracePeriodSeconds"] = json!(0);
            }
            if pod["metadata"].get("deletionTimestamp").is_none() || forced {
                let response = api
                    .delete(format!(
                        "{server}/api/v1/namespaces/{namespace}/pods/{pod_name}"
                    ))
                    .json(&options)
                    .send()
                    .await
                    .map_err(|e| Error::internal(e.to_string()))?;
                if response.status() != reqwest::StatusCode::NOT_FOUND
                    && response.status() != reqwest::StatusCode::CONFLICT
                {
                    response
                        .error_for_status()
                        .map_err(|e| Error::internal(e.to_string()))?;
                }
            }
            pending = true;
        }
        if pending && !forced {
            return Ok(false);
        }
        let container = self.worker_name(cluster, node);
        if self
            .worker_object("container", &container, cluster, group, node)
            .await?
            .is_some()
        {
            self.command(&["rm", "-fv", &container]).await?;
        }
        let response = api
            .delete(format!("{server}/api/v1/nodes/{name}"))
            .json(&json!({"apiVersion":"v1","kind":"DeleteOptions"}))
            .send()
            .await
            .map_err(|e| Error::internal(e.to_string()))?;
        if response.status() != reqwest::StatusCode::NOT_FOUND {
            response
                .error_for_status()
                .map_err(|e| Error::internal(e.to_string()))?;
        }
        // k3s finalizers finish asynchronously. Wait within the drain deadline;
        // user finalizers must not prevent terminating the runtime afterward.
        let response = api
            .get(format!("{server}/api/v1/nodes/{name}"))
            .send()
            .await
            .map_err(|e| Error::internal(e.to_string()))?;
        if response.status() != reqwest::StatusCode::NOT_FOUND {
            response
                .error_for_status()
                .map_err(|e| Error::internal(e.to_string()))?;
            if !forced {
                return Ok(false);
            }
        }
        // Removing the node also lets k3s retire its per-node password secret.
        let volume = format!("{container}-data");
        if self
            .worker_object("volume", &volume, cluster, group, node)
            .await?
            .is_some()
        {
            self.command(&["volume", "rm", &volume]).await?;
        }
        Ok(true)
    }
    pub(super) async fn reconcile_nodegroups(
        &self,
        ctx: &Context,
        cluster: &Value,
        config: &Value,
    ) -> Result<(), Error> {
        let cluster_name = required(&cluster["request"], "name")?;
        let rows = {
            let db = self.store.lock()?;
            let mut statement=db.prepare("SELECT document,internal FROM eks_nodegroups WHERE account=?1 AND region=?2 AND cluster=?3 ORDER BY name")?;
            statement
                .query_map(params![ctx.account, ctx.region, cluster_name], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                })?
                .collect::<Result<Vec<_>, _>>()?
        };
        if rows.is_empty() && cluster["managedCompute"] != true {
            return Ok(());
        }
        let api = client(config)?;
        let server = required(&config["clusters"][0]["cluster"], "server")?;
        // Once managed workers are requested, new workloads must use that capacity.
        // Existing pods on the original local server are preserved.
        let builtin = format!("eks-{}", &required(cluster, "id")?[..12]);
        let response = api
            .get(format!("{server}/api/v1/nodes/{builtin}"))
            .send()
            .await
            .map_err(|e| Error::internal(e.to_string()))?;
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(());
        }
        let node: Value = response
            .error_for_status()
            .map_err(|e| Error::internal(e.to_string()))?
            .json()
            .await
            .map_err(|e| Error::internal(e.to_string()))?;
        if node["spec"]["unschedulable"] != true {
            api.patch(format!("{server}/api/v1/nodes/{builtin}"))
                .header("Content-Type", "application/merge-patch+json")
                .json(&json!({"spec":{"unschedulable":true}}))
                .send()
                .await
                .map_err(|e| Error::internal(e.to_string()))?
                .error_for_status()
                .map_err(|e| Error::internal(e.to_string()))?;
        }
        for (document, internal) in rows {
            let doc: Value = serde_json::from_str(&document)?;
            let group: Value = serde_json::from_str(&internal)?;
            let group_name = required(&doc, "nodegroupName")?;
            let generation = group["generation"].as_i64().unwrap_or(0);
            if doc["status"] == "CREATE_FAILED" {
                continue;
            }
            let desired = if doc["status"] == "DELETING" {
                0
            } else {
                doc["scalingConfig"]["desiredSize"].as_u64().unwrap_or(0)
            };
            let nodes = {
                let mut db = self.store.lock()?;
                let tx = db.transaction()?;
                let (current, current_internal) =
                    nodegroups::load(&tx, ctx, cluster_name, group_name)?;
                if current_internal["id"] != group["id"]
                    || current_internal["generation"] != generation
                {
                    continue;
                }
                let mut statement=tx.prepare("SELECT document FROM eks_nodegroup_nodes WHERE account=?1 AND region=?2 AND cluster=?3 AND nodegroup=?4 ORDER BY json_extract(document,'$.ordinal')")?;
                let nodes = statement
                    .query_map(
                        params![ctx.account, ctx.region, cluster_name, group_name],
                        |r| r.get::<_, String>(0),
                    )?
                    .collect::<Result<Vec<_>, _>>()?;
                drop(statement);
                let mut nodes = nodes
                    .iter()
                    .map(|s| serde_json::from_str::<Value>(s))
                    .collect::<Result<Vec<_>, _>>()?;
                let live = nodes.iter().filter(|v| v["state"] != "DELETING").count() as u64;
                if live < desired {
                    let id = uuid::Uuid::new_v4().simple().to_string();
                    let ordinal = current_internal["nextOrdinal"].as_i64().unwrap_or(0);
                    let node = json!({"id":id,"name":format!("eks-node-{}",&id[..20]),"ordinal":ordinal,"state":"CREATING","deadline":now()+600.0,"appliedGeneration":0,"appliedLabels":{},"appliedTaints":[]});
                    tx.execute("INSERT INTO eks_nodegroup_nodes(account,region,cluster,nodegroup,id,document) VALUES(?1,?2,?3,?4,?5,?6)",params![ctx.account,ctx.region,cluster_name,group_name,id,node.to_string()])?;
                    tx.execute("UPDATE eks_nodegroups SET internal=json_set(internal,'$.nextOrdinal',?1) WHERE account=?2 AND region=?3 AND cluster=?4 AND name=?5",params![ordinal+1,ctx.account,ctx.region,cluster_name,group_name])?;
                    nodes.push(node);
                } else if live > desired {
                    let mut remaining = live - desired;
                    for node in nodes.iter_mut().rev().filter(|v| v["state"] != "DELETING") {
                        if remaining == 0 {
                            break;
                        }
                        node["state"] = json!("DELETING");
                        node["deleteDeadline"] = json!(
                            now()
                                + if current["status"] == "DELETING" {
                                    300.0
                                } else {
                                    900.0
                                }
                        );
                        tx.execute("UPDATE eks_nodegroup_nodes SET document=?1 WHERE account=?2 AND region=?3 AND cluster=?4 AND nodegroup=?5 AND id=?6",params![node.to_string(),ctx.account,ctx.region,cluster_name,group_name,node["id"].as_str()])?;
                        remaining -= 1;
                    }
                }
                // A deletion admitted after the snapshot is handled on the next tick.
                if current["status"] == "DELETING" && doc["status"] != "DELETING" {
                    continue;
                }
                tx.commit()?;
                nodes
            };
            let mut ready = 0;
            let mut remaining = 0;
            let mut issue = None;
            let mut fatal = false;
            for node in &nodes {
                let result = if node["state"] == "DELETING" {
                    self.cleanup_worker(cluster, &group, node, &api, server)
                        .await
                } else {
                    self.prepare_worker(ctx, cluster, &doc, &group, node, &api, server)
                        .await
                };
                match result {
                    Ok(true) if node["state"] == "DELETING" => {
                        self.store.lock()?.execute("DELETE FROM eks_nodegroup_nodes WHERE account=?1 AND region=?2 AND cluster=?3 AND nodegroup=?4 AND id=?5 AND json_extract(document,'$.state')='DELETING'",params![ctx.account,ctx.region,cluster_name,group_name,node["id"].as_str()])?;
                    }
                    Ok(true) => {
                        ready += 1;
                        remaining += 1;
                    }
                    Ok(false) => {
                        remaining += 1;
                        if node["state"] != "DELETING"
                            && node["state"] == "CREATING"
                            && now() > node["deadline"].as_f64().unwrap_or(f64::MAX)
                        {
                            fatal = true;
                        }
                    }
                    Err(error) => {
                        remaining += 1;
                        if error.code == "WorkerDataMissing" {
                            self.store.lock()?.execute("UPDATE eks_nodegroup_nodes SET document=json_set(document,'$.state','DELETING','$.deleteDeadline',?1) WHERE account=?2 AND region=?3 AND cluster=?4 AND nodegroup=?5 AND id=?6",params![now()+900.0,ctx.account,ctx.region,cluster_name,group_name,node["id"].as_str()])?;
                        }
                        fatal |= error.code == "ContainerOwnershipConflict";
                        issue = Some(
                            json!({"code":if node["state"]=="DELETING" {"NodeTerminationFailure"} else {"NodeCreationFailure"},"message":error.message,"resourceIds":[node["name"]]}),
                        );
                    }
                }
            }
            let mut db = self.store.lock()?;
            let tx = db.transaction()?;
            let (current, current_internal) = nodegroups::load(&tx, ctx, cluster_name, group_name)?;
            if current_internal["generation"] != generation || current_internal["id"] != group["id"]
            {
                continue;
            }
            if current["status"] == "DELETING" && remaining == 0 {
                tx.execute("DELETE FROM eks_nodegroups WHERE account=?1 AND region=?2 AND cluster=?3 AND name=?4",params![ctx.account,ctx.region,cluster_name,group_name])?;
            } else {
                let complete = ready == desired && remaining == desired && issue.is_none();
                let failed = fatal
                    || now() > group["deadline"].as_f64().unwrap_or(f64::MAX)
                        && matches!(current["status"].as_str(), Some("CREATING" | "UPDATING"));
                let status = if current["status"] == "DELETING" {
                    "DELETING"
                } else if complete {
                    "ACTIVE"
                } else if failed && current["status"] == "CREATING" {
                    "CREATE_FAILED"
                } else if failed
                    || matches!(current["status"].as_str(), Some("ACTIVE" | "DEGRADED"))
                {
                    "DEGRADED"
                } else {
                    current["status"].as_str().unwrap_or("CREATING")
                };
                let issues = if complete {
                    json!([])
                } else {
                    json!([issue.unwrap_or_else(||json!({"code":"NodeCreationFailure","message":"Managed Kubernetes workers are not ready","resourceIds":[]}))])
                };
                tx.execute("UPDATE eks_nodegroups SET document=json_set(document,'$.status',?1,'$.health.issues',json(?2)) WHERE account=?3 AND region=?4 AND cluster=?5 AND name=?6",params![status,issues.to_string(),ctx.account,ctx.region,cluster_name,group_name])?;
                if current["status"] == "UPDATING" && (complete || failed) {
                    let errors = if complete {
                        json!([])
                    } else {
                        json!([{"errorCode":"NodeCreationFailure","errorMessage":"Managed workers did not reach the requested configuration"}])
                    };
                    tx.execute("UPDATE eks_nodegroup_updates SET document=json_set(document,'$.status',?1,'$.errors',json(?2)) WHERE account=?3 AND region=?4 AND cluster=?5 AND nodegroup=?6 AND id=?7",params![if complete {"Successful"} else {"Failed"},errors.to_string(),ctx.account,ctx.region,cluster_name,group_name,current_internal["update"].as_str()])?;
                }
            }
            tx.commit()?;
        }
        Ok(())
    }
}
