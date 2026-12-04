use super::*;
use crate::ec2_catalog::eks_workers;
use crate::eks::{compute, nodegroups};

struct Plan {
    doc: Value,
    group: Value,
    asg_internal: Value,
    nodes: Vec<Value>,
    desired: u64,
    capacity_missing: bool,
    group_deleting: bool,
}

impl Clusters {
    pub async fn worker_console(&self, ctx: &Context, instance_id: &str) -> Result<Vec<u8>, Error> {
        let (cluster, group, node) = {
            let db = self.store.lock()?;
            let row:Option<(String,String,String)>=db.query_row("SELECT cluster,nodegroup,document FROM eks_nodegroup_nodes WHERE account=?1 AND region=?2 AND json_extract(document,'$.instanceId')=?3",params![ctx.account,ctx.region,instance_id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
            let Some((cluster_name, group_name, raw)) = row else {
                return Ok(vec![]);
            };
            let (_, cluster) = super::super::cluster(&db, ctx, &cluster_name)?;
            let (_, group) = nodegroups::load(&db, ctx, &cluster_name, &group_name)?;
            (cluster, group, serde_json::from_str::<Value>(&raw)?)
        };
        let name = self.worker_name(&cluster, &node);
        if let Some(machines) = self.machines(&cluster)? {
            return machines.console(&name);
        }
        if self
            .worker_object("container", &name, &cluster, &group, &node)
            .await?
            .is_none()
        {
            return Ok(vec![]);
        }
        // Docker writes container stderr logs to its own stderr.
        let output = tokio::time::timeout(
            Duration::from_secs(30),
            Command::new(&self.docker)
                .args(["logs", "--tail", "200", &name])
                .kill_on_drop(true)
                .output(),
        )
        .await
        .map_err(|_| Error::internal("Worker console timed out"))?
        .map_err(|e| Error::internal(e.to_string()))?;
        if !output.status.success() {
            return Err(Error::internal("Cannot read worker console"));
        }
        let mut bytes = output.stdout;
        bytes.extend(output.stderr);
        if bytes.len() > 65536 {
            bytes.drain(..bytes.len() - 65536);
        }
        Ok(bytes)
    }
    pub async fn service_worker_console(
        &self,
        ctx: &Context,
        input: &Value,
    ) -> Result<Value, Error> {
        let id = required(input, "instanceId")?;
        let owner = required(input, "owner")?;
        let node = required(input, "node")?;
        let owned:bool=self.store.lock()?.query_row("SELECT EXISTS(SELECT 1 FROM eks_nodegroup_nodes n JOIN eks_nodegroups g ON n.account=g.account AND n.region=g.region AND n.cluster=g.cluster AND n.nodegroup=g.name WHERE n.account=?1 AND n.region=?2 AND n.id=?3 AND json_extract(n.document,'$.instanceId')=?4 AND json_extract(n.document,'$.computeOwner')=?5 AND json_extract(g.internal,'$.id')=?5 AND json_extract(g.internal,'$.computeOwner')='remote')",params![ctx.account,ctx.region,node,id,owner],|r|r.get(0))?;
        if !owned {
            return Err(Error::new(
                "ResourceNotFoundException",
                "Independent worker is not owned here",
            ));
        }
        Ok(
            json!({"output":base64::engine::general_purpose::STANDARD.encode(self.worker_console(ctx,id).await?)}),
        )
    }
    async fn worker_state(&self, ctx: &Context, node: &Value) -> Result<(Value, Value), Error> {
        if node.get("computeOwner").is_some() {
            #[cfg(feature = "discovery")]
            {
                let state = super::super::compute_remote::worker(
                    ctx,
                    node,
                    "ReadEksWorker",
                    json!({}),
                    self.services.as_ref(),
                )
                .await?;
                if state["instance"]["instanceId"] != node["instanceId"]
                    || state["attributes"]["nodeId"] != node["id"]
                    || state["attributes"]["groupId"] != node["computeOwner"]
                {
                    return Err(Error::internal("Independent worker state mismatch"));
                }
                return Ok((state["instance"].clone(), state["attributes"].clone()));
            }
            #[cfg(not(feature = "discovery"))]
            return Err(Error::new(
                "ServiceDisabled",
                "Restore discovery for the managed EC2 owner",
            ));
        }
        let db = self.store.lock()?;
        Ok((
            compute::instance(&db, ctx, node)?,
            crate::ec2_catalog::instance_attributes(&db, ctx, required(node, "instanceId")?)?,
        ))
    }
    async fn worker_checkpoint(
        &self,
        ctx: &Context,
        node: &Value,
        operation: &str,
        restart: &str,
        started: &str,
    ) -> Result<bool, Error> {
        if node.get("computeOwner").is_some() {
            #[cfg(feature = "discovery")]
            {
                let result = super::super::compute_remote::worker(
                    ctx,
                    node,
                    "CheckpointEksWorker",
                    json!({"operation":operation,"restart":restart,"started":started}),
                    self.services.as_ref(),
                )
                .await?;
                return Ok(result["applied"] == true);
            }
            #[cfg(not(feature = "discovery"))]
            return Err(Error::new(
                "ServiceDisabled",
                "Restore discovery for the managed EC2 owner",
            ));
        }
        let db = self.store.lock()?;
        match operation {
            "ready" => eks_workers::ready(&db, ctx, node)?,
            "stopped" => eks_workers::stopped(&db, ctx, node)?,
            "begin_restart" => return eks_workers::begin_restart(&db, ctx, node, restart, started),
            "finish_restart" => eks_workers::finish_restart(&db, ctx, node, restart)?,
            _ => return Err(Error::internal("Invalid worker checkpoint")),
        }
        Ok(true)
    }
    pub(super) async fn worker_object(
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
    pub(super) fn worker_name(&self, cluster: &Value, node: &Value) -> String {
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
        #[cfg(feature = "discovery")]
        let allocated = if node.get("computeOwner").is_some() && node.get("instanceId").is_none() {
            Some(
                super::super::compute_remote::allocate(
                    &self.store,
                    ctx,
                    node,
                    self.services.as_ref(),
                )
                .await?,
            )
        } else {
            None
        };
        #[cfg(feature = "discovery")]
        let node = allocated.as_ref().unwrap_or(node);
        let (instance, attrs) = self.worker_state(ctx, node).await?;
        let container = self.worker_name(cluster, node);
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
            "eks.amazonaws.com/instance-id".into(),
            node["instanceId"].clone(),
        );
        managed.insert(
            "topology.kubernetes.io/zone".into(),
            zones[ordinal % zones.len()].clone(),
        );
        let taints=doc["taints"].as_array().expect("taints").iter().map(|v|json!({"key":v["key"],"value":v["value"].as_str().unwrap_or_default(),"effect":nodegroups::effect(v["effect"].as_str().expect("effect"))})).collect::<Vec<_>>();
        let started = if let Some(machines) = self.machines(cluster)? {
            match instance["instanceState"]["name"].as_str() {
                Some("stopping" | "stopped") => {
                    if machines.started(&container)?.is_some() {
                        self.finish_logs(
                            cluster,
                            &container,
                            Some(required(doc, "nodegroupName")?),
                        )
                        .await?;
                        machines.stop(&container).await?;
                    }
                    self.worker_checkpoint(ctx, node, "stopped", "", "").await?;
                    return Ok(false);
                }
                Some("shutting-down" | "terminated") => return Ok(false),
                _ => {}
            }
            if let Some(request) = attrs["restartRequested"].as_str() {
                if let Some(started) = machines.started(&container)? {
                    let baseline = attrs["restartStartedAt"].as_str().unwrap_or(&started);
                    if attrs["restartStartedAt"].is_null()
                        && !self
                            .worker_checkpoint(ctx, node, "begin_restart", request, &started)
                            .await?
                    {
                        return Ok(false);
                    }
                    if started == baseline {
                        self.finish_logs(
                            cluster,
                            &container,
                            Some(required(doc, "nodegroupName")?),
                        )
                        .await?;
                        machines.stop(&container).await?;
                    }
                }
            }
            let token = machines
                .read(
                    &self.container(cluster),
                    "cat /var/lib/rancher/k3s/server/agent-token",
                )
                .await?;
            let token = std::str::from_utf8(&token)
                .map_err(|_| Error::internal("Invalid worker token"))?
                .trim();
            let config = json!({"server":"https://198.18.0.1:6443","token":token,"node-name":node["name"],"kubelet-arg":[format!("provider-id=aws:///{}/{}",required(&Value::Object(managed.clone()),"topology.kubernetes.io/zone")?,required(node,"instanceId")?),"container-log-max-size=1Mi","container-log-max-files=2"],"node-label":managed.iter().map(|(k,v)|format!("{k}={}",v.as_str().expect("label"))).collect::<Vec<_>>(),"node-taint":taints.iter().map(|v|format!("{}={}:{}",v["key"].as_str().expect("key"),v["value"].as_str().expect("value"),v["effect"].as_str().expect("effect"))).collect::<Vec<_>>()});
            let ready = machines
                .ensure(
                    &container,
                    required(cluster, "id")?,
                    node["state"] == "CREATING",
                    None,
                    &config,
                    &[],
                    true,
                )
                .await?;
            // Launch the replacement before acknowledging the reboot. A failed
            // checkpoint must leave it running; the saved start marker prevents
            // retries from stopping the replacement again.
            if let Some(request) = attrs["restartRequested"].as_str() {
                self.worker_checkpoint(ctx, node, "finish_restart", request, "")
                    .await?;
            }
            if !ready {
                return Ok(false);
            }
            machines
                .started(&container)?
                .ok_or_else(|| Error::internal("EKS worker VM disappeared"))?
        } else {
            match instance["instanceState"]["name"].as_str() {
                Some("stopping" | "stopped") => {
                    if let Some(native) = self
                        .worker_object("container", &container, cluster, group, node)
                        .await?
                    {
                        if native["State"]["Paused"] == true {
                            self.command(&["unpause", &container]).await?;
                        }
                        if native["State"]["Running"] == true {
                            self.command(&["stop", "--time", "10", &container]).await?;
                        }
                    }
                    self.worker_checkpoint(ctx, node, "stopped", "", "").await?;
                    return Ok(false);
                }
                Some("shutting-down" | "terminated") => return Ok(false),
                _ => {}
            }
            if let Some(request) = attrs["restartRequested"].as_str() {
                if let Some(native) = self
                    .worker_object("container", &container, cluster, group, node)
                    .await?
                {
                    // Compare Docker's own start marker across retries, without
                    // depending on the remote daemon sharing the emulator's clock.
                    let started = required(&native["State"], "StartedAt")?;
                    let baseline = attrs["restartStartedAt"].as_str().unwrap_or(started);
                    if attrs["restartStartedAt"].is_null() {
                        let saved = self
                            .worker_checkpoint(ctx, node, "begin_restart", request, started)
                            .await?;
                        if !saved {
                            return Ok(false);
                        }
                    }
                    if started == baseline {
                        if native["State"]["Paused"] == true {
                            self.command(&["unpause", &container]).await?;
                        }
                        self.command(&["restart", "--time", "10", &container])
                            .await?;
                    }
                }
                self.worker_checkpoint(ctx, node, "finish_restart", request, "")
                    .await?;
            }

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
                    "--log-driver",
                    "local",
                    "--log-opt",
                    "max-size=1m",
                    "--log-opt",
                    "max-file=2",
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
                let config = json!({"server":"https://control-plane:6443","token":token,"node-name":node["name"],"kubelet-arg":[format!("provider-id=aws:///{}/{}",managed["topology.kubernetes.io/zone"].as_str().expect("zone"),required(node,"instanceId")?)],"node-label":managed.iter().map(|(k,v)|format!("{k}={}",v.as_str().expect("label"))).collect::<Vec<_>>(),"node-taint":taints.iter().map(|v|format!("{}={}:{}",v["key"].as_str().expect("key"),v["value"].as_str().expect("value"),v["effect"].as_str().expect("effect"))).collect::<Vec<_>>()});
                self.copy_config(&container, "rancher/k3s/config.yaml", &config)
                    .await?;
                self.command(&["start", &container]).await?;
                native = self
                    .worker_object("container", &container, cluster, group, node)
                    .await?
                    .ok_or_else(|| Error::internal("Worker disappeared after start"))?;
            }
            required(&native["State"], "StartedAt")?.to_owned()
        };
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
        if renewed < parse(&json!(started)).unwrap_or(i64::MAX)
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
        if node.get("instanceId").is_some() {
            self.worker_checkpoint(ctx, node, "ready", "", "").await?;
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
        if self.machines(cluster)?.is_none() {
            self.worker_object("container", &container, cluster, group, node)
                .await?;
            self.worker_object("volume", &volume, cluster, group, node)
                .await?;
        }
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
        if let Some(machines) = self.machines(cluster)? {
            self.finish_logs(
                cluster,
                &container,
                Some(required(&group["request"], "nodegroupName")?),
            )
            .await?;
            machines.remove(&container).await?;
        } else {
            if self
                .worker_object("container", &container, cluster, group, node)
                .await?
                .is_some()
            {
                self.finish_logs(
                    cluster,
                    &container,
                    Some(required(&group["request"], "nodegroupName")?),
                )
                .await?;
                self.command(&["rm", "-fv", &container]).await?;
            }
        }
        self.forget_logs(&container)?;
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
        if let Some(machines) = self.machines(cluster)? {
            machines.remove(&container).await?;
        } else {
            if self
                .worker_object("volume", &volume, cluster, group, node)
                .await?
                .is_some()
            {
                self.command(&["volume", "rm", &volume]).await?;
            }
        }
        Ok(true)
    }
    fn plan_nodegroup(
        &self,
        ctx: &Context,
        cluster_name: &str,
        snapshot: &Value,
    ) -> Result<Option<Plan>, Error> {
        let (doc, group, asg, asg_internal) = {
            let mut db = self.store.lock()?;
            let tx = db.transaction()?;
            let (mut doc, mut group) = nodegroups::load(
                &tx,
                ctx,
                cluster_name,
                required(&snapshot, "nodegroupName")?,
            )?;
            compute::provision(&tx, ctx, &mut doc, &mut group)?;
            let (asg, asg_internal) =
                compute::scaling_group(&tx, ctx, &group)?.unwrap_or((Value::Null, Value::Null));
            if asg.is_object() && doc["status"] != "DELETING" && asg_internal["deleting"] != true {
                for (aws, eks) in [
                    ("MinSize", "minSize"),
                    ("MaxSize", "maxSize"),
                    ("DesiredCapacity", "desiredSize"),
                ] {
                    doc["scalingConfig"][eks] = asg[aws].clone();
                }
                tx.execute("UPDATE eks_nodegroups SET document=json_set(document,'$.scalingConfig',json(?1)) WHERE account=?2 AND region=?3 AND cluster=?4 AND name=?5",params![doc["scalingConfig"].to_string(),ctx.account,ctx.region,cluster_name,doc["nodegroupName"].as_str()])?;
            }
            tx.commit()?;
            (doc, group, asg, asg_internal)
        };
        let group_name = required(&doc, "nodegroupName")?;
        let generation = group["generation"].as_i64().unwrap_or(0);
        if doc["status"] == "CREATE_FAILED" {
            return Ok(None);
        }
        let group_deleting = doc["status"] == "DELETING" || asg_internal["deleting"] == true;
        let capacity_missing = group.get("compute").is_some() && asg.is_null();
        let desired = if group_deleting || capacity_missing {
            0
        } else {
            doc["scalingConfig"]["desiredSize"].as_u64().unwrap_or(0)
        };
        let nodes = {
            let mut db = self.store.lock()?;
            let tx = db.transaction()?;
            let (current, current_internal) = nodegroups::load(&tx, ctx, cluster_name, group_name)?;
            let latest = compute::scaling_group(&tx, ctx, &current_internal)?
                .unwrap_or((Value::Null, Value::Null));
            if current_internal["id"] != group["id"]
                || current_internal["generation"] != generation
                || latest.0 != asg
                || latest.1 != asg_internal
            {
                return Ok(None);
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
            for node in &mut nodes {
                if node.get("instanceId").is_none() && group.get("compute").is_some() {
                    compute::allocate(&tx, ctx, &doc, &group, node)?;
                    node["appliedGeneration"] = json!(0);
                    tx.execute("UPDATE eks_nodegroup_nodes SET document=?1 WHERE account=?2 AND region=?3 AND cluster=?4 AND nodegroup=?5 AND id=?6",params![node.to_string(),ctx.account,ctx.region,cluster_name,group_name,node["id"].as_str()])?;
                }
                if node.get("instanceId").is_some() && node["state"] != "DELETING" {
                    let instance = compute::instance(&tx, ctx, node)?;
                    let unhealthy = asg["Instances"].as_array().into_iter().flatten().any(|m| {
                        m["InstanceId"] == node["instanceId"] && m["HealthStatus"] == "Unhealthy"
                    });
                    if matches!(
                        instance["instanceState"]["name"].as_str(),
                        Some("shutting-down" | "terminated")
                    ) || (!compute::suspended(&asg, "ReplaceUnhealthy")
                        && !compute::suspended(&asg, "Terminate")
                        && (unhealthy || instance["instanceState"]["name"] == "stopped"))
                    {
                        node["state"] = json!("DELETING");
                        node["deleteDeadline"] = json!(now());
                        tx.execute("UPDATE eks_nodegroup_nodes SET document=?1 WHERE account=?2 AND region=?3 AND cluster=?4 AND nodegroup=?5 AND id=?6",params![node.to_string(),ctx.account,ctx.region,cluster_name,group_name,node["id"].as_str()])?;
                    }
                }
            }
            let live = nodes.iter().filter(|v| v["state"] != "DELETING").count() as u64;
            if live < desired
                && !compute::suspended(&asg, "Launch")
                && asg_internal["nextAttempt"].as_f64().unwrap_or(0.0) <= now()
            {
                let id = uuid::Uuid::new_v4().simple().to_string();
                let ordinal = current_internal["nextOrdinal"].as_i64().unwrap_or(0);
                let mut node = json!({"id":id,"name":format!("eks-node-{}",&id[..20]),"ordinal":ordinal,"state":"CREATING","deadline":now()+600.0,"appliedGeneration":0,"appliedLabels":{},"appliedTaints":[]});
                compute::allocate(&tx, ctx, &doc, &group, &mut node)?;
                tx.execute("INSERT INTO eks_nodegroup_nodes(account,region,cluster,nodegroup,id,document) VALUES(?1,?2,?3,?4,?5,?6)",params![ctx.account,ctx.region,cluster_name,group_name,id,node.to_string()])?;
                tx.execute("UPDATE eks_nodegroups SET internal=json_set(internal,'$.nextOrdinal',?1) WHERE account=?2 AND region=?3 AND cluster=?4 AND name=?5",params![ordinal+1,ctx.account,ctx.region,cluster_name,group_name])?;
                nodes.push(node);
            } else if live > desired && (group_deleting || !compute::suspended(&asg, "Terminate")) {
                let mut remaining = live - desired;
                let newest = asg["TerminationPolicies"][0] == "NewestInstance";
                let mut candidates = nodes
                    .iter_mut()
                    .filter(|v| v["state"] != "DELETING")
                    .collect::<Vec<_>>();
                if newest {
                    candidates.reverse();
                }
                for node in candidates {
                    if remaining == 0 {
                        break;
                    }
                    if !group_deleting
                        && asg["Instances"].as_array().into_iter().flatten().any(|m| {
                            m["InstanceId"] == node["instanceId"]
                                && m["ProtectedFromScaleIn"] == true
                        })
                    {
                        continue;
                    }
                    node["state"] = json!("DELETING");
                    node["deleteDeadline"] =
                        json!(now() + if group_deleting { 300.0 } else { 900.0 });
                    tx.execute("UPDATE eks_nodegroup_nodes SET document=?1 WHERE account=?2 AND region=?3 AND cluster=?4 AND nodegroup=?5 AND id=?6",params![node.to_string(),ctx.account,ctx.region,cluster_name,group_name,node["id"].as_str()])?;
                    remaining -= 1;
                }
            }
            // A deletion admitted after the snapshot is handled on the next tick.
            if current["status"] == "DELETING" && doc["status"] != "DELETING" {
                return Ok(None);
            }
            compute::members(&tx, ctx, &doc, &group)?;
            tx.commit()?;
            nodes
        };
        Ok(Some(Plan {
            doc,
            group,
            asg_internal,
            nodes,
            desired,
            capacity_missing,
            group_deleting,
        }))
    }
    async fn scaling_change<T>(
        &self,
        ctx: &Context,
        cluster_name: &str,
        group_name: &str,
        operation: impl FnOnce() -> Result<T, Error>,
    ) -> Result<T, Error> {
        #[cfg(feature = "discovery")]
        {
            super::super::scaling::run(
                &self.store,
                ctx,
                cluster_name,
                group_name,
                self.services.as_ref(),
                operation,
            )
            .await
        }
        #[cfg(not(feature = "discovery"))]
        {
            let (doc, internal) = {
                let db = self.store.lock()?;
                nodegroups::load(&db, ctx, cluster_name, group_name)?
            };
            if internal["scalingOwner"] == "remote" || internal["computeOwner"] == "remote" {
                return Err(Error::new(
                    "ServiceDisabled",
                    "Restore discovery to reconcile the managed Auto Scaling owner",
                ));
            }
            if doc["status"] != "DELETING"
                && let Some(name) = internal["compute"]["group"].as_str()
            {
                let pending = self.store.lock()?.query_row("SELECT EXISTS(SELECT 1 FROM autoscaling_groups g LEFT JOIN autoscaling_roles r ON r.token=g.role_token WHERE g.account=?1 AND g.region=?2 AND g.name=?3 AND g.role_token IS NOT NULL AND r.role_id IS NULL AND json_extract(g.internal,'$.deleting') IS NOT 1)",params![ctx.account,ctx.region,name],|r|r.get::<_,bool>(0))?;
                if pending {
                    return Err(Error::new(
                        "ServiceDisabled",
                        "Restore discovery to acquire the managed Auto Scaling role",
                    ));
                }
            }
            operation()
        }
    }
    #[allow(clippy::too_many_arguments)]
    fn finish_nodegroup(
        &self,
        ctx: &Context,
        cluster_name: &str,
        plan: &Plan,
        ready: u64,
        remaining: u64,
        mut issue: Option<Value>,
        fatal: bool,
    ) -> Result<(), Error> {
        let doc = &plan.doc;
        let group = &plan.group;
        let asg_internal = &plan.asg_internal;
        let desired = plan.desired;
        let capacity_missing = plan.capacity_missing;
        let group_deleting = plan.group_deleting;
        let group_name = required(doc, "nodegroupName")?;
        let generation = group["generation"].as_i64().unwrap_or(0);
        let mut db = self.store.lock()?;
        let tx = db.transaction()?;
        let (current, current_internal) = nodegroups::load(&tx, ctx, cluster_name, group_name)?;
        if current_internal["generation"] != generation || current_internal["id"] != group["id"] {
            return Ok(());
        }
        compute::members(&tx, ctx, &doc, &group)?;
        if current["status"] == "DELETING" && remaining == 0 {
            if compute::delete_group(&tx, ctx, &group)? {
                tx.execute("DELETE FROM eks_nodegroups WHERE account=?1 AND region=?2 AND cluster=?3 AND name=?4",params![ctx.account,ctx.region,cluster_name,group_name])?;
            }
        } else {
            let complete = !capacity_missing
                && !group_deleting
                && ready == desired
                && remaining == desired
                && issue.is_none();
            if asg_internal["deleting"] == true && remaining == 0 {
                compute::remove_scaling(&tx, ctx, group)?;
            }
            if capacity_missing || asg_internal["deleting"] == true {
                issue = Some(
                    json!({"code":"AutoScalingGroupNotFound","message":"The managed Auto Scaling group is unavailable","resourceIds":[group["compute"]["group"]]}),
                );
            }
            let failed = fatal
                || now() > group["deadline"].as_f64().unwrap_or(f64::MAX)
                    && matches!(current["status"].as_str(), Some("CREATING" | "UPDATING"));
            let status = if current["status"] == "DELETING" {
                "DELETING"
            } else if complete {
                "ACTIVE"
            } else if failed && current["status"] == "CREATING" {
                "CREATE_FAILED"
            } else if failed || matches!(current["status"].as_str(), Some("ACTIVE" | "DEGRADED")) {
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
        Ok(())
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
        for (document, _) in rows {
            let snapshot: Value = serde_json::from_str(&document)?;
            #[cfg(feature = "discovery")]
            if let Err(error) = super::super::compute_remote::refresh(
                &self.store,
                ctx,
                cluster_name,
                required(&snapshot, "nodegroupName")?,
                self.services.as_ref(),
            )
            .await
            {
                tracing::warn!(%error,"EKS compute state will retry");
                continue;
            }
            #[cfg(feature = "discovery")]
            if let Err(error) = super::super::roles::refresh(
                &self.store,
                ctx,
                cluster_name,
                required(&snapshot, "nodegroupName")?,
                self.services.as_ref(),
            )
            .await
            {
                tracing::warn!(%error,"EKS node role cleanup will retry");
                continue;
            }
            let plan = match self
                .scaling_change(
                    ctx,
                    cluster_name,
                    required(&snapshot, "nodegroupName")?,
                    || self.plan_nodegroup(ctx, cluster_name, &snapshot),
                )
                .await
            {
                Ok(plan) => plan,
                Err(error) => {
                    tracing::warn!(%error,group=%snapshot["nodegroupName"],"EKS worker planning will retry");
                    continue;
                }
            };
            let Some(plan) = plan else {
                continue;
            };
            let doc = &plan.doc;
            let group = &plan.group;
            let nodes = &plan.nodes;
            let group_name = required(doc, "nodegroupName")?;
            let mut ready = 0;
            let mut remaining = 0;
            let mut issue = None;
            let mut fatal = false;
            for node in nodes {
                let result = if node["state"] == "DELETING" {
                    self.cleanup_worker(cluster, &group, node, &api, server)
                        .await
                } else {
                    self.prepare_worker(ctx, cluster, &doc, &group, node, &api, server)
                        .await
                };
                match result {
                    Ok(true) if node["state"] == "DELETING" => {
                        if node.get("computeOwner").is_some() {
                            #[cfg(feature = "discovery")]
                            super::super::compute_remote::worker(
                                ctx,
                                node,
                                "ReleaseEksWorker",
                                json!({}),
                                self.services.as_ref(),
                            )
                            .await?;
                            #[cfg(not(feature = "discovery"))]
                            return Err(Error::new(
                                "ServiceDisabled",
                                "Restore discovery for the managed EC2 owner",
                            ));
                        }
                        let mut db = self.store.lock()?;
                        let tx = db.transaction()?;
                        if node.get("instanceId").is_some() && node.get("computeOwner").is_none() {
                            compute::terminate(&tx, ctx, node)?;
                        }
                        tx.execute("DELETE FROM eks_nodegroup_nodes WHERE account=?1 AND region=?2 AND cluster=?3 AND nodegroup=?4 AND id=?5 AND json_extract(document,'$.state')='DELETING'",params![ctx.account,ctx.region,cluster_name,group_name,node["id"].as_str()])?;
                        tx.commit()?;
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
            if let Err(error) = self
                .scaling_change(ctx, cluster_name, group_name, || {
                    self.finish_nodegroup(ctx, cluster_name, &plan, ready, remaining, issue, fatal)
                })
                .await
            {
                tracing::warn!(%error,%group_name,"EKS worker checkpoint will retry");
            }
        }
        Ok(())
    }
}

#[cfg(all(test, feature = "autoscaling", not(feature = "discovery")))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn removing_discovery_preserves_pending_role_admission_and_allows_cleanup() {
        let directory = std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("eks-role-{}", uuid::Uuid::new_v4()));
        let path = directory.join("state.sqlite");
        let store = Arc::new(Store::open(&path).unwrap());
        let ctx = Context::from_request(&axum::http::HeaderMap::new(), &"/".parse().unwrap(), "");
        {
            let db = store.lock().unwrap();
            db.execute(
                "INSERT INTO eks_clusters VALUES(?1,?2,'app','{}','{}')",
                params![ctx.account, ctx.region],
            )
            .unwrap();
            db.execute(
                "INSERT INTO eks_nodegroups VALUES(?1,?2,'app','workers',?3,?4)",
                params![
                    ctx.account,
                    ctx.region,
                    json!({"status":"CREATING"}).to_string(),
                    json!({"compute":{"group":"managed"}}).to_string()
                ],
            )
            .unwrap();
            db.execute(
                "INSERT INTO autoscaling_groups VALUES(?1,?2,'managed','{}','{}','assignment')",
                params![ctx.account, ctx.region],
            )
            .unwrap();
            db.execute(
                "INSERT INTO autoscaling_roles VALUES('assignment',?1,?2,'owner','role',NULL)",
                params![ctx.account, ctx.region],
            )
            .unwrap();
        }
        let clusters =
            Clusters::new(store.clone(), "unused-docker".into(), &path, String::new()).unwrap();
        let blocked = clusters
            .scaling_change(&ctx, "app", "workers", || -> Result<(), Error> {
                panic!("Workers started before role admission")
            })
            .await;
        assert_eq!(blocked.unwrap_err().code, "ServiceDisabled");
        store
            .lock()
            .unwrap()
            .execute("UPDATE autoscaling_roles SET role_id='confirmed'", [])
            .unwrap();
        assert_eq!(
            clusters
                .scaling_change(&ctx, "app", "workers", || Ok("running"))
                .await
                .unwrap(),
            "running"
        );
        store
            .lock()
            .unwrap()
            .execute("UPDATE autoscaling_roles SET role_id=NULL", [])
            .unwrap();
        store
            .lock()
            .unwrap()
            .execute(
                "UPDATE eks_nodegroups SET document=json_set(document,'$.status','DELETING')",
                [],
            )
            .unwrap();
        assert_eq!(
            clusters
                .scaling_change(&ctx, "app", "workers", || Ok("cleanup"))
                .await
                .unwrap(),
            "cleanup"
        );
        drop(clusters);
        drop(store);
        std::fs::remove_dir_all(directory).unwrap();
    }
}
