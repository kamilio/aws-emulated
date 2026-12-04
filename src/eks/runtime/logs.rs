//! Default k3s runtime output, using the shared durable container collector.
use super::*;

impl Clusters {
    async fn capture_logs(
        &self,
        cluster: &Value,
        container: &str,
        native: &Value,
        nodegroup: Option<&str>,
        finalize: bool,
    ) -> Result<(), Error> {
        #[cfg(feature = "discovery")]
        let discovered = self.services.is_some();
        #[cfg(not(feature = "discovery"))]
        let discovered = false;
        let (account, region, name, owner, logging): (String,String,String,Option<String>,String) = self.store.lock()?.query_row("SELECT account,region,name,json_extract(internal,'$.logOwner'),COALESCE(json_extract(document,'$.logging'),'{}') FROM eks_clusters WHERE json_extract(internal,'$.id')=?1",[required(cluster,"id")?],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?)))?;
        if owner.is_none() && !discovered && !cfg!(feature = "logs") {
            return Ok(());
        }
        let remote = owner.as_deref().map_or(discovered, |v| v == "remote");
        if (remote && !discovered) || (!remote && !cfg!(feature = "logs")) {
            return Err(Error::new(
                "ServiceDisabled",
                "Restore the EKS log destination before removing its runtime",
            ));
        }
        #[cfg(not(any(feature = "logs", feature = "discovery")))]
        let _ = (
            account, region, name, nodegroup, finalize, container, native, logging,
        );
        #[cfg(any(feature = "logs", feature = "discovery"))]
        {
            let group = match nodegroup {
                Some(group) => format!("/aws/eks/{name}/nodegroup/{group}"),
                None => format!("/aws/eks/{name}/cluster"),
            };
            let stream = format!(
                "k3s-{}-{}",
                if nodegroup.is_some() {
                    "worker"
                } else {
                    "server"
                },
                container.rsplit('-').next().expect("container")
            );
            let logging: Value = serde_json::from_str(&logging)?;
            let exports = json!({"api":super::super::logging::enabled(&logging,"api"),"audit":native["Config"]["Labels"]["aws-emulated.eks.audit"] == "true"});
            {
                let mut db = self.store.lock()?;
                let tx = db.transaction()?;
                tx.execute("UPDATE eks_clusters SET internal=json_set(internal,'$.logOwner',?1) WHERE json_extract(internal,'$.id')=?2 AND json_extract(internal,'$.logOwner') IS NULL",params![if remote {"remote"}else{"local"},cluster["id"].as_str()])?;
                tx.execute("INSERT INTO eks_log_sources(container,cluster,account,region,log_group,log_stream,cursors,exports) VALUES(?1,?2,?3,?4,?5,?6,'{}',?7) ON CONFLICT(container) DO UPDATE SET exports=excluded.exports",params![container,cluster["id"].as_str(),account,region,group,stream,exports.to_string()])?;
                tx.commit()?;
            }
            crate::container_logs::Source::restore(
                self.docker.clone(),
                self.store.clone(),
                container,
                "eks_log_sources",
                true,
                remote,
            )?
            .ok_or_else(|| Error::internal("Missing EKS log source"))?
            .sync(finalize)
            .await?;
            self.capture_pod_logs(container, finalize).await?;
        }
        Ok(())
    }
    pub(super) async fn finish_logs(
        &self,
        cluster: &Value,
        container: &str,
        nodegroup: Option<&str>,
    ) -> Result<(), Error> {
        if let Some(native) = self
            .inspect("container", container, required(cluster, "id")?)
            .await?
        {
            if native["State"]["Paused"] == true {
                self.command(&["unpause", container]).await?;
            }
            if native["State"]["Running"] == true {
                self.command(&["stop", "--time", "10", container]).await?;
            }
            self.capture_logs(cluster, container, &native, nodegroup, true)
                .await?;
        }
        Ok(())
    }
    pub(super) fn forget_logs(&self, container: &str) -> Result<(), Error> {
        #[cfg(any(feature = "logs", feature = "discovery"))]
        pod_logs::forget(&self.store, container)?;
        self.store.lock()?.execute(
            "DELETE FROM eks_log_sources WHERE container=?1",
            [container],
        )?;
        Ok(())
    }
    pub(super) async fn collect_logs(&self, cluster: &Value) -> Result<(), Error> {
        let name = self.container(cluster);
        if let Some(native) = self
            .inspect("container", &name, required(cluster, "id")?)
            .await?
        {
            self.capture_logs(
                cluster,
                &name,
                &native,
                None,
                native["State"]["Running"] != true,
            )
            .await?;
        }
        let workers = {
            let db = self.store.lock()?;
            let mut q=db.prepare("SELECT n.document,g.internal FROM eks_nodegroup_nodes n JOIN eks_nodegroups g ON n.account=g.account AND n.region=g.region AND n.cluster=g.cluster AND n.nodegroup=g.name JOIN eks_clusters c ON c.account=n.account AND c.region=n.region AND c.name=n.cluster WHERE json_extract(c.internal,'$.id')=?1")?;
            q.query_map([cluster["id"].as_str()], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })?
            .collect::<Result<Vec<_>, _>>()?
        };
        for (node, group) in workers {
            let node: Value = serde_json::from_str(&node)?;
            let group: Value = serde_json::from_str(&group)?;
            let name = self.worker_name(cluster, &node);
            if let Some(native) = self
                .worker_object("container", &name, cluster, &group, &node)
                .await?
            {
                // The immutable source request retains the group name during deletion.
                let group_name = required(&group["request"], "nodegroupName")?;
                self.capture_logs(
                    cluster,
                    &name,
                    &native,
                    Some(group_name),
                    native["State"]["Running"] != true,
                )
                .await?;
            }
        }
        Ok(())
    }
}

#[cfg(any(feature = "logs", feature = "discovery"))]
pub(crate) fn route(
    db: &Connection,
    container: &str,
    events: &mut Vec<Value>,
) -> Result<Vec<(String, Vec<Value>)>, Error> {
    let (secret, exports, stream): (Option<String>, String, String) = db.query_row("SELECT json_extract(c.internal,'$.authSecret'),s.exports,s.log_stream FROM eks_clusters c JOIN eks_log_sources s ON json_extract(c.internal,'$.id')=s.cluster WHERE s.container=?1",[container],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
    if let Some(secret) = secret.filter(|v| !v.is_empty()) {
        for event in events.iter_mut() {
            if let Some(message) = event["message"].as_str() {
                event["message"] = json!(message.replace(&secret, "[REDACTED]"));
            }
        }
    }
    let Some(id) = stream.strip_prefix("k3s-server-") else {
        return Ok(Vec::new());
    };
    let exports: Value = serde_json::from_str(&exports)?;
    let mut audit = Vec::new();
    events.retain(|event| {
        let record = event["message"]
            .as_str()
            .and_then(|message| serde_json::from_str::<Value>(message).ok());
        if record.is_some_and(|record| {
            record["apiVersion"] == "audit.k8s.io/v1" && record["kind"] == "Event"
        }) {
            if exports["audit"] == true {
                audit.push(event.clone());
            }
            false
        } else {
            true
        }
    });
    let mut routed = Vec::new();
    if exports["api"] == true {
        routed.push((format!("kube-apiserver-{id}"), events.clone()));
    }
    if !audit.is_empty() {
        routed.push((format!("kube-apiserver-audit-{id}"), audit));
    }
    Ok(routed)
}
