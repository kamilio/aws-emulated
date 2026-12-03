//! Default k3s runtime output, using the shared durable container collector.
use super::*;

impl Clusters {
    async fn capture_logs(
        &self,
        cluster: &Value,
        container: &str,
        nodegroup: Option<&str>,
        finalize: bool,
    ) -> Result<(), Error> {
        #[cfg(feature = "discovery")]
        let discovered = self.services.is_some();
        #[cfg(not(feature = "discovery"))]
        let discovered = false;
        let (account, region, name, owner): (String,String,String,Option<String>) = self.store.lock()?.query_row("SELECT account,region,name,json_extract(internal,'$.logOwner') FROM eks_clusters WHERE json_extract(internal,'$.id')=?1",[required(cluster,"id")?],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)))?;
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
        let _ = (account, region, name, nodegroup, finalize, container);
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
            {
                let mut db = self.store.lock()?;
                let tx = db.transaction()?;
                tx.execute("UPDATE eks_clusters SET internal=json_set(internal,'$.logOwner',?1) WHERE json_extract(internal,'$.id')=?2 AND json_extract(internal,'$.logOwner') IS NULL",params![if remote {"remote"}else{"local"},cluster["id"].as_str()])?;
                tx.execute("INSERT OR IGNORE INTO eks_log_sources(container,cluster,account,region,log_group,log_stream,cursors) VALUES(?1,?2,?3,?4,?5,?6,'{}')",params![container,cluster["id"].as_str(),account,region,group,stream])?;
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
            self.capture_logs(cluster, container, nodegroup, true)
                .await?;
        }
        Ok(())
    }
    pub(super) fn forget_logs(&self, container: &str) -> Result<(), Error> {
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
            self.capture_logs(cluster, &name, None, native["State"]["Running"] != true)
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
pub(crate) fn redact(db: &Connection, container: &str, events: &mut [Value]) -> Result<(), Error> {
    let secret:Option<String>=db.query_row("SELECT json_extract(c.internal,'$.authSecret') FROM eks_clusters c JOIN eks_log_sources s ON json_extract(c.internal,'$.id')=s.cluster WHERE s.container=?1",[container],|r|r.get(0)).optional()?.flatten();
    if let Some(secret) = secret.filter(|v| !v.is_empty()) {
        for event in events {
            if let Some(message) = event["message"].as_str() {
                event["message"] = json!(message.replace(&secret, "[REDACTED]"));
            }
        }
    }
    Ok(())
}
