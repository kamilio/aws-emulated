//! Keep Kubernetes service DNS local and resolve other names in the cluster's VPC.
use super::*;

const OWNER: &str = "aws-emulated.eks.dns-owner";
const UPSTREAM: &str = "aws-emulated.eks.dns-upstream";
const REVISION: &str = "aws-emulated.eks.dns-revision";

impl Clusters {
    pub(super) async fn dns_upstream(
        &self,
        account: &str,
        region: &str,
        doc: &Value,
        internal: &mut Value,
    ) -> Result<String, Error> {
        let id = required(internal, "id")?.to_owned();
        if let Some((_, target)) = self
            .dns
            .lock()
            .map_err(|_| Error::internal("EKS DNS listeners poisoned"))?
            .get(&id)
        {
            return Ok(target.clone());
        }
        let callback = self.pod_callback(internal).await?;
        let host = callback
            .host_str()
            .ok_or_else(|| Error::internal("Missing EKS DNS callback host"))?;
        let host = tokio::net::lookup_host((host, 0))
            .await
            .map_err(|e| Error::internal(format!("Cannot resolve EKS DNS callback: {e}")))?
            .find(|address| address.is_ipv4())
            .ok_or_else(|| Error::internal("EKS DNS requires a pod-reachable IPv4 callback"))?
            .ip();
        let port = match internal["dns"].get("port") {
            Some(value) => value
                .as_u64()
                .and_then(|v| u16::try_from(v).ok())
                .filter(|v| *v != 0)
                .ok_or_else(|| Error::internal("Invalid saved EKS DNS port"))?,
            None => 0,
        };
        let listener = crate::dns::bind_scoped(
            self.store.clone(),
            (std::net::Ipv4Addr::UNSPECIFIED, port).into(),
            account.to_owned(),
            Some((
                region.to_owned(),
                required(&doc["resourcesVpcConfig"], "vpcId")?.to_owned(),
            )),
            true,
            #[cfg(feature = "discovery")]
            self.services.clone(),
        )
        .await
        .map_err(|e| Error::internal(format!("Cannot bind EKS DNS endpoint: {e}")))?;
        let port = listener.address.port();
        if internal["dns"].get("port").is_none() {
            let saved = json!({"port":port});
            let updated = self.store.lock()?.execute("UPDATE eks_clusters SET internal=json_set(internal,'$.dns',json(?1)) WHERE account=?2 AND region=?3 AND json_extract(internal,'$.id')=?4 AND json_extract(document,'$.status') IN ('CREATING','ACTIVE')",params![saved.to_string(),account,region,id])?;
            if updated != 1 {
                return Err(in_use("Cluster is being deleted"));
            }
            internal["dns"] = saved;
        }
        let target = format!("{host}:{port}");
        self.dns
            .lock()
            .map_err(|_| Error::internal("EKS DNS listeners poisoned"))?
            .insert(id, (listener, target.clone()));
        Ok(target)
    }
}

fn corefile(current: &str, previous: &str, target: &str) -> Result<String, Error> {
    let mut matched = 0;
    let mut lines = Vec::new();
    for line in current.lines() {
        let fields = line.split_whitespace().collect::<Vec<_>>();
        if fields.starts_with(&["forward", "."]) {
            matched += 1;
            if !matches!(fields.len(), 3 | 4)
                || (fields.len() == 4 && fields[3] != "{")
                || (fields[2] != previous && fields[2] != "/etc/resolv.conf")
            {
                return Err(Error::new(
                    "ConfigurationConflict",
                    "CoreDNS default forwarding was changed by another controller",
                ));
            }
            lines.push(line.replacen(fields[2], target, 1));
        } else {
            lines.push(line.to_owned());
        }
    }
    if matched != 1 {
        return Err(Error::new(
            "ConfigurationConflict",
            "CoreDNS must have exactly one default forwarding rule",
        ));
    }
    Ok(format!("{}\n", lines.join("\n")))
}

pub(super) async fn configure(
    client: &reqwest::Client,
    endpoint: &str,
    target: &str,
    id: &str,
) -> Result<bool, Error> {
    let url = format!("{endpoint}/api/v1/namespaces/kube-system/configmaps/coredns");
    let response = client
        .get(&url)
        .send()
        .await
        .map_err(|e| Error::internal(e.to_string()))?;
    if response.status() == reqwest::StatusCode::NOT_FOUND {
        return Ok(false);
    }
    let map: Value = response
        .error_for_status()
        .map_err(|e| Error::internal(e.to_string()))?
        .json()
        .await
        .map_err(|e| Error::internal(e.to_string()))?;
    let annotations = &map["metadata"]["annotations"];
    if annotations.get(OWNER).is_some_and(|owner| owner != id) {
        return Err(Error::new(
            "ConfigurationConflict",
            "CoreDNS forwarding is owned by another cluster",
        ));
    }
    let current = required(&map["data"], "Corefile")?;
    let previous = annotations[UPSTREAM].as_str().unwrap_or("/etc/resolv.conf");
    let desired = corefile(current, previous, target)?;
    if current != desired || annotations[OWNER] != id || annotations[UPSTREAM] != target {
        let body = json!({"metadata":{"resourceVersion":map["metadata"]["resourceVersion"],"annotations":{OWNER:id,UPSTREAM:target}},"data":{"Corefile":desired}});
        let response = client
            .patch(&url)
            .header("Content-Type", "application/merge-patch+json")
            .json(&body)
            .send()
            .await
            .map_err(|e| Error::internal(e.to_string()))?;
        if response.status() == reqwest::StatusCode::CONFLICT {
            return Ok(false);
        }
        response
            .error_for_status()
            .map_err(|e| Error::internal(e.to_string()))?;
        return Ok(false);
    }
    // Restart only CoreDNS when its managed forwarding changes. Waiting for the
    // rollout avoids reporting a new cluster ready while it still uses host DNS.
    let url = format!("{endpoint}/apis/apps/v1/namespaces/kube-system/deployments/coredns");
    let response = client
        .get(&url)
        .send()
        .await
        .map_err(|e| Error::internal(e.to_string()))?;
    if response.status() == reqwest::StatusCode::NOT_FOUND {
        return Ok(false);
    }
    let deployment: Value = response
        .error_for_status()
        .map_err(|e| Error::internal(e.to_string()))?
        .json()
        .await
        .map_err(|e| Error::internal(e.to_string()))?;
    let revision = format!("{:x}", Sha256::digest(desired.as_bytes()));
    if deployment["spec"]["template"]["metadata"]["annotations"][REVISION] != revision {
        let body = json!({"metadata":{"resourceVersion":deployment["metadata"]["resourceVersion"]},"spec":{"template":{"metadata":{"annotations":{REVISION:revision}}}}});
        let response = client
            .patch(&url)
            .header("Content-Type", "application/merge-patch+json")
            .json(&body)
            .send()
            .await
            .map_err(|e| Error::internal(e.to_string()))?;
        if response.status() == reqwest::StatusCode::CONFLICT {
            return Ok(false);
        }
        response
            .error_for_status()
            .map_err(|e| Error::internal(e.to_string()))?;
        return Ok(false);
    }
    let replicas = deployment["spec"]["replicas"].as_u64().unwrap_or(1);
    let status = &deployment["status"];
    Ok(replicas > 0
        && status["observedGeneration"].as_u64().unwrap_or(0)
            >= deployment["metadata"]["generation"].as_u64().unwrap_or(1)
        && status["updatedReplicas"].as_u64().unwrap_or(0) == replicas
        && status["replicas"].as_u64().unwrap_or(0) == replicas
        && status["availableReplicas"].as_u64().unwrap_or(0) >= replicas)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preserves_kubernetes_plugins_and_user_owned_forwarding() {
        let stock = ".:53 {\n    errors\n    kubernetes cluster.local in-addr.arpa ip6.arpa {\n        pods insecure\n        fallthrough in-addr.arpa ip6.arpa\n    }\n    forward . /etc/resolv.conf {\n        max_concurrent 1000\n    }\n    cache 30\n    import /etc/coredns/custom/*.override\n}\nimport /etc/coredns/custom/*.server\n";
        let managed = corefile(stock, "/etc/resolv.conf", "10.0.2.2:1234").unwrap();
        assert_eq!(managed, stock.replace("/etc/resolv.conf", "10.0.2.2:1234"));
        assert_eq!(
            corefile(&managed, "10.0.2.2:1234", "10.0.2.2:1234").unwrap(),
            managed
        );
        assert_eq!(
            corefile(&managed, "10.0.2.2:1234", "10.0.2.3:1234").unwrap(),
            managed.replace("10.0.2.2", "10.0.2.3")
        );
        for conflict in [
            stock.replace("/etc/resolv.conf", "192.0.2.1"),
            stock.replace("/etc/resolv.conf", "/etc/resolv.conf 192.0.2.1"),
            stock.replace("forward .", "forward example.org"),
            format!("{stock}forward . /etc/resolv.conf\n"),
        ] {
            assert_eq!(
                corefile(&conflict, "/etc/resolv.conf", "10.0.2.2:1234")
                    .unwrap_err()
                    .code,
                "ConfigurationConflict"
            );
        }
    }

    #[tokio::test]
    async fn listener_checkpoint_failure_releases_sockets_and_restart_keeps_port() {
        let directory = std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("eks-dns-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&directory).unwrap();
        let database = directory.join("state.sqlite");
        let store = Arc::new(Store::open(&database).unwrap());
        let doc = json!({"status":"CREATING","resourcesVpcConfig":{"vpcId":"vpc-test"}});
        let mut internal = json!({"id":"cluster"});
        store
            .lock()
            .unwrap()
            .execute(
                "INSERT INTO eks_clusters VALUES ('000000000000','us-east-1','app',?1,?2)",
                params![doc.to_string(), internal.to_string()],
            )
            .unwrap();
        let create = || {
            Clusters::new(
                store.clone(),
                "/unused/docker".into(),
                &database,
                "http://127.0.0.1:4566".into(),
            )
            .unwrap()
        };
        let runtime = create();
        store.lock().unwrap().execute_batch("CREATE TRIGGER fail BEFORE UPDATE OF internal ON eks_clusters BEGIN SELECT RAISE(FAIL,'DNS checkpoint failed'); END").unwrap();
        assert!(
            runtime
                .dns_upstream("000000000000", "us-east-1", &doc, &mut internal)
                .await
                .is_err()
        );
        assert!(runtime.dns.lock().unwrap().is_empty());
        assert!(internal.get("dns").is_none());
        store
            .lock()
            .unwrap()
            .execute_batch("DROP TRIGGER fail")
            .unwrap();
        let first = runtime
            .dns_upstream("000000000000", "us-east-1", &doc, &mut internal)
            .await
            .unwrap();
        assert_eq!(
            runtime
                .dns_upstream("000000000000", "us-east-1", &doc, &mut internal)
                .await
                .unwrap(),
            first
        );
        let saved: String = store
            .lock()
            .unwrap()
            .query_row("SELECT internal FROM eks_clusters", [], |r| r.get(0))
            .unwrap();
        let mut saved: Value = serde_json::from_str(&saved).unwrap();
        assert_eq!(saved, internal);
        drop(runtime);
        tokio::task::yield_now().await;
        let occupied = std::net::TcpListener::bind(&first).unwrap();
        let runtime = create();
        assert!(
            runtime
                .dns_upstream("000000000000", "us-east-1", &doc, &mut saved)
                .await
                .unwrap_err()
                .message
                .contains("Cannot bind EKS DNS endpoint")
        );
        assert!(runtime.dns.lock().unwrap().is_empty());
        assert_eq!(saved, internal);
        drop(occupied);
        assert_eq!(
            runtime
                .dns_upstream("000000000000", "us-east-1", &doc, &mut saved)
                .await
                .unwrap(),
            first
        );
        drop(runtime);
        tokio::task::yield_now().await;
        drop(store);
        std::fs::remove_dir_all(directory).unwrap();
    }
}
