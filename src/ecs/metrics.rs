use super::*;
use std::{collections::BTreeMap, time::Duration};

// Keep the destination stable through feature changes and independent restarts.
pub(super) fn bind(
    db: &Connection,
    ctx: &Context,
    service: &str,
    discovery: bool,
) -> Result<bool, Error> {
    let saved: Option<Option<String>> = db.query_row(
        "SELECT owner FROM ecs_metric_checkpoints WHERE account=?1 AND region=?2 AND service=?3",
        params![ctx.account,ctx.region,service], |r| r.get(0),
    ).optional()?;
    let owner = match saved.flatten() {
        Some(owner) => owner,
        None => {
            let local: bool = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='cloudwatch_metrics')",
                [],
                |r| r.get(0),
            )?;
            let owner = if local {
                "local"
            } else if discovery {
                "remote"
            } else {
                return Ok(false);
            };
            db.execute("INSERT INTO ecs_metric_checkpoints(account,region,service,slot,owner) VALUES(?1,?2,?3,-1,?4) ON CONFLICT(account,region,service) DO UPDATE SET owner=excluded.owner",params![ctx.account,ctx.region,service,owner])?;
            owner.to_owned()
        }
    };
    Ok(owner == "remote" || (cfg!(feature = "cloudwatch") && owner == "local"))
}

pub(super) fn remove(db: &Connection, ctx: &Context, service: &str) -> Result<(), Error> {
    db.execute(
        "DELETE FROM ecs_metric_checkpoints WHERE account=?1 AND region=?2 AND service=?3",
        params![ctx.account, ctx.region, service],
    )?;
    Ok(())
}

fn active(db: &Connection, ctx: &Context, service: &str, document: &Value) -> Result<bool, Error> {
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM ecs_services WHERE account=?1 AND region=?2 AND arn=?3 AND json_extract(document,'$.status')='ACTIVE' AND json_extract(document,'$.createdAt')=?4)",params![ctx.account,ctx.region,service,document["createdAt"].as_f64()],|r|r.get(0))?)
}

fn resources(task: &Value, field: &str) -> f64 {
    if let Some(value) = task[field]
        .as_str()
        .and_then(|v| v.parse::<f64>().ok())
        .filter(|v| *v > 0.0)
    {
        return value;
    }
    task["containers"]
        .as_array()
        .expect("containers")
        .iter()
        .map(|container| {
            let value = if field == "memory" {
                container
                    .get("memoryReservation")
                    .unwrap_or(&container["memory"])
            } else {
                &container[field]
            };
            value
                .as_str()
                .and_then(|v| v.parse::<f64>().ok())
                .unwrap_or(0.0)
        })
        .sum()
}
fn usage(stats: &Value) -> (Option<f64>, Option<f64>) {
    let cpu = (|| {
        let current = &stats["cpu_stats"];
        let previous = &stats["precpu_stats"];
        let elapsed = current["system_cpu_usage"]
            .as_u64()?
            .checked_sub(previous["system_cpu_usage"].as_u64()?)?;
        if elapsed == 0 {
            return None;
        }
        let used = current["cpu_usage"]["total_usage"]
            .as_u64()?
            .checked_sub(previous["cpu_usage"]["total_usage"].as_u64()?)?;
        let cpus = current["online_cpus"]
            .as_u64()
            .filter(|v| *v > 0)
            .or_else(|| {
                current["cpu_usage"]["percpu_usage"]
                    .as_array()
                    .filter(|v| !v.is_empty())
                    .map(|v| v.len() as u64)
            })?;
        Some(used as f64 / elapsed as f64 * cpus as f64 * 1024.0)
    })();
    let memory = stats["memory_stats"]["usage"].as_u64().map(|used| {
        let data = &stats["memory_stats"]["stats"];
        let cache = data["total_inactive_file"]
            .as_u64()
            .or_else(|| data["inactive_file"].as_u64())
            .or_else(|| data["cache"].as_u64())
            .unwrap_or(0);
        used.saturating_sub(cache) as f64 / (1024.0 * 1024.0)
    });
    (cpu, memory)
}
fn statistics(bytes: &[u8], id: &str, native: bool) -> Result<Option<Value>, Error> {
    // Podman's stats endpoint returns 200 with no body when the container exits
    // before the sampler observes its new state. Retry without inventing usage.
    if native && bytes.is_empty() {
        return Ok(None);
    }
    let stats: Value = serde_json::from_slice(bytes)?;
    if stats[if native { "Id" } else { "id" }] != id {
        return Err(Error::new(
            "DockerMetricUnavailable",
            "Docker returned statistics for another container",
        ));
    }
    Ok(Some(stats))
}
fn native_cpu(previous: &Value, current: &Value) -> Option<f64> {
    let start = chrono::DateTime::parse_from_rfc3339(previous["read"].as_str()?).ok()?;
    let end = chrono::DateTime::parse_from_rfc3339(current["read"].as_str()?).ok()?;
    let elapsed = (end - start).num_nanoseconds()?;
    if elapsed <= 0 {
        return None;
    }
    let used = current["cpu_stats"]["cpu_usage"]["total_usage"]
        .as_u64()?
        .checked_sub(previous["cpu_stats"]["cpu_usage"]["total_usage"].as_u64()?)?;
    Some(used as f64 / elapsed as f64 * 1024.0)
}
async fn native_memory(root: &std::path::Path, port: u16, id: &str) -> Result<f64, Error> {
    // The native VM uses systemd cgroups. Read from the VM host, since application
    // images need not contain a shell, and verify the cgroup belongs to this ID.
    let mut command = crate::docker::ssh(root, port);
    command.arg(format!(
        r#"set -eu
cgroup=$(podman inspect --format '{{{{.State.CgroupPath}}}}' {id})
test "$cgroup" = '/machine.slice/libpod-{id}.scope'
cat "/sys/fs/cgroup$cgroup/memory.current" "/sys/fs/cgroup$cgroup/memory.stat"
"#
    ));
    let output = tokio::time::timeout(Duration::from_secs(10), command.kill_on_drop(true).output())
        .await
        .map_err(|_| {
            Error::new(
                "DockerOperationTimedOut",
                "Native memory sampling timed out",
            )
        })?
        .map_err(|error| Error::internal(error.to_string()))?;
    if !output.status.success() {
        return Err(Error::new(
            "DockerMetricUnavailable",
            "Native container memory cgroup is unavailable",
        ));
    }
    let text = String::from_utf8_lossy(&output.stdout);
    let memory = (|| {
        let mut lines = text.lines();
        let used = lines.next()?.parse::<u64>().ok()?;
        let cache = lines
            .find_map(|line| line.strip_prefix("inactive_file "))?
            .parse::<u64>()
            .ok()?;
        Some(used.saturating_sub(cache) as f64 / (1024.0 * 1024.0))
    })();
    memory.ok_or_else(|| {
        Error::new(
            "DockerMetricUnavailable",
            "Native memory counters are missing",
        )
    })
}
fn running(db: &Connection, ctx: &Context, service: &str) -> Result<Vec<Value>, Error> {
    let mut stmt = db.prepare("SELECT document FROM ecs_tasks WHERE account=?1 AND region=?2 AND json_extract(internal,'$.serviceArn')=?3 AND json_extract(document,'$.lastStatus')='RUNNING' ORDER BY arn")?;
    stmt.query_map(params![ctx.account, ctx.region, service], |r| {
        r.get::<_, String>(0)
    })?
    .map(|row| Ok(serde_json::from_str(&row?)?))
    .collect()
}
fn identities(tasks: &[Value]) -> BTreeMap<String, Vec<String>> {
    tasks
        .iter()
        .map(|task| {
            (
                task["taskArn"].as_str().expect("task ARN").to_owned(),
                task["containers"]
                    .as_array()
                    .expect("containers")
                    .iter()
                    .filter(|container| container["lastStatus"] == "RUNNING")
                    .map(|container| {
                        container["runtimeId"]
                            .as_str()
                            .unwrap_or_default()
                            .to_owned()
                    })
                    .collect(),
            )
        })
        .collect()
}

fn publish(db: &Connection, ctx: &Context, service: &str, slot: i64, input: &Value) -> Result<(), Error> {
    let owner: String = db.query_row("SELECT owner FROM ecs_metric_checkpoints WHERE account=?1 AND region=?2 AND service=?3",params![ctx.account,ctx.region,service],|r|r.get(0))?;
    if owner == "remote" {
        db.execute("INSERT INTO ecs_metric_pending(id,account,region,service,slot,document) VALUES(?1,?2,?3,?4,?5,?6)",params![uuid::Uuid::new_v4().to_string(),ctx.account,ctx.region,service,slot,input.to_string()])?;
    } else {
        #[cfg(feature = "cloudwatch")]
        crate::cloudwatch::put(db, ctx, input)?;
    }
    db.execute("INSERT INTO ecs_metric_checkpoints(account,region,service,slot) VALUES(?1,?2,?3,?4) ON CONFLICT(account,region,service) DO UPDATE SET slot=excluded.slot",params![ctx.account,ctx.region,service,slot])?;
    Ok(())
}

impl Tasks {
    /// Publish container utilization or local Container Insights counts every twenty seconds.
    /// Remote batches remain queued through CloudWatch outages and missing discovery.
    pub async fn publish_metrics(&self) -> Result<(), Error> {
        let slot = now() as i64 / 20 * 20;
        let services = {
            let db = self.store.lock()?;
            let mut stmt = db.prepare("SELECT s.account,s.region,s.arn,s.document FROM ecs_services s LEFT JOIN ecs_metric_checkpoints m ON m.account=s.account AND m.region=s.region AND m.service=s.arn WHERE json_extract(s.document,'$.status')='ACTIVE' AND COALESCE(m.slot,-1)<?1 ORDER BY s.account,s.region,s.arn")?;
            stmt.query_map([slot], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
        };
        for (account, region, arn, document) in services {
            let ctx = Context {
                account,
                region,
                endpoint: String::new(),
                identity: None,
                access_key: String::new(),
            };
            let service: Value = serde_json::from_str(&document)?;
            if let Err(error) = self.service_metrics(&ctx, &arn, &service).await {
                tracing::warn!(%arn,%error,"ECS service metrics will retry");
            }
        }
        Ok(())
    }
    async fn service_metrics(
        &self,
        ctx: &Context,
        service: &str,
        document: &Value,
    ) -> Result<(), Error> {
        let tasks = {
            let mut db = self.store.lock()?;
            let tx = db.transaction()?;
            if !active(&tx, ctx, service, document)? {
                return Ok(());
            }
            #[cfg(feature = "discovery")]
            let discovery = self.discovered.is_some();
            #[cfg(not(feature = "discovery"))]
            let discovery = false;
            let enabled = bind(&tx, ctx, service, discovery)?;
            if self.local.is_some() {
                // Local processes have no container stats endpoint. Counts come
                // from the same persisted service/task state as DescribeServices.
                if !enabled { return Ok(()); }
                let cluster = load_cluster(&tx, ctx, required(document, "clusterArn")?)?
                    .ok_or_else(|| Error::internal("Missing ECS service cluster"))?;
                if !cluster["settings"].as_array().into_iter().flatten().any(|setting|
                    setting["name"] == "containerInsights" && matches!(setting["value"].as_str(), Some("enabled" | "enhanced"))) {
                    return Ok(());
                }
                let sampled_at = now();
                let slot = sampled_at as i64 / 20 * 20;
                let previous: i64 = tx.query_row("SELECT slot FROM ecs_metric_checkpoints WHERE account=?1 AND region=?2 AND service=?3", params![ctx.account,ctx.region,service], |r|r.get(0))?;
                if previous >= slot { return Ok(()); }
                let (current, _) = services::load(&tx, ctx, required(document, "clusterArn")?, service)?;
                let dimensions = json!([{"Name":"ClusterName","Value":cluster["clusterName"]},{"Name":"ServiceName","Value":current["serviceName"]}]);
                let count: i64 = tx.query_row("SELECT COUNT(*) FROM ecs_tasks WHERE account=?1 AND region=?2 AND json_extract(internal,'$.serviceArn')=?3 AND json_extract(document,'$.lastStatus')='RUNNING'", params![ctx.account,ctx.region,service], |r|r.get(0))?;
                let metrics = [("RunningTaskCount", json!(count)), ("DesiredTaskCount", current["desiredCount"].clone())]
                    .map(|(name, value)| json!({"MetricName":name,"Dimensions":dimensions,"Unit":"Count","Timestamp":sampled_at,"StorageResolution":60,"Value":value}));
                publish(&tx, ctx, service, slot, &json!({"Namespace":"ECS/ContainerInsights","MetricData":metrics}))?;
                tx.commit()?;
                return Ok(());
            }
            let tasks = if enabled {
                running(&tx, ctx, service)?
            } else {
                vec![]
            };
            tx.commit()?;
            tasks
        };
        if tasks.is_empty() {
            return Ok(());
        }
        let ids = identities(&tasks);
        let containers: Vec<_> = ids.values().flatten().cloned().collect();
        if ids.values().any(Vec::is_empty)
            || containers
                .iter()
                .any(|v| v.len() != 64 || !v.bytes().all(|b| b.is_ascii_hexdigit()))
        {
            return Ok(());
        }
        let mut samples = BTreeMap::new();
        for chunk in containers.chunks(16) {
            let mut requests = tokio::task::JoinSet::new();
            for id in chunk {
                let docker = self.docker.clone();
                let id = id.clone();
                requests.spawn(async move {
                    let read = || async {
                        let (status, bytes) = tokio::time::timeout(
                            Duration::from_secs(10),
                            crate::docker::request_engine(
                                &docker,
                                axum::http::Method::GET,
                                &format!("/containers/{id}/stats?stream=false"),
                                vec![],
                            ),
                        )
                        .await
                        .map_err(|_| {
                            Error::new(
                                "DockerOperationTimedOut",
                                "Docker metric sampling timed out",
                            )
                        })??;
                        if !status.is_success() {
                            return Err(Error::new(
                                "DockerMetricUnavailable",
                                format!("Docker stats returned {status}"),
                            ));
                        }
                        statistics(&bytes, &id, docker.native())
                    };
                    let Some(first) = read().await? else {
                        return Ok((id, (None, None)));
                    };
                    let sample = if let crate::docker::Engine::Podman { root, port } = &docker {
                        // Podman omits Docker's previous counters and CPU count. Its
                        // own percentage samples back-to-back, so measure a full interval.
                        tokio::time::sleep(Duration::from_secs(1)).await;
                        let Some(current) = read().await? else {
                            return Ok((id, (None, None)));
                        };
                        (
                            native_cpu(&first, &current),
                            Some(native_memory(root, *port, &id).await?),
                        )
                    } else {
                        usage(&first)
                    };
                    Ok::<_, Error>((id, sample))
                });
            }
            while let Some(result) = requests.join_next().await {
                let (id, sample) = result.map_err(|error| Error::internal(error.to_string()))??;
                samples.insert(id, sample);
            }
        }
        let dimensions = json!([{"Name":"ClusterName","Value":required(document,"clusterArn")?.rsplit('/').next().expect("cluster name")},{"Name":"ServiceName","Value":required(document,"serviceName")?}]);
        let sampled_at = now();
        let slot = sampled_at as i64 / 20 * 20;
        let mut metrics = Vec::new();
        for (field, name) in [("cpu", "CPUUtilization"), ("memory", "MemoryUtilization")] {
            let mut values = Vec::new();
            for task in &tasks {
                let reserved = resources(task, field);
                if reserved <= 0.0 {
                    break;
                }
                let used: Option<f64> = ids[required(task, "taskArn")?]
                    .iter()
                    .map(|id| {
                        if field == "cpu" {
                            samples[id].0
                        } else {
                            samples[id].1
                        }
                    })
                    .sum();
                let Some(used) = used else { break };
                values.push((used, reserved));
            }
            if values.len() != tasks.len() {
                continue;
            }
            let average = values.iter().map(|(used, _)| used).sum::<f64>()
                / values.iter().map(|(_, reserved)| reserved).sum::<f64>()
                * 100.0;
            let minimum = values
                .iter()
                .map(|(used, reserved)| used / reserved * 100.0)
                .fold(f64::INFINITY, f64::min);
            let maximum = values
                .iter()
                .map(|(used, reserved)| used / reserved * 100.0)
                .fold(f64::NEG_INFINITY, f64::max);
            metrics.push(json!({"MetricName":name,"Dimensions":dimensions,"Unit":"Percent","Timestamp":sampled_at,"StorageResolution":60,"StatisticValues":{"SampleCount":1,"Sum":average,"Minimum":minimum,"Maximum":maximum}}));
        }
        if metrics.is_empty() {
            return Ok(());
        }
        let mut db = self.store.lock()?;
        let tx = db.transaction()?;
        let previous: Option<i64> = tx.query_row("SELECT slot FROM ecs_metric_checkpoints WHERE account=?1 AND region=?2 AND service=?3",params![ctx.account,ctx.region,service],|r|r.get(0)).optional()?;
        if !active(&tx, ctx, service, document)?
            || previous.is_some_and(|v| v >= slot)
            || identities(&running(&tx, ctx, service)?) != ids
        {
            return Ok(());
        }
        let input = json!({"Namespace":"AWS/ECS","MetricData":metrics});
        publish(&tx, ctx, service, slot, &input)?;
        tx.commit()?;
        Ok(())
    }
    /// Deliver queued measurements without blocking the container sampler or reconciler.
    #[cfg(feature = "discovery")]
    pub async fn deliver_metrics(&self) -> Result<usize, Error> {
        let now = chrono::Utc::now().timestamp();
        self.store.lock()?.execute(
            "DELETE FROM ecs_metric_pending WHERE slot<=?1",
            [now - 14 * 86400],
        )?;
        let Some(services) = self.discovered.as_ref() else {
            return Ok(0);
        };
        let rows = {
            let db = self.store.lock()?;
            let mut stmt = db.prepare("SELECT id,account,region,document,attempts FROM ecs_metric_pending WHERE available<=?1 ORDER BY slot,id LIMIT 128")?;
            stmt.query_map([now], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, u32>(4)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
        };
        let mut count = 0;
        for (id, account, region, raw, attempts) in rows {
            if !self.store.lock()?.query_row(
                "SELECT EXISTS(SELECT 1 FROM ecs_metric_pending WHERE id=?1)",
                [&id],
                |r| r.get::<_, bool>(0),
            )? {
                continue;
            }
            let ctx = Context {
                account,
                region,
                endpoint: String::new(),
                identity: None,
                access_key: String::new(),
            };
            let metrics: Value = serde_json::from_str(&raw)?;
            match services
                .json(
                    &ctx,
                    "cloudwatch",
                    "AwsEmulatedCloudWatch.PublishMetricBatch",
                    &json!({"Id":id,"Metrics":metrics}),
                )
                .await
            {
                Ok(_) => {
                    self.store
                        .lock()?
                        .execute("DELETE FROM ecs_metric_pending WHERE id=?1", [id])?;
                    count += 1;
                }
                Err(error) => {
                    self.store.lock()?.execute(
                        "UPDATE ecs_metric_pending SET attempts=?2,available=?3 WHERE id=?1",
                        params![
                            id,
                            attempts.saturating_add(1),
                            chrono::Utc::now().timestamp() + (1_i64 << attempts.min(6)).min(60)
                        ],
                    )?;
                    return Err(error);
                }
            }
        }
        Ok(count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn native_stopped_container_has_no_sample() {
        assert_eq!(statistics(b"", "container", true).unwrap(), None);
        assert_eq!(statistics(br#"{"Id":"container"}"#, "container", true).unwrap(), Some(json!({"Id":"container"})));
        assert_eq!(statistics(br#"{"id":"container"}"#, "container", false).unwrap(), Some(json!({"id":"container"})));
        assert!(statistics(b"", "container", false).is_err());
        assert!(statistics(b"{", "container", true).is_err());
        assert!(statistics(br#"{"Id":"other"}"#, "container", true).is_err());
    }
    #[test]
    fn native_cgroup_usage_and_resource_reservations() {
        let stats = json!({"cpu_stats":{"system_cpu_usage":2000,"online_cpus":4,"cpu_usage":{"total_usage":500}},"precpu_stats":{"system_cpu_usage":1000,"cpu_usage":{"total_usage":250}},"memory_stats":{"usage":41943040,"stats":{"inactive_file":8388608}}});
        assert_eq!(usage(&stats), (Some(1024.0), Some(32.0)));
        let mut reset = stats.clone();
        reset["precpu_stats"]["cpu_usage"]["total_usage"] = json!(501);
        assert_eq!(usage(&reset).0, None);
        reset["memory_stats"]["stats"]["total_inactive_file"] = json!(16777216);
        assert_eq!(usage(&reset).1, Some(24.0));
        let mut task = json!({"containers":[{"cpu":"128","memory":"64","memoryReservation":"32"},{"cpu":"256","memory":"128"}]});
        assert_eq!(resources(&task, "cpu"), 384.0);
        assert_eq!(resources(&task, "memory"), 160.0);
        task["cpu"] = json!("512");
        task["memory"] = json!("1024");
        assert_eq!(resources(&task, "cpu"), 512.0);
        assert_eq!(resources(&task, "memory"), 1024.0);
    }
}
