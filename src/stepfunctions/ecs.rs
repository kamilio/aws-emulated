use super::*;

// ECS structure members use camelCase; ASL uses PascalCase. Map keys are data.
fn members(value: &Value, upper: bool) -> Value {
    match value {
        Value::Array(values) => Value::Array(values.iter().map(|v| members(v, upper)).collect()),
        Value::Object(values) => Value::Object(
            values
                .iter()
                .map(|(key, value)| {
                    let mut chars = key.chars();
                    let name = chars
                        .next()
                        .map(|first| {
                            format!(
                                "{}{}",
                                if upper {
                                    first.to_ascii_uppercase()
                                } else {
                                    first.to_ascii_lowercase()
                                },
                                chars.as_str()
                            )
                        })
                        .unwrap_or_default();
                    let value = if matches!(
                        key.as_str(),
                        "Options" | "options" | "DockerLabels" | "dockerLabels"
                            | "DriverOpts" | "driverOpts" | "Labels" | "labels"
                    ) {
                        value.clone()
                    } else {
                        members(value, upper)
                    };
                    (name, value)
                })
                .collect(),
        ),
        _ => value.clone(),
    }
}

fn placement_failed(response: &Value) -> bool {
    response["failures"].as_array().is_some_and(|failures| !failures.is_empty())
}

pub(super) fn schedule(
    db: &Connection,
    ctx: &Context,
    execution: &str,
    resource: &str,
    input: &Value,
    deadline: f64,
) -> Result<String, Error> {
    let id = tasks::schedule(db, execution, resource, input, deadline)?;
    let mut request = members(input, false);
    if resource.ends_with(":runTask") || resource.ends_with(":runTask.sync") || resource.ends_with(":runTask.waitForTaskToken") {
        request
            .as_object_mut()
            .ok_or_else(|| invalid("ECS parameters must be an object"))?
            .entry("clientToken")
            .or_insert_with(|| json!(id));
    }
    // Retained local catalogs keep ownership when a module is temporarily removed.
    let local: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='ecs_clusters' AND type='table')",
        [],
        |r| r.get(0),
    )?;
    db.execute("INSERT INTO stepfunctions_ecs(id,execution,account,region,resource,request,remote) VALUES(?1,?2,?3,?4,?5,?6,?7)", params![id,execution,ctx.account,ctx.region,resource,request.to_string(),!local])?;
    Ok(id)
}

pub fn recover_ecs_tasks(store: &Store) -> Result<(), Error> {
    store
        .lock()?
        .execute("UPDATE stepfunctions_ecs SET claimed=0", [])?;
    Ok(())
}

pub struct EcsTask {
    id: String,
    execution: String,
    ctx: Context,
    resource: String,
    request: Value,
    response: Option<Value>,
    remote: bool,
    attempts: u32,
}

pub fn claim_ecs_task(store: &Store, endpoint: &str) -> Result<Option<EcsTask>, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    // No request has left the process, so cancelled work can be forgotten safely.
    tx.execute("DELETE FROM stepfunctions_ecs WHERE dispatched=0 AND NOT EXISTS(SELECT 1 FROM stepfunctions_tasks t WHERE t.id=stepfunctions_ecs.id AND t.deadline>?1)", [now()])?;
    let row = tx.query_row("SELECT id,execution,account,region,resource,request,response,remote,attempts,dispatched FROM stepfunctions_ecs WHERE claimed=0 AND available<=?1 ORDER BY available,rowid LIMIT 1", [now()], |r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,String>(3)?,r.get::<_,String>(4)?,r.get::<_,String>(5)?,r.get::<_,Option<String>>(6)?,r.get::<_,bool>(7)?,r.get::<_,u32>(8)?,r.get::<_,bool>(9)?))).optional()?;
    let Some((
        id,
        execution,
        account,
        region,
        resource,
        request,
        response,
        remote,
        attempts,
        dispatched,
    )) = row
    else {
        tx.commit()?;
        return Ok(None);
    };
    let task = EcsTask {
        id,
        execution,
        ctx: Context {
            account,
            region,
            endpoint: endpoint.into(),
            identity: None,
            access_key: String::new(),
        },
        resource,
        request: serde_json::from_str(&request)?,
        response: response.map(|v| serde_json::from_str(&v)).transpose()?,
        remote,
        attempts,
    };
    if !dispatched {
        if let Err(error) = executions::task_history(
            &tx,
            &task.execution,
            &task.resource,
            "Started",
            json!({}),
            &task.ctx,
        ) {
            if error.code != "States.HistoryLimitExceeded" {
                return Err(error);
            }
            task.save(&tx, Err(error))?;
            tx.execute("DELETE FROM stepfunctions_ecs WHERE id=?1", [&task.id])?;
            tx.commit()?;
            return Ok(None);
        }
        metrics::claimed(&tx, &task.ctx, &task.id, &task.resource)?;
    }
    tx.execute(
        "UPDATE stepfunctions_ecs SET claimed=1,dispatched=1 WHERE id=?1",
        [&task.id],
    )?;
    tx.commit()?;
    Ok(Some(task))
}

impl EcsTask {
    async fn call(
        &self,
        action: &str,
        input: &Value,
        #[cfg(feature = "ecs")] runtime: &crate::ecs::Tasks,
        #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
    ) -> Result<Value, Error> {
        if !self.remote {
            #[cfg(all(feature = "ecs", feature = "discovery"))]
            return runtime.handle_discovered(&self.ctx, action, input).await;
            #[cfg(all(feature = "ecs", not(feature = "discovery")))]
            return runtime.handle(&self.ctx, action, input);
        } else {
            #[cfg(feature = "discovery")]
            if let Some(services) = services {
                return services
                    .json(
                        &self.ctx,
                        "ecs",
                        &format!("AmazonEC2ContainerServiceV20141113.{action}"),
                        input,
                    )
                    .await;
            }
        }
        let _ = (action, input);
        Err(Error::new(
            "ServiceDisabled",
            "The workflow's ECS destination is unavailable",
        ))
    }

    fn live(&self, db: &Connection) -> Result<bool, Error> {
        Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM stepfunctions_tasks t JOIN stepfunctions_executions e ON e.arn=t.execution WHERE t.id=?1 AND t.deadline>?2 AND e.status='RUNNING')", params![self.id,now()], |r|r.get(0))?)
    }

    fn save(&self, db: &Connection, result: Result<Value, Error>) -> Result<(), Error> {
        let outcome = match result {
            Ok(result) => json!({"result":result}),
            Err(error) => json!({"error":{"code":error.code,"message":error.message}}),
        };
        if callbacks::is_callback(&self.resource) {
            return callbacks::submitted(
                db, &self.ctx, &self.execution, &self.resource, &self.id, &outcome, now(),
            );
        }
        db.execute("UPDATE stepfunctions_tasks SET outcome=?2,completed=?3 WHERE id=?1 AND outcome IS NULL", params![self.id,outcome.to_string(),now()])?;
        db.execute(
            "UPDATE stepfunctions_executions SET available=?2 WHERE arn=?1 AND status='RUNNING'",
            params![self.execution, now()],
        )?;
        Ok(())
    }

    fn finish(&self, store: &Store, result: Result<Value, Error>) -> Result<(), Error> {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        self.save(&tx, result)?;
        tx.execute("DELETE FROM stepfunctions_ecs WHERE id=?1", [&self.id])?;
        tx.commit()?;
        Ok(())
    }

    pub async fn deliver(
        mut self,
        store: &Store,
        #[cfg(feature = "ecs")] runtime: &crate::ecs::Tasks,
        #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
    ) -> Result<(), Error> {
        let result = self
            .advance(
                store,
                #[cfg(feature = "ecs")]
                runtime,
                #[cfg(feature = "discovery")]
                services,
            )
            .await;
        // A transport failure is ambiguous, so replay the persisted client token.
        // A failed source checkpoint also replays that token, never a new RunTask.
        let (delay, error) = match result {
            Ok(()) => (0.25, None),
            Err(error) => (
                ((1_u64 << self.attempts.min(5)).min(30)) as f64,
                Some(error.to_string()),
            ),
        };
        loop {
            let saved = (|| -> Result<(), Error> {
                store.lock()?.execute("UPDATE stepfunctions_ecs SET claimed=0,available=?2,attempts=?3,last_error=?4 WHERE id=?1",params![self.id,now()+delay,if error.is_some() {self.attempts.saturating_add(1)} else {0},error])?;
                Ok(())
            })();
            match saved {
                Ok(()) => return Ok(()),
                Err(error) => {
                    tracing::warn!(%error,task=%self.id,"Workflow ECS checkpoint will retry");
                    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                }
            }
        }
    }

    async fn advance(
        &mut self,
        store: &Store,
        #[cfg(feature = "ecs")] runtime: &crate::ecs::Tasks,
        #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
    ) -> Result<(), Error> {
        macro_rules! call {
            ($action:expr,$input:expr) => {
                self.call(
                    $action,
                    $input,
                    #[cfg(feature = "ecs")]
                    runtime,
                    #[cfg(feature = "discovery")]
                    services,
                )
                .await
            };
        }
        let sync = self.resource.ends_with(".sync");
        if self.response.is_none() {
            let (_, action, sdk) = definition::task(&self.resource)?;
            let action = format!(
                "{}{}",
                action[..1].to_ascii_uppercase(),
                action[1..].split('.').next().expect("action")
            );
            if sync && self.request.get("count").is_some_and(|v| v != 1) {
                return self.finish(store, Err(Error::new("AmazonECS.InvalidParameterException", "RunTask.sync requires a single task; use a Map state for bounded parallel jobs")));
            }
            let response = match call!(&action, &self.request) {
                Ok(response) => response,
                Err(error)
                    if error.status.is_server_error()
                        || matches!(error.code.as_str(), "InternalError" | "ServiceDisabled") =>
                {
                    return Err(error);
                }
                Err(error) => {
                    return self.finish(
                        store,
                        Err(Error::new(
                            &format!("{}.{}", if sdk { "Ecs" } else { "AmazonECS" }, error.code),
                            error.message,
                        )),
                    );
                }
            };
            let mut db = store.lock()?;
            let tx = db.transaction()?;
            tx.execute(
                "UPDATE stepfunctions_ecs SET response=?2 WHERE id=?1",
                params![self.id, response.to_string()],
            )?;
            if sync && !placement_failed(&response) && self.live(&tx)? {
                if let Err(error) = executions::task_history(
                    &tx,
                    &self.execution,
                    &self.resource,
                    "Submitted",
                    json!({"output":members(&response,true).to_string(),"outputDetails":{"truncated":false}}),
                    &self.ctx,
                ) {
                    if error.code != "States.HistoryLimitExceeded" {
                        return Err(error);
                    }
                    self.save(&tx, Err(error))?;
                    tx.commit()?;
                    return Ok(());
                }
            }
            tx.commit()?;
            self.response = Some(response);
        }
        let response = self.response.as_ref().expect("persisted ECS response");
        let failed = placement_failed(response);
        if !sync {
            if callbacks::is_callback(&self.resource) && !self.resource.contains(":aws-sdk:") && failed {
                return self.finish(store, Err(Error::new(
                    "AmazonECS.Unknown", response["failures"].to_string(),
                )));
            }
            return self.finish(store, Ok(members(response, true)));
        }
        // RunTask permits a failures-only response. There is no task to poll or cancel.
        let admitted = response["tasks"].as_array().map(Vec::as_slice).unwrap_or_default();
        // A replay for an already stopped task omits clusterArn. DescribeTasks
        // still needs the original non-default cluster to recover exit codes.
        let cluster = |task: &Value| task["clusterArn"].as_str()
            .or_else(|| self.request["cluster"].as_str()).unwrap_or("default").to_owned();
        let cancelled = !self.live(&*store.lock()?)?;
        if failed || cancelled {
            for task in admitted {
                // Only ARNs returned by this attempt are eligible for cancellation.
                if let Err(error) = call!(
                    "StopTask",
                    &json!({"cluster":cluster(task),"task":task["taskArn"],"reason":"Step Functions task cancelled"})
                ) {
                    // Cancellation is best effort. Retry ambiguous transport failures,
                    // but a permanent rejection must not strand the execution.
                    if !matches!(error.code.as_str(), "ClusterNotFoundException" | "InvalidParameterException" | "AccessDeniedException") {
                        return Err(error);
                    }
                    tracing::warn!(%error, task=%task["taskArn"], "ECS rejected workflow cancellation");
                }
            }
            return self.finish(
                store,
                Err(Error::new(
                    "AmazonECS.Unknown",
                    response["failures"].to_string(),
                )),
            );
        }
        let Some(task) = admitted.first() else {
            return self.finish(
                store,
                Err(Error::new("AmazonECS.Unknown", "ECS did not admit a task")),
            );
        };
        let current = call!(
            "DescribeTasks",
            &json!({"cluster":cluster(task),"tasks":[task["taskArn"]]})
        )?;
        // ECS describes are eventually consistent; absence is not completion.
        let Some(task) = current["tasks"].as_array().and_then(|v| v.first()) else {
            return Ok(());
        };
        if task["lastStatus"] != "STOPPED" {
            return Ok(());
        }
        // The .sync IAM contract needs DescribeTasks, not DescribeTaskDefinition.
        // Completion must still work after the task definition has been deleted.
        let failed = task["stopCode"] == "TaskFailedToStart"
            || task["stopCode"] == "UserInitiated"
            || task["containers"].as_array().is_none_or(|containers| {
                containers.is_empty()
                    || containers
                        .iter()
                        .any(|container| container["exitCode"].as_i64() != Some(0))
            });
        let output = members(task, true);
        if failed {
            self.finish(
                store,
                Err(Error::new("States.TaskFailed", output.to_string())),
            )
        } else {
            self.finish(store, Ok(output))
        }
    }
}
