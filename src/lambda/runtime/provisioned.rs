use super::*;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::OwnedMutexGuard;

pub(super) struct Slot {
    pub running: Arc<Mutex<Option<Running>>>,
    pub initialized: AtomicBool,
}
pub(super) struct Pool {
    ctx: Context,
    name: String,
    version: String,
    slots: Vec<Arc<Slot>>,
    failure: StdMutex<Option<String>>,
}
impl Runtimes {
    pub(super) async fn select_provisioned(
        &self,
        ctx: &Context,
        config: &Value,
    ) -> Result<Option<(OwnedMutexGuard<Option<Running>>, Arc<Slot>)>, Error> {
        let arn = required(config, "FunctionArn")?;
        let Some(qualifier) = arn
            .split(":function:")
            .nth(1)
            .and_then(|v| v.split(':').nth(1))
        else {
            return Ok(None);
        };
        let row = {
            self.store.lock()?.query_row("SELECT generation,version FROM lambda_provisioned_concurrency WHERE account=?1 AND region=?2 AND name=?3 AND qualifier=?4",params![ctx.account,ctx.region,required(config,"FunctionName")?,qualifier],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?))).optional()?
        };
        let Some((generation, version)) = row else {
            return Ok(None);
        };
        if config["Version"] != version {
            return Ok(None);
        }
        let Some(pool) = self.provisioned.lock().await.get(&generation).cloned() else {
            return Ok(None);
        };
        if pool.failure.lock().expect("provisioned failure").is_some() {
            return Ok(None);
        }
        for slot in &pool.slots {
            if slot.initialized.load(Ordering::Acquire)
                && let Ok(guard) = slot.running.clone().try_lock_owned()
                && guard.as_ref().is_some_and(|runtime| {
                    runtime.revision == config["RevisionId"].as_str().expect("revision")
                })
            {
                return Ok(Some((guard, slot.clone())));
            }
        }
        Ok(None)
    }
    pub(in crate::lambda) async fn provisioned_failed(&self, generation: &str) -> bool {
        self.provisioned
            .lock()
            .await
            .get(generation)
            .is_some_and(|pool| pool.failure.lock().expect("provisioned failure").is_some())
    }
    pub(in crate::lambda) async fn provisioned_status(
        &self,
        generation: &str,
        document: &mut Value,
    ) {
        let pool = self.provisioned.lock().await.get(generation).cloned();
        let mut allocated = 0;
        let mut available = 0;
        let mut failure = None;
        if let Some(pool) = pool {
            failure = pool.failure.lock().expect("provisioned failure").clone();
            for slot in &pool.slots {
                if slot.initialized.load(Ordering::Acquire) {
                    allocated += 1;
                    if let Ok(guard) = slot.running.try_lock()
                        && guard.is_some()
                    {
                        available += 1;
                    }
                }
            }
        }
        document["AllocatedProvisionedConcurrentExecutions"] = json!(allocated);
        document["AvailableProvisionedConcurrentExecutions"] = json!(available);
        document
            .as_object_mut()
            .expect("configuration")
            .remove("StatusReason");
        document["Status"] = json!(if failure.is_some() {
            "FAILED"
        } else if document["RequestedProvisionedConcurrentExecutions"] == allocated {
            "READY"
        } else {
            "IN_PROGRESS"
        });
        if let Some(reason) = failure {
            document["StatusReason"] = json!(reason);
        }
    }
    pub async fn reconcile_provisioned(self: &Arc<Self>, endpoint: &str) -> Result<(), Error> {
        if *self.stopping.borrow() {
            return Ok(());
        }
        let rows = {
            let db = self.store.lock()?;
            let mut query=db.prepare("SELECT account,region,name,version,generation,json_extract(document,'$.RequestedProvisionedConcurrentExecutions') FROM lambda_provisioned_concurrency")?;
            query
                .query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, String>(4)?,
                        r.get::<_, u32>(5)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?
        };
        let old = self
            .provisioned
            .lock()
            .await
            .iter()
            .filter(|(generation, _)| !rows.iter().any(|row| &row.4 == *generation))
            .map(|(generation, pool)| (generation.clone(), pool.clone()))
            .collect::<Vec<_>>();
        for (generation, pool) in old {
            let mut busy = false;
            for slot in &pool.slots {
                if let Ok(mut guard) = slot.running.try_lock() {
                    slot.initialized.store(false, Ordering::Release);
                    if let Some(runtime) = guard.take() {
                        self.stop(runtime).await;
                    }
                } else {
                    busy = true;
                }
            }
            if !busy {
                self.provisioned.lock().await.remove(&generation);
            }
        }
        let mut warming = tokio::task::JoinSet::new();
        for (account, region, name, version, generation, count) in rows {
            let pool = self
                .provisioned
                .lock()
                .await
                .entry(generation.clone())
                .or_insert_with(|| {
                    Arc::new(Pool {
                        ctx: Context {
                            account,
                            region,
                            endpoint: endpoint.into(),
                            identity: None,
                            access_key: String::new(),
                        },
                        name,
                        version,
                        slots: (0..count)
                            .map(|_| {
                                Arc::new(Slot {
                                    running: Arc::new(Mutex::new(None)),
                                    initialized: AtomicBool::new(false),
                                })
                            })
                            .collect(),
                        failure: StdMutex::new(None),
                    })
                })
                .clone();
            if warming.len() >= 8 {
                warming.join_next().await;
            }
            let runtimes = self.clone();
            warming.spawn(async move {
                if let Err(error)=runtimes.warm_pool(&pool,&generation).await {
                    let reason=error.message.chars().take(1024).collect::<String>();
                    *pool.failure.lock().expect("provisioned failure")=Some(reason.clone());
                    if let Ok(db)=runtimes.store.lock()
                        && let Err(error)=db.execute("UPDATE lambda_provisioned_concurrency SET document=json_set(document,'$.Status','FAILED','$.StatusReason',?2) WHERE generation=?1",params![generation,reason]) {tracing::warn!(%error,"Unable to persist provisioned-concurrency failure");}
                }
            });
        }
        while let Some(result) = warming.join_next().await {
            if let Err(error) = result {
                tracing::error!(%error,"Lambda prewarming task failed");
            }
        }
        Ok(())
    }
    async fn warm_pool(&self, pool: &Pool, generation: &str) -> Result<(), Error> {
        if pool.failure.lock().expect("provisioned failure").is_some() {
            return Ok(());
        }
        self.recover_native().await?;
        let mut deployment = None;
        for slot in &pool.slots {
            let current: bool = self.store.lock()?.query_row(
                "SELECT EXISTS(SELECT 1 FROM lambda_provisioned_concurrency WHERE generation=?1)",
                [generation],
                |r| r.get(0),
            )?;
            if !current {
                return Ok(());
            }
            let Ok(mut guard) = slot.running.try_lock() else {
                continue;
            };
            if let Some(runtime) = guard.as_ref()
                && runtime.credentials.as_ref().is_none_or(|c|c.expires>chrono::Utc::now().timestamp()+960)
                && self
                    .running_state(runtime)
                    .await
                    .is_ok_and(|v| v["Running"] == true)
            {
                continue;
            }
            slot.initialized.store(false, Ordering::Release);
            if let Some(runtime) = guard.take() {
                self.stop(runtime).await;
            }
            if deployment.is_none() {
                deployment = Some(load(
                    &*self.store.lock()?,
                    &pool.ctx,
                    &pool.name,
                    &pool.version,
                    false,
                )?);
            }
            let (config, code, _) = deployment.as_ref().expect("deployment");
            if self.docker_zip || (config["PackageType"] == "Image" && self.image_vm.is_none()) {
                self.recover().await?;
            }
            let runtime = self.start(&pool.ctx, config, code, true).await?;
            let failure = runtime
                .state
                .failure
                .lock()
                .expect("runtime failure")
                .clone();
            if let Some(failure) = failure {
                let value: Value = serde_json::from_slice(&failure.body).unwrap_or(Value::Null);
                let message = value["errorMessage"]
                    .as_str()
                    .unwrap_or("Lambda initialization failed")
                    .to_owned();
                self.stop(runtime).await;
                return Err(Error::internal(message));
            }
            *guard = Some(runtime);
            slot.initialized.store(true, Ordering::Release);
        }
        Ok(())
    }
    pub(super) async fn invalidate_provisioned(
        &self,
        ctx: &Context,
        name: &str,
        version: Option<&str>,
    ) {
        let pools = self
            .provisioned
            .lock()
            .await
            .values()
            .filter(|pool| {
                pool.ctx.account == ctx.account
                    && pool.ctx.region == ctx.region
                    && pool.name == name
                    && version.is_none_or(|v| pool.version == v)
            })
            .cloned()
            .collect::<Vec<_>>();
        for pool in pools {
            for slot in &pool.slots {
                if let Ok(mut running) = slot.running.try_lock() {
                    slot.initialized.store(false, Ordering::Release);
                    if let Some(runtime) = running.take() {
                        self.stop(runtime).await;
                    }
                }
            }
        }
    }
    pub(super) async fn stop_provisioned(&self) {
        let pools = std::mem::take(&mut *self.provisioned.lock().await);
        for pool in pools.into_values() {
            for slot in &pool.slots {
                slot.initialized.store(false, Ordering::Release);
                if let Some(runtime) = slot.running.lock().await.take() {
                    self.stop(runtime).await;
                }
            }
        }
    }
}
