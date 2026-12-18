use super::*;

#[cfg(feature = "discovery")]
mod rdsdata;

pub(super) enum Poll {
    Pending(f64),
    Finished(Result<Value, Error>),
}
pub(super) fn input(db: &Connection, id: &str) -> Result<Value, Error> {
    let raw: String = db.query_row(
        "SELECT input FROM stepfunctions_tasks WHERE id=?1",
        [id],
        |r| r.get(0),
    )?;
    Ok(serde_json::from_str(&raw)?)
}
pub(super) fn schedule(
    db: &Connection,
    execution: &str,
    resource: &str,
    input: &Value,
    deadline: f64,
) -> Result<String, Error> {
    let id = uuid::Uuid::new_v4().to_string();
    db.execute("INSERT INTO stepfunctions_tasks(id,execution,resource,input,deadline,scheduled_at) VALUES(?1,?2,?3,?4,?5,?6)",params![id,execution,resource,input.to_string(),deadline,now()])?;
    Ok(id)
}
pub(super) fn ready(db: &Connection, id: &str, clock: f64, available: f64) -> Result<bool, Error> {
    // Submission can introduce a heartbeat deadline earlier than a branch's saved wake-up time.
    Ok(db.query_row("SELECT (t.outcome IS NOT NULL AND (c.task IS NULL OR c.submitted IS NOT NULL)) OR t.deadline<=?2 OR MIN(t.deadline,COALESCE(CASE WHEN c.submitted IS NOT NULL THEN c.heartbeat END,t.deadline))<?3 OR (t.child IS NOT NULL AND COALESCE(e.status,'MISSING')<>'RUNNING') FROM stepfunctions_tasks t LEFT JOIN stepfunctions_executions e ON e.arn=t.child LEFT JOIN stepfunctions_callbacks c ON c.task=t.id WHERE t.id=?1",params![id,clock,available],|row|row.get(0))?)
}

pub(super) fn cancel(db: &Connection, id: &str) -> Result<(), Error> {
    let row: Option<(String, Option<String>)> = db
        .query_row(
            "SELECT execution,child FROM stepfunctions_tasks WHERE id=?1",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    if let Some((parent, Some(child))) = row {
        executions::stop_child(db, &child, &parent)?;
    }
    db.execute("DELETE FROM stepfunctions_tasks WHERE id=?1", [id])?;
    Ok(())
}
pub(super) fn poll(db: &Connection, id: &str, clock: f64, runtime: &mut Value) -> Result<Poll, Error> {
    let (deadline, outcome, completed, resource, parent, child): (f64, Option<String>, Option<f64>,String,String,Option<String>) = db.query_row(
        "SELECT deadline,outcome,completed,resource,execution,child FROM stepfunctions_tasks WHERE id=?1",
        [id],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?)),
    )?;
    let (deadline, heartbeat) = callbacks::deadline(db, id, deadline)?;
    let pending = callbacks::pending(db, id)?;
    if pending && clock < deadline {
        return Ok(Poll::Pending(deadline));
    }
    let outcome = outcome.filter(|_| !pending);
    let result = if let Some(child) = child {
        match nested::poll(
            db,
            &parent,
            &resource,
            &input(db, id)?,
            &child,
            deadline,
            clock,
        )? {
            Poll::Pending(deadline) => return Ok(Poll::Pending(deadline)),
            Poll::Finished(result) => result,
        }
    } else if let Some(outcome) = outcome.filter(|_| completed.is_some_and(|v| v <= deadline)) {
        let outcome: Value = serde_json::from_str(&outcome)?;
        if let Some(error) = outcome.get("error") {
            Err(Error::new(
                error["code"].as_str().expect("error code"),
                error["message"].as_str().expect("error message"),
            ))
        } else {
            Ok(outcome["result"].clone())
        }
    } else if clock >= deadline {
        Err(Error::new(
            if heartbeat {
                "States.HeartbeatTimeout"
            } else {
                "States.Timeout"
            },
            "Task exceeded its timeout",
        ))
    } else {
        return Ok(Poll::Pending(deadline));
    };
    let (scheduled, started): (Option<f64>, Option<f64>) = db.query_row(
        "DELETE FROM stepfunctions_tasks WHERE id=?1 RETURNING scheduled_at,started_at",
        [id], |r| Ok((r.get(0)?,r.get(1)?)),
    )?;
    if let (Some(scheduled), Some(started)) = (scheduled, started) {
        runtime["taskScheduledAt"] = json!(scheduled);
        runtime["taskStartedAt"] = json!(started);
    }
    Ok(Poll::Finished(result))
}
#[cfg(any(feature = "lambda", feature = "discovery"))]
pub fn recover_tasks(store: &Store) -> Result<(), Error> {
    store.lock()?.execute(
        "UPDATE stepfunctions_tasks SET claimed=0 WHERE outcome IS NULL OR id IN (SELECT task FROM stepfunctions_callbacks WHERE submitted IS NULL)",
        [],
    )?;
    Ok(())
}
/// A claimed external task. Its result is saved before the workflow consumes it.
#[cfg(any(feature = "lambda", feature = "discovery"))]
pub struct Task {
    id: String,
    execution: String,
    ctx: Context,
    resource: String,
    input: Value,
    #[cfg(feature = "lambda")]
    version: Option<String>,
}
#[cfg(any(feature = "lambda", feature = "discovery"))]
pub fn claim_task(store: &Store, endpoint: &str) -> Result<Option<Task>, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let row=tx.query_row("SELECT t.id,t.execution,e.account,e.region,t.resource,t.input,t.version FROM stepfunctions_tasks t JOIN stepfunctions_executions e ON e.arn=t.execution LEFT JOIN stepfunctions_callbacks c ON c.task=t.id WHERE t.child IS NULL AND ((?2 AND (t.resource LIKE 'arn:%:lambda:%:function:%' OR t.resource LIKE 'arn:%:states:::lambda:invoke%' OR t.resource LIKE 'arn:%:states:::aws-sdk:lambda:invoke')) OR (?3 AND t.resource LIKE 'arn:%:states:::aws-sdk:rdsdata:%')) AND (c.task IS NULL AND t.outcome IS NULL OR c.task IS NOT NULL AND c.submitted IS NULL) AND t.claimed=0 AND t.deadline>?1 AND e.status='RUNNING' ORDER BY t.rowid LIMIT 1",params![now(), cfg!(feature = "lambda"), cfg!(feature = "discovery")],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,String>(3)?,r.get::<_,String>(4)?,r.get::<_,String>(5)?,r.get::<_,Option<String>>(6)?))).optional()?;
    let Some((id, execution, account, region, resource, input, _version)) = row else {
        return Ok(None);
    };
    let task = Task {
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
        input: serde_json::from_str(&input)?,
        #[cfg(feature = "lambda")]
        version: _version,
    };
    tx.execute(
        "UPDATE stepfunctions_tasks SET claimed=1 WHERE id=?1",
        [&task.id],
    )?;
    executions::task_history(
        &tx,
        &task.execution,
        &task.resource,
        "Started",
        json!({}),
        &task.ctx,
    )?;
    metrics::claimed(&tx, &task.ctx, &task.id, &task.resource)?;
    tx.commit()?;
    Ok(Some(task))
}
#[cfg(any(feature = "lambda", feature = "discovery"))]
impl Task {
    #[cfg(feature = "lambda")]
    pub async fn deliver(
        self,
        store: &Store,
        runtimes: &crate::lambda::Runtimes,
    ) -> Result<(), Error> {
        // Preparing and async acknowledgement happen under the same transaction as the
        // pinned version. The runtime itself must never run with the database lock held.
        let prepared = loop {
            let prepared: Result<_, Error> = (|| {
                let mut db = store.lock()?;
                let tx = db.transaction()?;
                let live:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM stepfunctions_tasks t JOIN stepfunctions_executions e ON e.arn=t.execution WHERE t.id=?1 AND t.deadline>?2 AND e.status='RUNNING')",params![self.id,now()],|r|r.get(0))?;
                if !live {
                    return Ok(None);
                }
                let parameters = if self.resource.split(':').nth(2) == Some("lambda") {
                    json!({"FunctionName":self.resource,"Payload":self.input})
                } else {
                    self.input.clone()
                };
                let invocation = crate::lambda::ServiceInvocation::prepare(
                    &tx,
                    &self.ctx,
                    &parameters,
                    self.version.as_deref(),
                )
                .map_err(|error| {
                    if error.status.is_server_error() {
                        error
                    } else {
                        Error::new(&format!("Lambda.{}", error.code), error.message)
                    }
                })?;
                tx.execute(
                    "UPDATE stepfunctions_tasks SET version=?2 WHERE id=?1",
                    params![self.id, invocation.version()],
                )?;
                if invocation.asynchronous {
                    let result = invocation.enqueue(&tx, &self.id)?;
                    self.save(&tx, &json!({"result":result}), now())?;
                    tx.commit()?;
                    return Ok(None);
                }
                tx.commit()?;
                Ok(Some(invocation))
            })();
            match prepared {
                Err(error) if error.status.is_server_error() => {
                    tracing::warn!(%error,task=%self.id,"Workflow task preparation will retry");
                    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                }
                prepared => break prepared,
            }
        };
        let result = match prepared {
            Ok(None) => return Ok(()),
            Ok(Some(invocation)) => invocation.invoke(runtimes, &self.id).await,
            Err(error) => Err(error),
        };
        let completed = now();
        let outcome = match result {
            Ok(result) => {
                json!({"result":if self.resource.split(':').nth(2)==Some("lambda"){result["Payload"].clone()}else{result}})
            }
            Err(error) => json!({"error":{"code":error.code,"message":error.message}}),
        };
        self.persist(store, &outcome, completed).await
    }
    async fn persist(&self, store: &Store, outcome: &Value, completed: f64) -> Result<(), Error> {
        // Keep a returned response in memory while a local SQLite write is unavailable;
        // never invoke again merely because recording that response failed.
        loop {
            let result = (|| {
                let mut db = store.lock()?;
                let tx = db.transaction()?;
                self.save(&tx, outcome, completed)?;
                tx.commit()?;
                Ok::<_, Error>(())
            })();
            match result {
                Ok(()) => return Ok(()),
                Err(error) => {
                    tracing::warn!(%error,task=%self.id,"Workflow task response persistence will retry");
                    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                }
            }
        }
    }
    fn save(&self, db: &Connection, outcome: &Value, completed: f64) -> Result<(), Error> {
        if callbacks::is_callback(&self.resource) {
            return callbacks::submitted(
                db,
                &self.ctx,
                &self.execution,
                &self.resource,
                &self.id,
                outcome,
                completed,
            );
        }
        let changed=db.execute("UPDATE stepfunctions_tasks SET outcome=?2,completed=?3 WHERE id=?1 AND outcome IS NULL",params![self.id,outcome.to_string(),completed])?;
        if changed > 0 {
            db.execute("UPDATE stepfunctions_executions SET available=?2 WHERE arn=?1 AND status='RUNNING'",params![self.execution,now()])?;
        }
        Ok(())
    }
}
