use super::*;
use crate::lambda::{Runtimes, ServiceInvocation};
use std::sync::Arc;
use tokio::task::{Id, JoinSet};

#[derive(Default)]
pub(super) struct Jobs {
    queued: Vec<(String, ServiceInvocation)>,
    running: BTreeMap<Id, String>,
    tasks: JoinSet<Result<(), Error>>,
    finished: BTreeMap<String, Result<(), Error>>,
}

impl Jobs {
    pub(super) fn poll(&mut self) {
        // A failed database commit leaves the launch batch unsubmitted.
        self.queued.clear();
        while let Some(joined) = self.tasks.try_join_next_with_id() {
            let (id, result) = match joined {
                Ok(pair) => pair,
                Err(error) => (error.id(), Err(Error::internal(error.to_string()))),
            };
            if let Some(request) = self.running.remove(&id) {
                self.finished.insert(request, result);
            }
        }
    }

    pub(super) fn submit(&mut self, runtimes: &Arc<Runtimes>) {
        self.finished.clear();
        for (request, invocation) in self.queued.drain(..) {
            let runtimes = runtimes.clone();
            let id = request.clone();
            let handle = self
                .tasks
                .spawn(async move { invocation.invoke(&runtimes, &id).await.map(|_| ()) });
            self.running.insert(handle.id(), request);
        }
    }

    pub(super) fn advance(
        &mut self,
        db: &Connection,
        ctx: &Context,
        arn: &str,
        call: &mut Value,
    ) -> Result<&'static str, Error> {
        if let Some(request) = call["ExecutionId"].as_str() {
            return match self.finished.get(request) {
                Some(Ok(())) => Ok("SUCCESS"),
                Some(Err(e)) => Err(Error::new(&e.code, &e.message)),
                None if self.running.values().any(|id| id == request) => Ok("IN_PROGRESS"),
                None => Err(Error::new(
                    "InvocationInterrupted",
                    "Lambda outcome unknown after restart",
                )),
            };
        }
        // Each prepared invocation holds a deployment package until dispatch.
        if self.queued.len() + self.running.len() >= 16 {
            return Ok("PENDING");
        }
        let parameters: Value = serde_json::from_str(required(call, "Parameters")?)?;
        let invocation = prepare(db, ctx, arn, &parameters["Lambda"])?;
        let request = uuid::Uuid::new_v4().to_string();
        call["ExecutionId"] = json!(request);
        self.queued.push((request, invocation));
        Ok("IN_PROGRESS")
    }
}

fn prepare(
    db: &Connection,
    ctx: &Context,
    arn: &str,
    parameters: &Value,
) -> Result<ServiceInvocation, Error> {
    let mut input = json!({"FunctionName": arn});
    for key in ["Qualifier", "ClientContext"] {
        if let Some(value) = parameters.get(key) {
            input[key] = value.clone();
        }
    }
    if let Some(payload) = parameters.get("Payload") {
        let payload = payload
            .as_str()
            .ok_or_else(|| invalid("Invalid Lambda Payload"))?;
        let payload = STANDARD
            .decode(payload)
            .map_err(|_| invalid("Invalid Lambda Payload"))?;
        if !payload.is_empty() {
            input["Payload"] = serde_json::from_slice(&payload).map_err(|_| {
                Error::new(
                    "InvalidRequestContentException",
                    "Invocation payload must be JSON",
                )
            })?;
        }
    }
    ServiceInvocation::prepare(db, ctx, &input, None)
}
