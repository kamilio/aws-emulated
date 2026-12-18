use super::*;
#[cfg(feature = "discovery")]
use crate::discovery::Discovery;

#[cfg(feature = "discovery")]

pub(in crate::lambda::mappings) async fn observation(
    store: &Store,
    ctx: &Context,
    method: &Method,
    id: Option<&str>,
    input: &Value,
    services: Option<&Discovery>,
) -> Result<Option<Observation>, Error> {
    if !matches!(method.as_str(), "POST" | "PUT") {
        return Ok(None);
    }
    let (arn, revision, remote) = {
        let db = store.lock()?;
        if let Some(id) = id {
            let previous = super::super::get(&db, ctx, id)?;
            let arn = required(&previous, "EventSourceArn")?.to_owned();
            if !arn.contains(":sqs:") {
                return Ok(None);
            }
            let revision = db.query_row(
                "SELECT revision FROM lambda_mappings WHERE id=?1",
                [id],
                |r| r.get(0),
            )?;
            (arn, Some(revision), remote(&db, id)?)
        } else {
            let arn = input["EventSourceArn"]
                .as_str()
                .unwrap_or_default()
                .to_owned();
            if !arn.contains(":sqs:") {
                return Ok(None);
            }
            let local: bool = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='queues')",
                [],
                |r| r.get(0),
            )?;
            (arn, None, !local && services.is_some())
        }
    };
    let mut source = call(
        store,
        ctx,
        remote,
        "GetLambdaSource",
        &json!({"SourceARN":arn}),
        services,
    )
    .await?;
    source["Remote"] = json!(remote);
    if source["SourceARN"] != arn || !source["Attributes"].is_object() {
        return Err(invalid("Invalid SQS source observation"));
    }
    Ok(Some(Observation {
        document: source,
        revision,
    }))
}

pub(super) async fn call(
    store: &Store,
    ctx: &Context,
    remote: bool,
    action: &str,
    input: &Value,
    #[cfg(feature = "discovery")] services: Option<&Discovery>,
) -> Result<Value, Error> {
    let mut input = input.clone();
    if let Some(principal) = principal(ctx) {
        input["ExecutionPrincipal"] = principal;
    }
    let service = Context {
        identity: None,
        access_key: String::new(),
        ..ctx.clone()
    };
    if remote {
        #[cfg(feature = "discovery")]
        return services
            .ok_or_else(|| {
                Error::new(
                    "ServiceUnavailableException",
                    "Independent SQS source requires discovery",
                )
            })?
            .json(&service, "sqs", &format!("AwsEmulatedSqs.{action}"), &input)
            .await;
        #[cfg(not(feature = "discovery"))]
        return Err(Error::unsupported(
            "Independent SQS source requires discovery",
        ));
    }
    #[cfg(all(feature = "sqs", feature = "discovery"))]
    return crate::sqs::lambda::handle_discovered(store, &service, action, &input, services).await;
    #[cfg(all(feature = "sqs", not(feature = "discovery")))]
    return crate::sqs::lambda::handle(store, &service, action, &input);
    #[cfg(not(feature = "sqs"))]
    {
        let _ = store;
        Err(Error::unsupported(
            "Locally bound SQS source requires the SQS module",
        ))
    }
}

// Persist only receipt metadata; the queue remains the owner of encrypted bodies.
fn save(store: &Store, job: &Mapping, discarded: &[Value], polled: Option<usize>, claimed: bool) -> Result<bool, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    if !current(&tx, job)? {
        stale(&tx, job)?;
        enqueue(
            &tx,
            &job.ctx,
            &job.id,
            job.queue_remote,
            &job.document,
            discarded,
            &ids(discarded),
            Some(0),
        )?;
        tx.commit()?;
        return Ok(false);
    }
    enqueue(
        &tx,
        &job.ctx,
        &job.id,
        job.queue_remote,
        &job.document,
        discarded,
        &HashSet::new(),
        None,
    )?;
    if let Some(count) = polled.filter(|_| event_counts(&job.document)) {
        metric(&tx, &job.ctx, &job.id, "PolledEventCount", count)?;
        if count > 0 && job.document.get("FilterCriteria").is_some() {
            metric(&tx, &job.ctx, &job.id, "FilteredOutEventCount", discarded.len())?;
        }
    }
    let pending = job
        .pending
        .iter()
        .map(|m| {
            let mut m = m.clone();
            m.as_object_mut().expect("message").remove("Body");
            m
        })
        .collect::<Vec<_>>();
    tx.execute(
        "INSERT INTO lambda_sqs_sources(mapping,remote,principal) VALUES(?1,?2,?3) ON CONFLICT(mapping) DO UPDATE SET principal=excluded.principal",
        params![job.id,job.queue_remote,principal(&job.ctx).map(|v| v.to_string())],
    )?;
    tx.execute("UPDATE lambda_mappings SET pending=?1,window_started=?2,claimed=?3,next_poll=?4 WHERE id=?5",params![serde_json::to_string(&pending)?,job.window_started,claimed,now()+0.2,job.id])?;
    tx.commit()?;
    Ok(true)
}

pub(in crate::lambda::mappings) async fn run(
    job: &mut Mapping,
    store: &Store,
    runtimes: &Runtimes,
) -> Result<(), Error> {
    #[cfg(feature = "discovery")]
    let services = runtimes.services.as_ref();
    let function = {
        let db = store.lock()?;
        let version = aliases::version(&db, &job.ctx, &job.name, &job.version, true)?;
        let raw: String = db.query_row("SELECT configuration FROM lambda_functions WHERE account=?1 AND region=?2 AND name=?3 AND version=?4",params![job.ctx.account,job.ctx.region,job.name,version],|r|r.get(0)).optional()?.ok_or_else(||not_found("Function not found"))?;
        serde_json::from_str::<Value>(&raw)?
    };
    let access = runtimes.poller_access(&job.ctx, &function, "sqs").await?;
    job.ctx = access.ctx.clone();
    let source = required(&job.document, "EventSourceArn")?.to_owned();
    let timeout = aliases::timeout(&*store.lock()?, &job.ctx, &job.name, &job.version)?;
    let batch = job.document["BatchSize"].as_u64().expect("batch size") as usize;
    let window = job.document["MaximumBatchingWindowInSeconds"]
        .as_f64()
        .expect("window");
    let patterns = filters::parse(&job.document)?;
    if !job.pending.is_empty() {
        let result = call(
            store,
            &job.ctx,
            job.queue_remote,
            "ReadLambdaMessages",
            &json!({"SourceARN":source,"Messages":job.pending}),
            #[cfg(feature = "discovery")]
            services,
        )
        .await?;
        job.pending = result["Messages"]
            .as_array()
            .cloned()
            .ok_or_else(|| Error::internal("Invalid SQS receipt response"))?;
    }
    if job.pending.is_empty() {
        job.window_started = None;
    }
    if !save(store, job, &[], None, true)? {
        return Ok(());
    }
    let mut full = false;
    while job.pending.len() < batch && !full {
        if window > 0.0
            && !job.pending.is_empty()
            && job.window_started.is_some_and(|t| now() - t >= window)
        {
            break;
        }
        let size = 14
            + job
                .pending
                .iter()
                .map(|m| {
                    serde_json::to_vec(&record(m, &source, &job.ctx.region))
                        .expect("record JSON")
                        .len()
                        + 1
                })
                .sum::<usize>();
        let result=call(store,&job.ctx,job.queue_remote,"ReceiveLambdaMessages",&json!({"SourceARN":source,"Bytes":(6*1024*1024usize).saturating_sub(size),"MaxNumberOfMessages":(batch-job.pending.len()).min(10),"VisibilityTimeout":timeout+window as i64+30}),#[cfg(feature = "discovery")] services).await?;
        full = result["Full"] == true;
        let messages = result["Messages"].as_array().cloned().unwrap_or_default();
        let polled = messages.len();
        let mut discarded = Vec::new();
        for message in messages {
            if filters::sqs(&patterns, record(&message, &source, &job.ctx.region)) {
                job.pending.push(message);
            } else {
                discarded.push(message);
            }
        }
        if !discarded.is_empty() {
            full = false;
        }
        if !job.pending.is_empty() && job.window_started.is_none() {
            job.window_started = Some(now());
        }
        if !save(store, job, &discarded, Some(polled), true)? {
            return Ok(());
        }
        if polled == 0 {
            break;
        }
    }
    let ready = !job.pending.is_empty()
        && (full
            || job.pending.len() >= batch
            || window == 0.0
            || job.window_started.is_some_and(|t| now() - t >= window));
    if !save(store, job, &[], None, ready)? || !ready {
        return Ok(());
    }
    let (function, code, _) = {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        if !current(&tx, job)? {
            stale(&tx, job)?;
            tx.commit()?;
            return Ok(());
        }
        runtime::credentials::current(&tx, &job.ctx, &function)?;
        let mut function = load(
            &tx,
            &job.ctx,
            &job.name,
            required(&function, "Version")?,
            false,
        )?;
        function.0["FunctionArn"] = job.document["FunctionArn"].clone();
        tx.commit()?;
        function
    };
    let timeout = function["Timeout"].as_u64().expect("timeout");
    let payload = serde_json::to_vec(
        &json!({"Records":job.pending.iter().map(|m|record(m,&source,&job.ctx.region)).collect::<Vec<_>>()}),
    )?;
    let request = uuid::Uuid::new_v4().to_string();
    let invocation = runtimes.invoke(
        &job.ctx,
        &function,
        &code,
        payload.into(),
        None,
        false,
        &request,
        None,
        || {
            if event_counts(&job.document) {
                metric(&*store.lock()?, &job.ctx, &job.id, "InvokedEventCount", job.pending.len())?;
            }
            Ok(())
        },
    );
    tokio::pin!(invocation);
    let output = loop {
        tokio::select! {
            output=&mut invocation=>match output {
                Ok(output) => break output,
                Err(error) => {
                    if event_counts(&job.document) {
                        metric(&*store.lock()?, &job.ctx, &job.id, "FailedInvokeEventCount", job.pending.len())?;
                    }
                    return Err(error);
                }
            },
            _=tokio::time::sleep(Duration::from_secs(5))=>{
                let receipts=job.pending.iter().map(|m|json!({"MessageId":m["MessageId"],"ReceiptHandle":m["ReceiptHandle"]})).collect::<Vec<_>>();
                if let Err(error)=call(store,&job.ctx,job.queue_remote,"SettleLambdaMessages",&json!({"SourceARN":source,"Messages":receipts,"Retained":ids(&job.pending),"VisibilityTimeout":timeout+30}),#[cfg(feature = "discovery")] services).await {
                    // A queue outage must not discard the result of an invocation already running.
                    tracing::debug!(%error,"Independent SQS visibility heartbeat will retry");
                }
            }
        }
    };
    let failed = if output.failed {
        ids(&job.pending)
    } else if job.document["FunctionResponseTypes"]
        .as_array()
        .expect("response types")
        .is_empty()
    {
        HashSet::new()
    } else {
        partial_failures(&job.pending, &output.body)
    };
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    if event_counts(&job.document) && !failed.is_empty() {
        metric(&tx, &job.ctx, &job.id, "FailedInvokeEventCount", failed.len())?;
    }
    enqueue(
        &tx,
        &job.ctx,
        &job.id,
        job.queue_remote,
        &job.document,
        &job.pending,
        &failed,
        None,
    )?;
    if current(&tx, job)? {
        tx.execute("UPDATE lambda_mappings SET claimed=0,pending='[]',window_started=NULL,next_poll=?1,document=json_set(document,'$.LastProcessingResult',?2) WHERE id=?3",params![now()+0.1,if failed.is_empty(){"OK"}else{"PROBLEM: Function call failed"},job.id])?;
    } else {
        tx.execute(
            "UPDATE lambda_mappings SET claimed=0 WHERE id=?1",
            [&job.id],
        )?;
    }
    tx.commit()?;
    Ok(())
}
