use super::*;
use crate::discovery::Discovery;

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
    if !remote {
        return Ok(None);
    }
    let prefix = format!(
        "arn:{}:sqs:{}:{}:",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    if arn
        .strip_prefix(&prefix)
        .is_none_or(|v| v.is_empty() || v.contains(':'))
    {
        return Err(invalid(
            "SQS source must belong to the function account and region",
        ));
    }
    let source = call(services, ctx, "GetLambdaSource", &json!({"SourceARN":arn})).await?;
    if source["SourceARN"] != arn || !source["Attributes"].is_object() {
        return Err(invalid("Invalid SQS source observation"));
    }
    Ok(Some(Observation {
        document: source,
        revision,
    }))
}

async fn call(
    services: Option<&Discovery>,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    services
        .ok_or_else(|| {
            Error::new(
                "ServiceUnavailableException",
                "Independent SQS source requires discovery",
            )
        })?
        .json(ctx, "sqs", &format!("AwsEmulatedSqs.{action}"), input)
        .await
}

// Persist only receipt metadata; the queue remains the owner of encrypted bodies.
fn save(store: &Store, job: &Mapping, discarded: &[Value], claimed: bool) -> Result<bool, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    if !current(&tx, job)? {
        stale(&tx, job)?;
        enqueue(
            &tx,
            &job.ctx,
            &job.id,
            required(&job.document, "EventSourceArn")?,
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
        required(&job.document, "EventSourceArn")?,
        discarded,
        &HashSet::new(),
        None,
    )?;
    let pending = job
        .pending
        .iter()
        .map(|m| {
            let mut m = m.clone();
            m.as_object_mut().expect("message").remove("Body");
            m
        })
        .collect::<Vec<_>>();
    tx.execute("UPDATE lambda_mappings SET pending=?1,window_started=?2,claimed=?3,next_poll=?4 WHERE id=?5",params![serde_json::to_string(&pending)?,job.window_started,claimed,now()+0.2,job.id])?;
    tx.commit()?;
    Ok(true)
}

pub(in crate::lambda::mappings) async fn run(
    job: &mut Mapping,
    store: &Store,
    runtimes: &Runtimes,
) -> Result<(), Error> {
    let services = runtimes.services.as_ref();
    let source = required(&job.document, "EventSourceArn")?.to_owned();
    let timeout = aliases::timeout(&*store.lock()?, &job.ctx, &job.name, &job.version)?;
    let batch = job.document["BatchSize"].as_u64().expect("batch size") as usize;
    let window = job.document["MaximumBatchingWindowInSeconds"]
        .as_f64()
        .expect("window");
    let patterns = filters::parse(&job.document)?;
    if !job.pending.is_empty() {
        let result = call(
            services,
            &job.ctx,
            "ReadLambdaMessages",
            &json!({"SourceARN":source,"Messages":job.pending}),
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
    if !save(store, job, &[], true)? {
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
        let result=call(services,&job.ctx,"ReceiveLambdaMessages",&json!({"SourceARN":source,"Bytes":(6*1024*1024usize).saturating_sub(size),"MaxNumberOfMessages":(batch-job.pending.len()).min(10),"VisibilityTimeout":timeout+window as i64+30})).await?;
        full = result["Full"] == true;
        let messages = result["Messages"].as_array().cloned().unwrap_or_default();
        let empty = messages.is_empty();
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
        if !save(store, job, &discarded, true)? {
            return Ok(());
        }
        if empty {
            break;
        }
    }
    let ready = !job.pending.is_empty()
        && (full
            || job.pending.len() >= batch
            || window == 0.0
            || job.window_started.is_some_and(|t| now() - t >= window));
    if !save(store, job, &[], ready)? || !ready {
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
        let function = load(&tx, &job.ctx, &job.name, &job.version, true)?;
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
        || Ok(()),
    );
    tokio::pin!(invocation);
    let output = loop {
        tokio::select! {
            output=&mut invocation=>break output?,
            _=tokio::time::sleep(Duration::from_secs(5))=>{
                let receipts=job.pending.iter().map(|m|json!({"MessageId":m["MessageId"],"ReceiptHandle":m["ReceiptHandle"]})).collect::<Vec<_>>();
                if let Err(error)=call(services,&job.ctx,"SettleLambdaMessages",&json!({"SourceARN":source,"Messages":receipts,"Retained":ids(&job.pending),"VisibilityTimeout":timeout+30})).await {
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
    enqueue(&tx, &job.ctx, &job.id, &source, &job.pending, &failed, None)?;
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
