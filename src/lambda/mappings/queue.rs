use super::*;
#[cfg(any(feature = "sqs", feature = "discovery"))]
pub(super) mod delivery;

pub(super) fn remote(db: &Connection, id: &str) -> Result<bool, Error> {
    Ok(db.query_row(
        "SELECT COALESCE((SELECT remote FROM lambda_sqs_sources WHERE mapping=?1),0)",
        [id],
        |r| r.get(0),
    )?)
}

pub(super) fn attributes(
    db: &Connection,
    ctx: &Context,
    name: &str,
    observed: Option<&Value>,
) -> Result<Value, Error> {
    if let Some(source) = observed {
        return Ok(source["Attributes"].clone());
    }
    #[cfg(feature = "sqs")]
    {
        crate::sqs::lambda::source_attributes(db, ctx, name)
    }
    #[cfg(not(feature = "sqs"))]
    {
        let _ = (db, ctx, name);
        Err(Error::unsupported(
            "Locally bound SQS source requires the SQS module",
        ))
    }
}

fn event_counts(document: &Value) -> bool {
    document["MetricsConfig"]["Metrics"][0] == "EventCount"
}

fn metric(db: &Connection, ctx: &Context, id: &str, name: &str, count: usize) -> Result<(), Error> {
    crate::service_metrics::enqueue(db, ctx, &json!({
        "Namespace":"AWS/Lambda",
        "MetricData":[{"MetricName":name,"Timestamp":now(),"Value":count,"Unit":"Count",
            "Dimensions":[{"Name":"EventSourceMappingUUID","Value":id}]}]
    }))
}

pub(super) fn enqueue(
    db: &Connection,
    ctx: &Context,
    mapping: &str,
    remote: bool,
    document: &Value,
    messages: &[Value],
    retained: &HashSet<String>,
    visibility: Option<i64>,
) -> Result<(), Error> {
    if messages.is_empty() {
        return Ok(());
    }
    let source = required(document, "EventSourceArn")?;
    let id = uuid::Uuid::new_v4().to_string();
    let messages = messages
        .iter()
        .map(|m| json!({"MessageId":m["MessageId"],"ReceiptHandle":m["ReceiptHandle"]}))
        .collect::<Vec<_>>();
    let mut input =
        json!({"RequestId":id,"SourceARN":source,"Messages":messages,"Retained":retained});
    // Preserve opt-in across mapping updates and acknowledgement retries.
    if event_counts(document) && messages.len() > retained.len() {
        input["MetricMapping"] = json!(mapping);
    }
    if let Some(principal) = principal(ctx) {
        input["ExecutionPrincipal"] = principal;
    }
    if let Some(visibility) = visibility {
        input["VisibilityTimeout"] = json!(visibility);
    }
    db.execute("INSERT INTO lambda_sqs_settlements(id,mapping,account,region,input,remote) VALUES(?1,?2,?3,?4,?5,?6)",params![id,mapping,ctx.account,ctx.region,input.to_string(),remote])?;
    Ok(())
}

pub(super) fn release(db: &Connection, id: &str, document: &Value) -> Result<(), Error> {
    let (account, region, pending, claimed): (String, String, String, bool) = db.query_row(
        "SELECT account,region,pending,claimed FROM lambda_mappings WHERE id=?1",
        [id],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
    )?;
    if claimed {
        return Ok(());
    }
    let pending: Vec<Value> = serde_json::from_str(&pending)?;
    let ctx = Context {
        account,
        region,
        endpoint: String::new(),
        identity: db
            .query_row(
                "SELECT principal FROM lambda_sqs_sources WHERE mapping=?1",
                [id],
                |r| r.get::<_, Option<String>>(0),
            )
            .optional()?
            .flatten()
            .map(|v| serde_json::from_str(&v))
            .transpose()?,
        access_key: String::new(),
    };
    enqueue(
        db,
        &ctx,
        id,
        remote(db, id)?,
        document,
        &pending,
        &ids(&pending),
        Some(0),
    )
}

pub(super) fn current(db: &Connection, job: &Mapping) -> Result<bool, Error> {
    let revision: Option<i64> = db
        .query_row(
            "SELECT revision FROM lambda_mappings WHERE id=?1",
            [&job.id],
            |r| r.get(0),
        )
        .optional()?;
    Ok(revision == Some(job.revision))
}

pub(super) fn stale(db: &Connection, job: &Mapping) -> Result<(), Error> {
    enqueue(
        db,
        &job.ctx,
        &job.id,
        job.queue_remote,
        &job.document,
        &job.pending,
        &ids(&job.pending),
        Some(0),
    )?;
    db.execute(
        "UPDATE lambda_mappings SET claimed=0 WHERE id=?1",
        [&job.id],
    )?;
    Ok(())
}

pub(super) fn retry(store: &Store, job: &Mapping, error: &Error) -> Result<(), Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    if current(&tx, job)? {
        tx.execute("UPDATE lambda_mappings SET claimed=0,next_poll=?1,document=json_set(document,'$.LastProcessingResult',?2) WHERE id=?3",params![now()+1.0,format!("PROBLEM: {}",error.message),job.id])?;
    } else {
        stale(&tx, job)?;
    }
    tx.commit()?;
    Ok(())
}

/// Retry saved queue acknowledgements, including for mappings that were deleted.
#[cfg(any(feature = "sqs", feature = "discovery"))]
pub async fn deliver_settlements(
    store: &Store,
    endpoint: &str,
    #[cfg(feature = "discovery")] services: Option<&crate::discovery::Discovery>,
) -> Result<(), Error> {
    for _ in 0..16 {
        let row = {
            let db = store.lock()?;
            db.query_row("SELECT id,account,region,input,remote FROM lambda_sqs_settlements a WHERE next_poll<=?1 AND NOT EXISTS(SELECT 1 FROM lambda_sqs_settlements b WHERE b.mapping=a.mapping AND b.sequence<a.sequence) ORDER BY sequence LIMIT 1",[now()],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,String>(3)?,r.get::<_,bool>(4)?))).optional()?
        };
        let Some((id, account, region, input, remote)) = row else {
            break;
        };
        let ctx = Context {
            account,
            region,
            endpoint: endpoint.into(),
            identity: None,
            access_key: String::new(),
        };
        let mut input: Value = serde_json::from_str(&input)?;
        let mapping = input.as_object_mut().expect("settlement").remove("MetricMapping");
        let result = delivery::call(
            store,
            &ctx,
            remote,
            "SettleLambdaMessages",
            &input,
            #[cfg(feature = "discovery")]
            services,
        )
        .await;
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        if let Some(id) = mapping.as_ref().and_then(Value::as_str) {
            let deleted = result.as_ref().ok().and_then(|v| v["DeletedCount"].as_u64()).unwrap_or(0);
            metric(&tx, &ctx, id, "DeletedEventCount", deleted as usize)?;
        }
        match result {
            Ok(_) => {
                tx.execute("DELETE FROM lambda_sqs_settlements WHERE id=?1", [id])?;
            }
            Err(error) if error.code == "QueueDoesNotExist" => {
                tx.execute("DELETE FROM lambda_sqs_settlements WHERE id=?1", [id])?;
            }
            Err(error) => {
                tx.execute(
                    "UPDATE lambda_sqs_settlements SET next_poll=?1 WHERE id=?2",
                    params![now() + 1.0, id],
                )?;
                tracing::debug!(%error,"Independent SQS acknowledgement will retry");
            }
        }
        tx.commit()?;
    }
    Ok(())
}

fn principal(ctx: &Context) -> Option<Value> {
    ctx.identity
        .as_ref()
        .filter(|v| !v["Arn"].as_str().is_some_and(|a| a.ends_with(":root")))
        .map(|v| json!({"Arn":v["Arn"],"UserId":v["UserId"]}))
}
