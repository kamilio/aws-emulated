use super::*;
#[cfg(feature = "discovery")]
pub(super) mod discovered;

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
        let attributes: Option<String> = db
            .query_row(
                "SELECT attributes FROM queues WHERE account=?1 AND region=?2 AND name=?3",
                params![ctx.account, ctx.region, name],
                |r| r.get(0),
            )
            .optional()?;
        Ok(serde_json::from_str(
            &attributes.ok_or_else(|| invalid("Source queue does not exist"))?,
        )?)
    }
    #[cfg(not(feature = "sqs"))]
    {
        let _ = (db, ctx, name);
        Err(Error::unsupported(
            "Locally bound SQS source requires the SQS module",
        ))
    }
}

pub(super) fn enqueue(
    db: &Connection,
    ctx: &Context,
    mapping: &str,
    source: &str,
    messages: &[Value],
    retained: &HashSet<String>,
    visibility: Option<i64>,
) -> Result<(), Error> {
    if messages.is_empty() {
        return Ok(());
    }
    let id = uuid::Uuid::new_v4().to_string();
    let messages = messages
        .iter()
        .map(|m| json!({"MessageId":m["MessageId"],"ReceiptHandle":m["ReceiptHandle"]}))
        .collect::<Vec<_>>();
    let mut input =
        json!({"RequestId":id,"SourceARN":source,"Messages":messages,"Retained":retained});
    if let Some(visibility) = visibility {
        input["VisibilityTimeout"] = json!(visibility);
    }
    db.execute("INSERT INTO lambda_sqs_settlements(id,mapping,account,region,input) VALUES(?1,?2,?3,?4,?5)",params![id,mapping,ctx.account,ctx.region,input.to_string()])?;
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
        identity: None,
        access_key: String::new(),
    };
    enqueue(
        db,
        &ctx,
        id,
        required(document, "EventSourceArn")?,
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
        required(&job.document, "EventSourceArn")?,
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
#[cfg(feature = "discovery")]
pub async fn deliver_settlements(
    store: &Store,
    services: Option<&crate::discovery::Discovery>,
) -> Result<(), Error> {
    let Some(services) = services else {
        return Ok(());
    };
    for _ in 0..16 {
        let row = {
            let db = store.lock()?;
            db.query_row("SELECT id,account,region,input FROM lambda_sqs_settlements a WHERE next_poll<=?1 AND NOT EXISTS(SELECT 1 FROM lambda_sqs_settlements b WHERE b.mapping=a.mapping AND b.sequence<a.sequence) ORDER BY sequence LIMIT 1",[now()],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,String>(3)?))).optional()?
        };
        let Some((id, account, region, input)) = row else {
            break;
        };
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let result = services
            .json(
                &ctx,
                "sqs",
                "AwsEmulatedSqs.SettleLambdaMessages",
                &serde_json::from_str(&input)?,
            )
            .await;
        let db = store.lock()?;
        match result {
            Ok(_) => {
                db.execute("DELETE FROM lambda_sqs_settlements WHERE id=?1", [id])?;
            }
            Err(error) if error.code == "QueueDoesNotExist" => {
                db.execute("DELETE FROM lambda_sqs_settlements WHERE id=?1", [id])?;
            }
            Err(error) => {
                db.execute(
                    "UPDATE lambda_sqs_settlements SET next_poll=?1 WHERE id=?2",
                    params![now() + 1.0, id],
                )?;
                tracing::debug!(%error,"Independent SQS acknowledgement will retry");
            }
        }
    }
    Ok(())
}
