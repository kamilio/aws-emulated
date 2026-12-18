use super::*;
use crate::discovery::Discovery;

pub(in crate::lambda::mappings) async fn observe(
    store: &Store,
    ctx: &Context,
    id: Option<&str>,
    input: &Value,
    previous: Option<&Value>,
    services: Option<&Discovery>,
) -> Result<Option<String>, Error> {
    let Some(arn) = input["DestinationConfig"]["OnFailure"]["Destination"]
        .as_str()
        .filter(|v| !v.is_empty())
    else {
        return Ok(None);
    };
    let service = arn.split(':').nth(2).unwrap_or_default();
    let table = match service {
        "s3" => "s3_buckets",
        "sqs" => "queues",
        "sns" => "sns_topics",
        _ => return Ok(None),
    };
    let remote = {
        let db = store.lock()?;
        if let Some(id) = id.filter(|_| {
            previous.is_some_and(|v| v["DestinationConfig"]["OnFailure"]["Destination"] == arn)
        }) {
            db.query_row(
                "SELECT remote_destination FROM lambda_stream_sources WHERE mapping=?1",
                [id],
                |r| r.get::<_, bool>(0),
            )?
        } else {
            let local: bool = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name=?1)",
                [table],
                |r| r.get(0),
            )?;
            !local && services.is_some()
        }
    };
    if !remote {
        return Ok(None);
    }
    let services = services.ok_or_else(|| {
        Error::new(
            "ServiceDisabled",
            "Independent failure destination requires discovery",
        )
    })?;
    if service == "s3" {
        let bucket = arn
            .strip_prefix(&format!("arn:{}:s3:::", ctx.partition()))
            .filter(|v| !v.is_empty())
            .ok_or_else(|| invalid("Invalid S3 destination ARN"))?;
        services.s3_bucket(ctx, bucket).await?;
    } else {
        let name = arn
            .strip_prefix(&format!(
                "arn:{}:{service}:{}:{}:",
                ctx.partition(),
                ctx.region,
                ctx.account
            ))
            .filter(|v| !v.is_empty() && !v.contains(':'))
            .ok_or_else(|| {
                invalid("Stream destination must belong to the function account and region")
            })?;
        if name.ends_with(".fifo") {
            return Err(invalid("Stream destinations cannot be FIFO"));
        }
        if service == "sqs" {
            services
                .json(
                    ctx,
                    "sqs",
                    "AmazonSQS.GetQueueUrl",
                    &json!({"QueueName":name,"QueueOwnerAWSAccountId":ctx.account}),
                )
                .await?;
        } else {
            services
                .query(
                    ctx,
                    "sns",
                    &[("Action", "GetTopicAttributes"), ("TopicArn", arn)],
                )
                .await?;
        }
    }
    Ok(Some(arn.to_owned()))
}

pub(in crate::lambda::mappings) async fn finish(
    store: &Store,
    job: &Mapping,
    services: Option<&Discovery>,
) -> Result<bool, Error> {
    let row = {
        let db = store.lock()?;
        if !queue::current(&db, job)? {
            return Ok(false);
        }
        db.query_row("SELECT shard,discard FROM lambda_stream_shards WHERE mapping=?1 AND discard IS NOT NULL ORDER BY shard LIMIT 1",[&job.id],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?))).optional()?
    };
    let Some((shard, saved)) = row else {
        return Ok(false);
    };
    let document: Value = serde_json::from_str(&saved)?;
    if document["remote"] != true {
        #[cfg(feature = "s3")]
        if let Some(services) = services {
            if document["destination"]
                .as_str()
                .is_some_and(|v| v.split(':').nth(2) == Some("s3"))
            {
                return finish_local_s3(store, job, services, &shard, &saved, &document).await;
            }
        }
        return Ok(false);
    }
    let services = services.ok_or_else(|| {
        Error::new(
            "ServiceDisabled",
            "Independent failure destination requires discovery",
        )
    })?;
    let arn = required(&document, "destination")?;
    let body = document["record"].to_string();
    let result = match arn.split(':').nth(2) {
        Some("sqs") => {
            async {
                let name = arn.rsplit(':').next().expect("queue name");
                let found = services
                    .json(
                        &job.ctx,
                        "sqs",
                        "AmazonSQS.GetQueueUrl",
                        &json!({"QueueName":name,"QueueOwnerAWSAccountId":job.ctx.account}),
                    )
                    .await?;
                services
                    .json(
                        &job.ctx,
                        "sqs",
                        "AmazonSQS.SendMessage",
                        &json!({"QueueUrl":found["QueueUrl"],"MessageBody":body}),
                    )
                    .await?;
                Ok(())
            }
            .await
        }
        Some("sns") => services
            .query(
                &job.ctx,
                "sns",
                &[("Action", "Publish"), ("TopicArn", arn), ("Message", &body)],
            )
            .await
            .map(|_| ()),
        Some("s3") => {
            let bucket = arn
                .strip_prefix(&format!("arn:{}:s3:::", job.ctx.partition()))
                .ok_or_else(|| invalid("Invalid S3 destination"))?;
            services
                .s3_object_typed(
                    &job.ctx,
                    bucket,
                    required(&document, "key")?,
                    body.into_bytes(),
                    None,
                    None,
                    "application/json",
                    None,
                )
                .await
        }
        _ => Err(Error::unsupported("Stream failure destination type")),
    };
    let delivered = result.is_ok();
    let mut status = required(&document, "result")?.to_owned();
    if let Err(error) = result {
        if error.status.is_server_error() || error.code == "ServiceDisabled" {
            return Err(error);
        }
        status = format!(
            "PROBLEM: Failure destination delivery failed: {}",
            error.message
        );
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let current: Option<String> = tx
        .query_row(
            "SELECT discard FROM lambda_stream_shards WHERE mapping=?1 AND shard=?2",
            params![job.id, shard],
            |r| r.get(0),
        )
        .optional()?
        .flatten();
    if current.as_deref() == Some(&saved) {
        advance(&tx, job, &shard, &document, &status, delivered)?;
    }
    tx.commit()?;
    Ok(true)
}

#[cfg(feature = "s3")]
async fn finish_local_s3(
    store: &Store,
    job: &Mapping,
    services: &Discovery,
    shard: &str,
    saved: &str,
    document: &Value,
) -> Result<bool, Error> {
    let bucket = required(document, "destination")?
        .strip_prefix(&format!("arn:{}:s3:::", job.ctx.partition()))
        .ok_or_else(|| invalid("Invalid S3 destination"))?;
    let key = required(document, "key")?;
    let prepared =
        crate::s3::prepare_delivery_object(store, services, &job.ctx, bucket, key, None, None)
            .await;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    if !queue::current(&tx, job)? {
        // Release the obsolete worker; the next revision owns the saved failure.
        tx.execute(
            "UPDATE lambda_mappings SET claimed=0 WHERE id=?1",
            [&job.id],
        )?;
        tx.commit()?;
        return Ok(true);
    }
    let current: Option<String> = tx
        .query_row(
            "SELECT discard FROM lambda_stream_shards WHERE mapping=?1 AND shard=?2",
            params![job.id, shard],
            |r| r.get(0),
        )
        .optional()?
        .flatten();
    if current.as_deref() != Some(saved) {
        return Ok(true);
    }
    tx.execute_batch("SAVEPOINT stream_destination")?;
    let result = prepared.and_then(|prepared| {
        crate::s3::put_lambda_failure(
            &tx,
            &job.ctx,
            bucket,
            key,
            document["record"].to_string().as_bytes(),
            Some(&prepared),
        )
    });
    super::complete(&tx, job, shard, document, result)?;
    tx.commit()?;
    Ok(true)
}
