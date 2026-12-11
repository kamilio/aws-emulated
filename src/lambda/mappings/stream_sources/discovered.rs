use super::*;
use crate::discovery::Discovery;

async fn call(
    services: Option<&Discovery>,
    ctx: &Context,
    action: &str,
    input: &Value,
    headers: Option<&HeaderMap>,
) -> Result<Value, Error> {
    let arn = required(input, "SourceARN")?;
    let (service, prefix) = if arn.contains(":dynamodb:") {
        ("dynamodb", "AwsEmulatedDynamoDb")
    } else {
        ("kinesis", "AwsEmulatedKinesis")
    };
    services
        .ok_or_else(|| {
            Error::new(
                "ServiceUnavailableException",
                "Independent stream source requires discovery",
            )
        })?
        .json_with_headers(ctx, service, &format!("{prefix}.{action}"), input, headers)
        .await
}

pub(in crate::lambda::mappings) async fn observation(
    store: &Store,
    ctx: &Context,
    method: &Method,
    id: Option<&str>,
    input: &Value,
    services: Option<&Discovery>,
    headers: Option<&HeaderMap>,
) -> Result<Option<Observation>, Error> {
    if !matches!(method.as_str(), "POST" | "PUT") {
        return Ok(None);
    }
    let (arn, revision, identity, remote, previous) = {
        let db = store.lock()?;
        if let Some(id) = id {
            let doc = super::super::get(&db, ctx, id)?;
            let arn = required(&doc, "EventSourceArn")?.to_owned();
            if !arn.contains(":kinesis:") && !arn.contains(":dynamodb:") {
                return Ok(None);
            }
            let revision = db.query_row(
                "SELECT revision FROM lambda_mappings WHERE id=?1",
                [id],
                |r| r.get(0),
            )?;
            let owner: Option<String> = db.query_row(
                "SELECT remote_source FROM lambda_stream_sources WHERE mapping=?1",
                [id],
                |r| r.get(0),
            )?;
            let remote = owner.is_some();
            (arn, Some(revision), owner, remote, Some(doc))
        } else {
            let arn = input["EventSourceArn"]
                .as_str()
                .unwrap_or_default()
                .to_owned();
            if !arn.contains(":kinesis:") && !arn.contains(":dynamodb:") {
                return Ok(None);
            }
            let table = if arn.contains(":dynamodb:") {
                "dynamodb_streams"
            } else {
                "kinesis_streams"
            };
            let local: bool = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name=?1)",
                [table],
                |r| r.get(0),
            )?;
            (arn, None, None, !local && services.is_some(), None)
        }
    };
    let mut document = if remote {
        let mut request = json!({"SourceARN":arn});
        if let Some(identity) = identity {
            request["Source"] = json!(identity);
        }
        if id.is_none() {
            for key in ["StartingPosition", "StartingPositionTimestamp"] {
                if let Some(value) = input.get(key) {
                    request[key] = value.clone();
                }
            }
        }
        call(services, ctx, "GetLambdaSource", &request, headers).await?
    } else {
        json!({})
    };
    let destination = stream_destinations::discovered::observe(
        store,
        ctx,
        id,
        input,
        previous.as_ref(),
        services,
    )
    .await?;
    if let Some(destination) = destination {
        document["Destination"] = json!(destination);
    }
    if !remote && document.get("Destination").is_none() {
        return Ok(None);
    }

    Ok(Some(Observation { document, revision }))
}

pub(in crate::lambda::mappings) async fn read(
    job: &Mapping,
    store: &Store,
    services: Option<&Discovery>,
    headers: Option<&HeaderMap>,
) -> Result<Option<Value>, Error> {
    let identity = {
        let db = store.lock()?;
        if !queue::current(&db, job)? {
            return Ok(None);
        }
        let pending:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM lambda_stream_shards WHERE mapping=?1 AND discard IS NOT NULL)",[&job.id],|r|r.get(0))?;
        if pending {
            return Ok(None);
        }
        db.query_row(
            "SELECT remote_source FROM lambda_stream_sources WHERE mapping=?1",
            [&job.id],
            |r| r.get::<_, Option<String>>(0),
        )?
    };
    let Some(identity) = identity else {
        return Ok(None);
    };
    let arn = required(&job.document, "EventSourceArn")?;
    let mut observed = call(
        services,
        &job.ctx,
        "GetLambdaSource",
        &json!({"SourceARN":arn,"Source":identity}),
        headers,
    )
    .await?;
    if observed["Source"] != identity {
        return Err(invalid(
            "Source stream was replaced; recreate the event-source mapping",
        ));
    }
    let selected = {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        if !queue::current(&tx, job)? {
            return Ok(None);
        }
        let (source, description) = Source::load(&tx, &job.ctx, arn, Some(&observed))?;
        source.refresh(&tx, &job.id, &description)?;
        let selected = streams::select_shard(&tx, job, &source)?;
        let request = if let Some((shard, after, _, end, _, _)) = selected {
            let (through,admitted):(i64,String)=tx.query_row("SELECT filter_checkpoint,admitted FROM lambda_stream_shards WHERE mapping=?1 AND shard=?2",params![job.id,shard],|r|Ok((r.get(0)?,r.get(1)?)))?;
            let admitted: Value = serde_json::from_str(&admitted)?;
            Some(
                json!({"SourceARN":arn,"Source":identity,"ShardId":shard,"After":after,"End":end,"Limit":job.document["BatchSize"],"FilterThrough":through,"Admitted":admitted,"Reader":job.id}),
            )
        } else {
            None
        };
        tx.commit()?;
        request
    };
    if let Some(request) = selected {
        let batch = match call(services, &job.ctx, "ReadLambdaSource", &request, headers).await {
            Ok(value) => value,
            Err(error) => {
                if error.code == "ResourceInUseException" {
                    let db = store.lock()?;
                    if queue::current(&db, job)? {
                        db.execute("UPDATE lambda_stream_shards SET next_poll=?3 WHERE mapping=?1 AND shard=?2",params![job.id,request["ShardId"].as_str(),now()+1.0])?;
                    }
                }
                return Err(error);
            }
        };
        if batch["Source"] != identity
            || batch["ShardId"] != request["ShardId"]
            || !batch["Records"].is_array()
        {
            return Err(Error::internal("Invalid stream batch response"));
        }
        observed["Batch"] = batch;
    }
    Ok(Some(observed))
}

#[cfg(feature = "kinesis")]
pub(in crate::lambda::mappings) async fn local_decryption(
    job: &Mapping,
    store: &Store,
    services: Option<&Discovery>,
) -> Result<Option<crate::stream_source::Decryption>, Error> {
    let selected = {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        if !queue::current(&tx, job)?
            || !required(&job.document, "EventSourceArn")?.contains(":kinesis:")
        {
            return Ok(None);
        }
        let owner: Option<String> = tx.query_row(
            "SELECT remote_source FROM lambda_stream_sources WHERE mapping=?1",
            [&job.id],
            |r| r.get(0),
        )?;
        if owner.is_some() {
            return Ok(None);
        }
        let pending:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM lambda_stream_shards WHERE mapping=?1 AND discard IS NOT NULL)",[&job.id],|r|r.get(0))?;
        if pending {
            return Ok(None);
        }
        let (source, description) = Source::load(
            &tx,
            &job.ctx,
            required(&job.document, "EventSourceArn")?,
            None,
        )?;
        source.refresh(&tx, &job.id, &description)?;
        let selected = streams::select_shard(&tx, job, &source)?;
        let result = if let Some((shard, after, _, end, _, _)) = selected {
            let through:i64=tx.query_row("SELECT max(checkpoint,filter_checkpoint) FROM lambda_stream_shards WHERE mapping=?1 AND shard=?2",params![job.id,shard],|r|r.get(0))?;
            let limit = job.document["BatchSize"].as_u64().expect("batch size");
            let admitted = source
                .positions(
                    &tx,
                    &shard,
                    after,
                    Some(through),
                    limit as i64,
                    Some(&job.id),
                )?
                .into_iter()
                .map(|v| v.0)
                .collect::<Vec<_>>();
            Some((source.id(), shard, after, end, through, admitted, limit))
        } else {
            None
        };
        tx.commit()?;
        result
    };
    let Some((stream, shard, after, end, through, admitted, limit)) = selected else {
        return Ok(None);
    };
    crate::kinesis::discovered::prepare_decryption(
        store,
        &job.ctx,
        stream,
        Some(&shard),
        after,
        end,
        through,
        &admitted,
        limit,
        6 * 1024 * 1024,
        services,
    )
    .await
    .map(Some)
}
