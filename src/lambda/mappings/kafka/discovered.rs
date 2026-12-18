use super::*;
use crate::discovery::Discovery;

pub(in crate::lambda::mappings) async fn read(
    ctx: &Context,
    arn: &str,
    services: Option<&Discovery>,
) -> Result<Value, Error> {
    let prefix = format!(
        "arn:{}:kafka:{}:{}:cluster/",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    if arn
        .strip_prefix(&prefix)
        .is_none_or(|v| v.split('/').count() != 2 || v.split('/').any(str::is_empty))
    {
        return Err(invalid(
            "MSK source must belong to the function account and region",
        ));
    }
    let services = services.ok_or_else(|| {
        Error::new(
            "ServiceUnavailableException",
            "Independent MSK source requires discovery",
        )
    })?;
    let source = services
        .json(
            ctx,
            "kafka",
            "AwsEmulatedKafka.GetLambdaSource",
            &json!({"ClusterARN":arn}),
        )
        .await?;
    if source["ClusterARN"] != arn
        || !matches!(
            source["Info"]["state"].as_str(),
            Some("ACTIVE" | "UPDATING")
        )
    {
        return Err(invalid("Invalid MSK source observation"));
    }
    let brokers = source["Brokers"]
        .as_array()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid("MSK source has no brokers"))?;
    for broker in brokers {
        for field in [
            "backend",
            "backend_tls",
            "backend_iam",
            "backend_scram",
            "kafka",
            "kafka_tls",
            "kafka_iam",
            "kafka_scram",
        ] {
            if !broker[field].is_null()
                && broker[field].as_u64().is_none_or(|v| v == 0 || v > 65535)
            {
                return Err(invalid("Invalid MSK listener port"));
            }
        }
    }
    let endpoint = url::Url::parse(required(&source, "Endpoint")?)
        .map_err(|_| invalid("Invalid MSK endpoint"))?;
    if endpoint.host_str().is_none() {
        return Err(invalid("Invalid MSK endpoint"));
    }
    Ok(source)
}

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
    let (arn, revision, remote, previous) = {
        let db = store.lock()?;
        if let Some(id) = id {
            let previous = super::super::get(&db, ctx, id)?;
            if input.get("EventSourceArn").is_some() {
                return Err(invalid(
                    "EventSourceArn cannot be changed on an existing mapping",
                ));
            }
            let arn = required(&previous, "EventSourceArn")?.to_owned();
            if !arn.contains(":kafka:") {
                return Ok(None);
            }
            let (revision,remote)=db.query_row("SELECT revision,remote_source FROM lambda_mappings m JOIN lambda_kafka_sources k ON k.mapping=m.id WHERE m.id=?1",[id],|r|Ok((r.get::<_,i64>(0)?,r.get::<_,bool>(1)?)))?;
            (arn, Some(revision), remote, Some(previous))
        } else {
            let arn = input["EventSourceArn"]
                .as_str()
                .unwrap_or_default()
                .to_owned();
            if !arn.contains(":kafka:") {
                return Ok(None);
            }
            let local: bool = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='msk_clusters')",
                [],
                |r| r.get(0),
            )?;
            (arn, None, !local && services.is_some(), None)
        }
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
    let mut document = if remote {
        read(ctx, &arn, services).await?
    } else if destination.is_some() {
        json!({})
    } else {
        return Ok(None);
    };
    if let Some(arn) = destination {
        document["Destination"] = json!(arn);
    }
    Ok(Some(Observation { document, revision }))
}
