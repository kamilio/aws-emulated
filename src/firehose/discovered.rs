use super::*;
use crate::discovery::Discovery;

/// Compile-time dependencies remain authoritative for new bindings. Otherwise
/// validate through discovery without holding the Firehose database lock.
pub async fn handle(
    store: &Store,
    ctx: &Context,
    action: &str,
    input: &Value,
    services: Option<&Discovery>,
) -> Result<Value, Error> {
    let remote_source = action == "CreateDeliveryStream"
        && input["DeliveryStreamType"] == "KinesisStreamAsSource"
        && !cfg!(feature = "kinesis");
    let remote_msk = action == "CreateDeliveryStream"
        && input["DeliveryStreamType"] == "MSKAsSource"
        && !cfg!(feature = "msk");
    if services.is_none()
        || !matches!(action, "CreateDeliveryStream" | "UpdateDestination")
        || cfg!(feature = "s3") && !remote_source && !remote_msk
    {
        return super::handle(store, ctx, action, input);
    }
    let services = services.expect("discovery checked");
    if !input.is_object() {
        return Err(invalid("Expected a JSON object"));
    }
    let stream_name = required(input, "DeliveryStreamName")?;
    name(stream_name)?;
    let (identity, config) = {
        let db = store.lock()?;
        if action == "CreateDeliveryStream" {
            let config = create_destination(ctx, input)?;
            tags(input.get("Tags").unwrap_or(&json!([])))?;
            if remote_msk {
                msk::validate(ctx, &input["MSKSourceConfiguration"])?;
            }
            if remote_source {
                source::validate(ctx, &input["KinesisStreamSourceConfiguration"])?;
            }

            if db.query_row("SELECT EXISTS(SELECT 1 FROM firehose_streams WHERE account=?1 AND region=?2 AND name=?3)", params![ctx.account,ctx.region,stream_name], |r| r.get::<_,bool>(0))? {
                return Err(Error::new("ResourceInUseException", "Delivery stream already exists"));
            }
            (None, config)
        } else {
            let stream = load(&db, ctx, stream_name)?;
            (Some(stream.id), update_destination(ctx, &stream, input)?)
        }
    };
    let bucket_arn = required(&config, "BucketARN")?;
    let bucket = bucket_arn.rsplit(':').next().expect("bucket ARN");
    if cfg!(feature = "s3") {
        destination::bucket(&*store.lock()?, ctx, &config)?;
    } else {
        services.s3_bucket(ctx, bucket).await.map_err(|error| {
            if error.status.is_client_error() && error.code != "ServiceDisabled" {
                invalid("Create the destination bucket in this account and region first")
            } else {
                error
            }
        })?;
    }
    let remote_source = if remote_source {
        Some(source::prepare(ctx, &input["KinesisStreamSourceConfiguration"], services).await?)
    } else {
        None
    };
    if remote_msk {
        msk::remote_ports(
            ctx,
            required(&input["MSKSourceConfiguration"], "MSKClusterARN")?,
            true,
            services,
        )
        .await?;
    }
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    if let Some(identity) = identity {
        if load(&tx, ctx, stream_name)?.id != identity {
            return Err(missing());
        }
    }
    // Dispatch rechecks the current version, local resources, tags and name
    // uniqueness. Remote lookups above bind the validated resource identities.
    let output = dispatch_validated(
        &tx,
        ctx,
        action,
        input,
        (!cfg!(feature = "s3")).then_some(bucket_arn),
        remote_source
            .as_ref()
            .map(|(identity, after, started)| (identity.as_str(), *after, *started)),
        remote_msk,
    )?;
    tx.commit()?;
    Ok(output)
}

#[allow(clippy::too_many_arguments)]
pub async fn http(
    store: &Store,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: Bytes,
    services: Option<&Discovery>,
) -> Response {
    if let Err(error) = crate::cloudtrail_capture::configure(store, services) {
        tracing::error!(%error, "CloudTrail Firehose capture setup failed");
    }
    let result = async {
        if *method != Method::POST {
            return Err(invalid("Firehose requires POST"));
        }
        let action = headers
            .get("x-amz-target")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Firehose_20150804."))
            .ok_or_else(|| invalid("Missing Firehose action"))?;
        let input = serde_json::from_slice(&body)
            .map_err(|_| Error::new("SerializationException", "Invalid JSON"))?;
        let mut ctx = ctx.clone();
        ctx.resolve_credentials_discovered(store, services, headers, uri)
            .await?;
        let result = handle(store, &ctx, action, &input, services).await;
        if let Err(error) = crate::cloudtrail_capture::management(
            store, &ctx, "firehose", action, result.as_ref().err(),
        ) {
            tracing::error!(%error, "CloudTrail Firehose capture failed");
        }
        result
    }
    .await;
    response(result)
}

pub async fn tick(store: &Store, services: Option<&Discovery>) -> Result<usize, Error> {
    #[cfg(feature = "kinesis")]
    source::poll_local_discovered(store, services).await?;
    if let Some(services) = services {
        source::poll_discovered(store, services).await?;
    }
    if services.is_none() {
        return super::tick(store);
    }
    let services = services.expect("discovery checked");
    let ids = {
        let mut db = store.lock()?;
        source::poll(&mut db)?;
        delivery::due(&db)?
    };
    let mut delivered = 0;
    for id in ids {
        #[cfg(feature = "s3")]
        let result = delivery::flush_discovered(store, services, id).await;
        #[cfg(not(feature = "s3"))]
        let result = flush(store, services, id).await;
        match result {
            Ok(count) => delivered += count,
            Err(error) => {
                store.lock()?.execute(
                    "UPDATE firehose_streams SET retry_at=?2,last_error=?3 WHERE id=?1",
                    params![id, now() + 1.0, error.to_string()],
                )?;
            }
        }
    }
    Ok(delivered)
}

#[cfg(not(feature = "s3"))]
async fn flush(store: &Store, services: &Discovery, id: i64) -> Result<usize, Error> {
    let mut batch = {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        if !tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM firehose_streams WHERE id=?1)",
            [id],
            |r| r.get::<_, bool>(0),
        )? {
            return Ok(0);
        }
        // Leave room for compression framing under S3's 128 MiB request limit.
        let Some(batch) = delivery::prepare(&tx, id, 100 * 1024 * 1024)? else {
            return Ok(0);
        };
        tx.execute("INSERT OR IGNORE INTO firehose_s3_deliveries(stream,last_record,record_count,destination,object_key,data,encoding) VALUES(?1,?2,?3,?4,?5,?6,?7)",
            params![id,batch.last,batch.count as i64,batch.config.to_string(),batch.key,batch.data,batch.encoding])?;
        tx.commit()?;
        batch
    };
    let bucket = required(&batch.config, "BucketARN")?
        .rsplit(':')
        .next()
        .expect("bucket ARN");
    services
        .s3_object(
            &batch.ctx,
            bucket,
            &batch.key,
            std::mem::take(&mut batch.data),
            batch.encoding.as_deref(),
            batch.config["EncryptionConfiguration"]["KMSEncryptionConfig"]["AWSKMSKeyARN"].as_str(),
        )
        .await?;
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    // Another worker or a delete/recreate can finish or remove this batch while
    // the request is in flight. Never acknowledge a newer batch with its reply.
    let current: Option<i64> = tx
        .query_row(
            "SELECT last_record FROM firehose_s3_deliveries WHERE stream=?1",
            [id],
            |r| r.get(0),
        )
        .optional()?;
    if current != Some(batch.last) {
        return Ok(0);
    }
    delivery::acknowledge(&tx, id, &batch)?;
    tx.commit()?;
    Ok(batch.count)
}
