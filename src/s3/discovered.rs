//! S3 notifications delivered through independently running AWS service APIs.
use super::*;
use crate::discovery::Discovery;

#[allow(clippy::too_many_arguments)]
pub async fn handle(
    store: &Store,
    services: &Discovery,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: Bytes,
) -> Response {
    if post::is_request(method, headers) {
        return match post::Upload::parse(ctx, uri, headers, &body) {
            Ok(upload) => {
                let response = handle_request(store, services, &upload.ctx, &Method::PUT, &upload.uri, &upload.headers, upload.body.clone(), true).await;
                upload.finish(response)
            }
            Err(error) => error_response(error),
        };
    }
    handle_request(store, services, ctx, method, uri, headers, body, false).await
}

#[allow(clippy::too_many_arguments)]
async fn handle_request(
    store: &Store, services: &Discovery, ctx: &Context, method: &Method,
    uri: &Uri, headers: &HeaderMap, body: Bytes, post: bool,
) -> Response {
    let mut resolved = ctx.clone();
    if let Err(error) = resolved.resolve_credentials_discovered(store, Some(services), headers, uri).await {
        if let Err(capture_error) = audit::record(store, &resolved, method, uri, headers, Some(&error)) {
            tracing::error!(%capture_error, "CloudTrail S3 failure capture failed");
        }
        let mut response = error_response(error);
        if *method == Method::HEAD { *response.body_mut() = axum::body::Body::empty(); }
        return response;
    }
    let ctx = &resolved;
    if *method == Method::POST && uri.path() == "/WriteGetObjectResponse" {
        return super::handle_prepared(store, ctx, method, uri, headers, body, None, false);
    }
    if *method == Method::POST && header(headers,"x-amz-target") == cloudfront_logs::TARGET {
        return cloudfront_logs::handle_discovered(store,services,ctx,&body).await;
    }
    if cloudfront::is_request(method,uri) {return cloudfront::handle_discovered(store,services,ctx,&body).await;}

    let query: BTreeMap<String, String> =
        url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
            .into_owned()
            .collect();
    if method != Method::PUT
        || !query.contains_key("notification")
        || query.contains_key("lifecycle")
        || control::is_request(uri, headers)
    {
        let prepared = async {
            lifecycle::expire_request(store, ctx, uri, headers)?;
            let (headers, body) = if header(headers, "content-encoding").split(',').any(|value| value.trim().eq_ignore_ascii_case("aws-chunked")) {
                let (headers, body) = chunked::decode(headers, &body)?;
                (headers, Bytes::from(body))
            } else { (headers.clone(), body) };
            let prepared = encryption::prepare(store, services, ctx, method, uri, &headers, &body).await?;
            Ok::<_, Error>((headers, body, prepared))
        }.await;
        return match prepared {
            Ok((headers, body, prepared)) => super::handle_prepared(store, ctx, method, uri, &headers, body, Some(&prepared), post),
            Err(error) => {
                if let Err(capture_error) = audit::record(store, ctx, method, uri, headers, Some(&error)) {
                    tracing::error!(%capture_error, "CloudTrail S3 failure capture failed");
                }
                let mut response = error_response(error);
                let config = (|| {
                    let path = decode(uri.path().strip_prefix('/').unwrap_or_default())?;
                    let (bucket, _) = bucket_key(ctx, &path, headers)?;
                    let (_, config) = bucket_configuration(&*store.lock()?, ctx, bucket, headers)?;
                    Ok::<_, Error>(config)
                })();
                if let Ok(config) = config {
                    if let Err(error) = cors::apply(&config, if post { &Method::POST } else { method }, headers, &mut response) { response = error_response(error); }
                }
                if *method == Method::HEAD { *response.body_mut() = axum::body::Body::empty(); }
                response
            }
        };
    }
    let path = match decode(uri.path().strip_prefix('/').unwrap_or_default()) {
        Ok(path) => path,
        Err(error) => return error_response(error),
    };
    let (bucket, key) = match bucket_key(ctx, &path, headers) {
        Ok(path) => path,
        Err(error) => return error_response(error),
    };
    if bucket.is_empty() || !key.is_empty() {
        return super::handle(store, ctx, method, uri, headers, body);
    }
    let mut ctx = ctx.clone();
    let prepared = (|| {
        ctx.resolve_credentials(store, headers, uri)?;
        lifecycle::expire_bucket(store, bucket)?;
        let (headers, body) = if header(headers, "content-encoding")
            .split(',')
            .any(|v| v.trim().eq_ignore_ascii_case("aws-chunked"))
        {
            chunked::decode(headers, &body)?
        } else {
            (headers.clone(), body.to_vec())
        };
        let (region, config) = bucket_configuration(&*store.lock()?, &ctx, bucket, &headers)?;
        ctx.region = region;
        Ok::<_, Error>((headers, body, config))
    })();
    let (mut headers, body, config) = match prepared {
        Ok(prepared) => prepared,
        Err(error) => return error_response(error),
    };
    let failed = |error, headers: &HeaderMap| {
        let mut response = error_response(error);
        match cors::apply(&config, if post { &Method::POST } else { method }, headers, &mut response) {
            Ok(()) => response,
            Err(error) => error_response(error),
        }
    };
    let parsed = notifications::parse(&ctx, &body)
        .and_then(|(targets, _)| Ok((targets, notifications::skip_validation(&headers)?)));
    let (targets, skip) = match parsed {
        Ok(parsed) => parsed,
        Err(error) => return failed(error, &headers),
    };
    if !skip {
        let validation = async {
            // Resolve every destination before sending any test messages. A missing
            // second queue must not alter the bucket or send a test to the first.
            for target in &targets {
                validate(store, services, &ctx, &target.arn).await?;
            }
            let test = json!({"Service":"Amazon S3","Event":"s3:TestEvent","Time":timestamp(now()),"Bucket":bucket,"RequestId":uuid::Uuid::new_v4().to_string(),"HostId":"local"}).to_string();
            for target in &targets {
                // AWS validates a Lambda destination without executing user code.
                if destination(&ctx, &target.arn)? != "lambda" {
                    send(store, services, &ctx, &target.arn, &test).await?;
                }
            }
            Ok::<_, Error>(())
        }.await;
        if let Err(error) = validation {
            let error = if error.status.is_server_error() {
                error
            } else {
                invalid("Unable to validate the destination configuration")
            };
            return failed(error, &headers);
        }
    }
    // Re-read ownership, identity and settings in the committing transaction.
    // A deleted/recreated bucket must not inherit this request's configuration.
    // Legacy buckets have no identity; new creations always receive a fresh one.
    headers.insert(
        "x-amz-skip-destination-validation",
        "true".parse().expect("header"),
    );
    let result = (|| {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let (region, current) = bucket_configuration(&tx, &ctx, bucket, &headers)?;
        if current.get("identity") != config.get("identity") {
            return Err(s3_error(
                StatusCode::NOT_FOUND,
                "NoSuchBucket",
                "The original bucket no longer exists",
            ));
        }
        let mut response = notifications::configuration(
            &tx, &ctx, method, bucket, &region, &headers, &current, &body,
        )?;
        cors::apply(&current, method, &headers, &mut response)?;
        tx.commit()?;
        Ok(response)
    })();
    result.unwrap_or_else(|error| failed(error, &headers))
}

fn destination<'a>(ctx: &Context, arn: &'a str) -> Result<&'a str, Error> {
    let parts: Vec<_> = arn.split(':').collect();
    if !matches!(parts.get(2), Some(&"sqs" | &"sns" | &"lambda" | &"events")) {
        return Err(Error::new(
            "ServiceDisabled",
            "Unsupported remote notification destination",
        ));
    }
    let resource = if parts[2] == "lambda" {
        matches!(parts.len(), 7 | 8) && parts[5] == "function" && !parts[6].is_empty()
    } else if parts[2] == "events" {
        parts.len() == 6 && parts[5] == "event-bus/default"
    } else {
        parts.len() == 6 && !parts[5].is_empty()
    };
    if !resource
        || parts[0] != "arn"
        || parts[1] != ctx.partition()
        || parts[3] != ctx.region
        || parts[4].len()!=12 || !parts[4].bytes().all(|b|b.is_ascii_digit())
        || (parts[2]!="sns" && parts[4]!=ctx.account)
    {
        return Err(invalid("Invalid notification destination scope"));
    }
    Ok(parts[2])
}

async fn validate(
    _store: &Store,
    services: &Discovery,
    ctx: &Context,
    arn: &str,
) -> Result<(), Error> {
    match destination(ctx, arn)? {
        "lambda" => {
            #[cfg(feature = "lambda")]
            crate::lambda::validate_event_target(&*_store.lock()?, ctx, arn)?;
            #[cfg(not(feature = "lambda"))]
            services.lambda(ctx, arn, None).await?;
        }
        "sqs" => {
            services.queue(arn).await?;
        }
        "sns" => {
            let owner = Context { account:arn.split(':').nth(4).expect("validated SNS ARN").into(),..ctx.clone() };
            services
                .query(
                    &owner,
                    "sns",
                    &[
                        ("Action", "GetTopicAttributes"),
                        ("Version", "2010-03-31"),
                        ("TopicArn", arn),
                    ],
                )
                .await?;
        }
        _ => unreachable!(),
    }
    Ok(())
}

async fn send(
    _store: &Store,
    services: &Discovery,
    ctx: &Context,
    arn: &str,
    document: &str,
) -> Result<(), Error> {
    match destination(ctx, arn)? {
        "events" => {
            let event = serde_json::from_str(document)?;
            #[cfg(feature = "eventbridge")]
            crate::eventbridge::put_s3_event(_store, ctx, &event)?;
            #[cfg(not(feature = "eventbridge"))]
            services
                .json(ctx, "events", "AwsEmulatedEvents.PutS3Event", &event)
                .await?;
        }
        "lambda" => {
            #[cfg(feature = "lambda")]
            crate::lambda::enqueue_event(&*_store.lock()?, ctx, arn, document.as_bytes(), 0)?;
            #[cfg(not(feature = "lambda"))]
            services.lambda(ctx, arn, Some(document)).await?;
        }
        "sqs" => {
            services
                .send_queue(arn, &json!({"MessageBody":document}))
                .await?;
        }
        "sns" => {
            services
                .json(ctx,"sns","AwsEmulatedSns.PublishServiceEvent",&notifications::sns_input(ctx,arn,document)?)
                .await?;
        }
        _ => unreachable!(),
    }
    Ok(())
}

/// Deliver a bounded batch without holding the source database during network I/O.
/// Callers should run one worker per store. A lost acknowledgement can cause replay,
/// matching S3 notifications' at-least-once delivery contract.
pub async fn deliver(store: &Store, services: &Discovery) -> Result<usize, Error> {
    let rows = {
        let db = store.lock()?;
        let mut statement = db.prepare("SELECT id,account,region,target,document,attempts FROM s3_notifications WHERE available<=?1 ORDER BY id LIMIT 100")?;
        statement
            .query_map([now()], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, i64>(5)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    let mut delivered = 0;
    for (id, account, region, target, document, attempts) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: String::new(),
            identity: None,
            access_key: String::new(),
        };
        let result = send(store, services, &ctx, &target, &document).await;
        match result {
            Ok(()) => {
                store
                    .lock()?
                    .execute("DELETE FROM s3_notifications WHERE id=?1", [id])?;
                delivered += 1;
            }
            Err(error) => {
                let disabled = error.code == "ServiceDisabled";
                let delay = if disabled { 1 } else { 1i64 << attempts.min(5) };
                store.lock()?.execute("UPDATE s3_notifications SET available=?2,attempts=?3,last_error=?4 WHERE id=?1", params![id, now()+delay, attempts + i64::from(!disabled), error.code])?;
            }
        }
    }
    Ok(delivered)
}
