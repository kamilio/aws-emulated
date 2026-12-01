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
    let query: BTreeMap<String, String> =
        url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
            .into_owned()
            .collect();
    if method != Method::PUT
        || !query.contains_key("notification")
        || query.contains_key("lifecycle")
        || control::is_request(uri, headers)
    {
        return super::handle(store, ctx, method, uri, headers, body);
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
        expire(store)?;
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
    let failed = |error| {
        let mut response = error_response(error);
        match cors::apply(&config, method, &headers, &mut response) {
            Ok(()) => response,
            Err(error) => error_response(error),
        }
    };
    let parsed = notifications::parse(&ctx, &body)
        .and_then(|(targets, _)| Ok((targets, notifications::skip_validation(&headers)?)));
    let (targets, skip) = match parsed {
        Ok(parsed) => parsed,
        Err(error) => return failed(error),
    };
    if !skip {
        let validation = async {
            // Resolve every destination before sending any test messages. A missing
            // second queue must not alter the bucket or send a test to the first.
            for target in &targets {
                validate(services, &ctx, &target.arn).await?;
            }
            let test = json!({"Service":"Amazon S3","Event":"s3:TestEvent","Time":timestamp(now()),"Bucket":bucket,"RequestId":uuid::Uuid::new_v4().to_string(),"HostId":"local"}).to_string();
            for target in &targets {
                send(services, &ctx, &target.arn, &test).await?;
            }
            Ok::<_, Error>(())
        }.await;
        if let Err(error) = validation {
            let error = if error.status.is_server_error() {
                error
            } else {
                invalid("Unable to validate the destination configuration")
            };
            return failed(error);
        }
    }
    // Re-read bucket ownership and configuration inside the normal transaction,
    // preserving concurrent changes to tags, policies and other bucket settings.
    headers.insert(
        "x-amz-skip-destination-validation",
        "true".parse().expect("header"),
    );
    dispatch(store, &ctx, method, uri, &headers, &body).unwrap_or_else(error_response)
}

fn destination<'a>(ctx: &Context, arn: &'a str) -> Result<&'a str, Error> {
    let parts: Vec<_> = arn.split(':').collect();
    if !matches!(parts.get(2), Some(&"sqs" | &"sns")) {
        return Err(Error::new(
            "ServiceDisabled",
            "Remote notification delivery currently requires SQS or SNS",
        ));
    }
    if parts.len() != 6
        || parts[0] != "arn"
        || parts[1] != ctx.partition()
        || parts[3] != ctx.region
        || parts[4] != ctx.account
    {
        return Err(invalid("Invalid notification destination scope"));
    }
    Ok(parts[2])
}

async fn validate(services: &Discovery, ctx: &Context, arn: &str) -> Result<(), Error> {
    match destination(ctx, arn)? {
        "sqs" => {
            services.queue(arn).await?;
        }
        "sns" => {
            services
                .query(
                    ctx,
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

async fn send(services: &Discovery, ctx: &Context, arn: &str, document: &str) -> Result<(), Error> {
    match destination(ctx, arn)? {
        "sqs" => {
            services
                .send_queue(arn, &json!({"MessageBody":document}))
                .await?;
        }
        "sns" => {
            services
                .query(
                    ctx,
                    "sns",
                    &[
                        ("Action", "Publish"),
                        ("Version", "2010-03-31"),
                        ("TopicArn", arn),
                        ("Message", document),
                    ],
                )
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
        let result = send(services, &ctx, &target, &document).await;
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
