//! S3 owns standard-log admission, atomic ACL grants, encryption and object writes.
use super::*;

pub const TARGET: &str = "AwsEmulatedS3.CloudFrontLogs";
const DELIVERY: &str = "c4c1ede66af53448b93c283ce9448c4ba468c9432aa01d700d3878632f77d2d0";
fn required<'a>(input: &'a Value, name: &str) -> Result<&'a str, Error> {
    input[name]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| invalid("Missing CloudFront logging field"))
}
fn destination(db: &Connection, ctx: &Context, input: &Value) -> Result<(Context, Value), Error> {
    let bucket = required(input, "Bucket")?;
    let arn = required(input, "DistributionArn")?;
    if !arn
        .strip_prefix(&format!(
            "arn:{}:cloudfront::{}:distribution/",
            ctx.partition(),
            ctx.account
        ))
        .is_some_and(|id| !id.is_empty() && !id.contains('/'))
    {
        return Err(s3_error(
            StatusCode::FORBIDDEN,
            "AccessDenied",
            "Invalid logging distribution owner",
        ));
    }
    let (region, config) = bucket_configuration(db, ctx, bucket, &HeaderMap::new())?;
    let mut scoped = ctx.clone();
    scoped.region = region;
    if scoped.partition() != ctx.partition()
        || input["Region"].as_str().is_some_and(|v| v != scoped.region)
        || input["BucketIdentity"]
            .as_str()
            .is_some_and(|v| v != config["identity"].as_str().unwrap_or_default())
    {
        return Err(s3_error(
            StatusCode::CONFLICT,
            "OperationAborted",
            "The logging bucket changed",
        ));
    }
    if acl::enforced(&config) {
        return Err(invalid(
            "The S3 bucket that you specified for CloudFront logs does not enable ACL access",
        ));
    }
    Ok((scoped, config))
}
fn headers() -> HeaderMap {
    HeaderMap::from_iter([
        (
            axum::http::header::CONTENT_TYPE,
            "application/gzip".parse().unwrap(),
        ),
        (
            axum::http::HeaderName::from_static("x-amz-checksum-algorithm"),
            "CRC32".parse().unwrap(),
        ),
    ])
}
pub(crate) fn execute(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    prepared: Option<&encryption::Prepared>,
) -> Result<Value, Error> {
    let (ctx, mut config) = destination(db, ctx, input)?;
    let bucket = required(input, "Bucket")?;
    match required(input, "Operation")? {
        "Validate" => {
            acl::can_grant(&ctx.account, &config, DELIVERY)?;
        }
        "Grant" => {
            required(input, "BucketIdentity")?;
            let value = acl::add_full_control(&ctx.account, &config, DELIVERY)?;
            config["acl"] = json!(value);
            db.execute(
                "UPDATE s3_buckets SET configuration=?2 WHERE name=?1",
                params![bucket, config.to_string()],
            )?;
        }
        "Put" => {
            required(input, "BucketIdentity")?;
            if !acl::has_full_control(&ctx.account, &config, DELIVERY)? {
                return Err(s3_error(
                    StatusCode::FORBIDDEN,
                    "AccessDenied",
                    "CloudFront log delivery grant is missing",
                ));
            }
            required(input, "Region")?;
            let key = required(input, "Key")?;
            if key.len() > 1024 || key.contains('\0') {
                return Err(invalid("Invalid log object key"));
            }
            let raw = required(input, "Data")?;
            if raw.len() > 512 * 1024 {
                return Err(invalid("Log file is too large"));
            }
            let body = STANDARD
                .decode(raw)
                .map_err(|_| invalid("Invalid log object data"))?;
            if let Some(prepared) = prepared {
                prepared.check(db)?;
            }
            object_operation(
                db,
                &Method::PUT,
                bucket,
                key,
                &BTreeMap::new(),
                &headers(),
                &config,
                &body,
                prepared,
                false,
            )?;
        }
        _ => return Err(invalid("Invalid CloudFront logging operation")),
    }
    Ok(json!({"Region":ctx.region,"BucketIdentity":config["identity"]}))
}
#[cfg(feature = "discovery")]
pub(crate) async fn prepare(
    store: &Store,
    services: Option<&crate::discovery::Discovery>,
    ctx: &Context,
    input: &Value,
) -> Result<Option<encryption::Prepared>, Error> {
    if input["Operation"] != "Put" {
        return Ok(None);
    }
    let Some(services) = services else {
        return Ok(None);
    };
    let (mut ctx, _) = destination(&*store.lock()?, ctx, input)?;
    ctx.endpoint = "http://localhost".into();
    let mut uri = url::Url::parse("http://localhost/").unwrap();
    uri.path_segments_mut()
        .unwrap()
        .push(required(input, "Bucket")?)
        .push(required(input, "Key")?);
    let uri: Uri = uri
        .as_str()
        .parse()
        .map_err(|_| invalid("Invalid log object key"))?;
    encryption::prepare(store, services, &ctx, &Method::PUT, &uri, &headers(), &[])
        .await
        .map(Some)
}
pub(crate) fn handle(store: &Store, ctx: &Context, body: &[u8]) -> Response {
    let result = (|| {
        let input: Value = serde_json::from_slice(body)?;
        let db = store.lock()?;
        let tx = db.unchecked_transaction()?;
        let result = execute(&tx, ctx, &input, None)?;
        tx.commit()?;
        Ok::<_, Error>(result)
    })();
    match result {
        Ok(value) => axum::Json(value).into_response(),
        Err(error) => error.json_response(),
    }
}
#[cfg(feature = "discovery")]
pub(crate) async fn handle_discovered(
    store: &Store,
    services: &crate::discovery::Discovery,
    ctx: &Context,
    body: &[u8],
) -> Response {
    let result = async {
        let input: Value = serde_json::from_slice(body)?;
        let prepared = prepare(store, Some(services), ctx, &input).await?;
        let db = store.lock()?;
        let tx = db.unchecked_transaction()?;
        let result = execute(&tx, ctx, &input, prepared.as_ref())?;
        tx.commit()?;
        Ok::<_, Error>(result)
    }
    .await;
    match result {
        Ok(value) => axum::Json(value).into_response(),
        Err(error) => error.json_response(),
    }
}
