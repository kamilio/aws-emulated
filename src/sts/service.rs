//! Resolve an internal service assumption without issuing or persisting access keys.
use super::*;

fn parameters<'a>(ctx: &Context, input: &'a Value) -> Result<(&'a str, &'a str, String), Error> {
    if crate::iam_identity::identity_id(ctx)?.is_some() || ctx.identity.is_some() {
        return Err(denied(
            "Service role resolution requires local service credentials",
        ));
    }
    let arn = required(input, "RoleArn")?;
    if role_name(ctx.partition(), arn)?.0 != ctx.account {
        return Err(denied("Execution role must belong to the source account"));
    }
    let service = required(input, "Service")?;
    let source = required(input, "SourceArn")?;
    let prefix = format!(
        "arn:{}:{service}:{}:{}:",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    if service.is_empty()
        || service.len() > 64
        || !service.bytes().all(|b| b.is_ascii_lowercase() || b == b'-')
        || !source
            .strip_prefix(&prefix)
            .is_some_and(|resource| !resource.is_empty())
    {
        return Err(invalid("Invalid service role source"));
    }
    Ok((
        arn,
        source,
        format!(
            "{service}.amazonaws.com{}",
            if ctx.partition() == "aws-cn" {
                ".cn"
            } else {
                ""
            }
        ),
    ))
}

pub(crate) fn identity(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let (arn, source, service) = parameters(ctx, input)?;
    if remote_role(db, arn)? {
        return Err(Error::new(
            "ServiceDisabled",
            "Execution role requires IAM service discovery",
        ));
    }
    service_session(
        ctx,
        &role(db, ctx.partition(), arn)?,
        &service,
        source,
        "AwsEmulatedService",
    )
}

#[cfg(feature = "discovery")]
pub async fn resolve(
    store: &Store,
    ctx: &Context,
    input: &Value,
    services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    let (arn, source, service) = parameters(ctx, input)?;
    if !discovered::uses_remote_catalog(&*store.lock()?, arn)? {
        return identity(&*store.lock()?, ctx, input);
    }
    let services = services.ok_or_else(|| {
        Error::new(
            "ServiceDisabled",
            "Execution role requires IAM service discovery",
        )
    })?;
    let role = discovered::role(services, ctx, arn).await?;
    let identity = service_session(ctx, &role, &service, source, "AwsEmulatedService")?;
    store.lock()?.execute(
        "INSERT OR IGNORE INTO sts_remote_roles(arn) VALUES(?1)",
        [arn],
    )?;
    Ok(identity)
}
