//! Scheduler assumes its execution role for both target and dead-letter delivery.
use super::*;

pub(super) fn request(ctx: &Context, schedule: &Value) -> Result<Value, Error> {
    Ok(json!({
        "RoleArn":required(&schedule["Target"], "RoleArn")?,
        "Service":"scheduler",
        // AWS scopes Scheduler's confused-deputy protection to the group.
        "SourceArn":format!("arn:{}:scheduler:{}:{}:schedule-group/{}",ctx.partition(),ctx.region,ctx.account,required(schedule,"GroupName")?),
    }))
}

pub(super) fn check(
    _db: &Connection,
    ctx: &Context,
    schedule: &Value,
    prepared: Option<&Result<Value, Error>>,
) -> Result<(), Error> {
    let input = request(ctx, schedule)?;
    if let Some(prepared) = prepared {
        let identity = prepared.as_ref().map_err(|error| Error {
            status: error.status,
            code: error.code.clone(),
            message: error.message.clone(),
            details: error.details.clone(),
        })?;
        return crate::service_role::validate(&input, identity);
    }
    crate::service_role::identity(_db, ctx, &input).map(|_| ())
}

#[cfg(feature = "discovery")]
pub(super) async fn prepare(
    _store: &Store,
    ctx: &Context,
    schedule: &Value,
    services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    crate::service_role::resolve(_store, ctx, &request(ctx, schedule)?, services).await
}
