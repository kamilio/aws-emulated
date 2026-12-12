//! Scheduler assumes its execution role for both target and dead-letter delivery.
use super::*;

fn request(ctx: &Context, schedule: &Value) -> Result<Value, Error> {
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
        if identity["RoleArn"] != input["RoleArn"]
            || identity["SessionSourceArn"] != input["SourceArn"]
            || identity["SessionType"] != "Role"
            || !identity["UserId"].is_string()
        {
            return Err(Error::internal("Invalid Scheduler execution role identity"));
        }
        return Ok(());
    }
    #[cfg(feature = "sts")]
    {
        crate::sts::service_identity(_db, ctx, &input).map(|_| ())
    }
    #[cfg(not(feature = "sts"))]
    {
        Err(Error::new(
            "ServiceDisabled",
            "Scheduler execution roles require STS service discovery",
        ))
    }
}

#[cfg(feature = "discovery")]
pub(super) async fn prepare(
    _store: &Store,
    ctx: &Context,
    schedule: &Value,
    services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    let input = request(ctx, schedule)?;
    // Explicit service ownership survives switching from a standalone Scheduler
    // to a build that also contains STS and IAM.
    if let Some(services) = services {
        match services.endpoint("sts") {
            Ok(_) => return services.json(ctx, "sts", "AwsEmulatedSts.ResolveServiceRole", &input).await,
            Err(error) if error.code == "ServiceDisabled" => {},
            Err(error) => return Err(error),
        }
    }
    #[cfg(feature = "sts")]
    {
        crate::sts::resolve_service_role(_store, ctx, &input, services).await
    }
    #[cfg(not(feature = "sts"))]
    {
        services
            .ok_or_else(|| {
                Error::new(
                    "ServiceDisabled",
                    "Scheduler execution roles require STS service discovery",
                )
            })?
            .json(ctx, "sts", "AwsEmulatedSts.ResolveServiceRole", &input)
            .await
    }
}
