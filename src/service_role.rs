//! Internal role assumptions shared by service producers and their destinations.
use crate::{Context, Error};
#[cfg(feature = "discovery")]
use crate::Store;
use rusqlite::Connection;
use serde_json::Value;

pub(crate) fn validate(input: &Value, identity: &Value) -> Result<(), Error> {
    if identity["RoleArn"] != input["RoleArn"]
        || identity["SessionSourceArn"] != input["SourceArn"]
        || identity["SessionType"] != "Role"
        || !identity["UserId"].is_string()
    {
        return Err(Error::internal("Invalid service execution role identity"));
    }
    Ok(())
}

pub(crate) fn identity(_db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    #[cfg(feature = "sts")]
    {
        let identity = crate::sts::service_identity(_db, ctx, input)?;
        validate(input, &identity)?;
        Ok(identity)
    }
    #[cfg(not(feature = "sts"))]
    {
        let _ = (ctx, input);
        Err(Error::new("ServiceDisabled", "Execution roles require STS service discovery"))
    }
}

#[cfg(feature = "discovery")]
pub(crate) async fn resolve(
    _store: &Store,
    ctx: &Context,
    input: &Value,
    services: Option<&crate::discovery::Discovery>,
) -> Result<Value, Error> {
    // Explicit ownership survives switching from a standalone service to a
    // build that also contains STS. Malformed discovery must not bypass it.
    if let Some(services) = services {
        match services.endpoint("sts") {
            Ok(_) => {
                let identity = services.json(ctx, "sts", "AwsEmulatedSts.ResolveServiceRole", input).await?;
                validate(input, &identity)?;
                return Ok(identity);
            }
            Err(error) if error.code == "ServiceDisabled" => {},
            Err(error) => return Err(error),
        }
    }
    #[cfg(feature = "sts")]
    {
        let identity = crate::sts::resolve_service_role(_store, ctx, input, services).await?;
        validate(input, &identity)?;
        Ok(identity)
    }
    #[cfg(not(feature = "sts"))]
    {
        Err(Error::new("ServiceDisabled", "Execution roles require STS service discovery"))
    }
}

#[cfg(any(feature = "scheduler", feature = "dynamodb"))]
pub(crate) fn dynamodb_action(sdk: &str) -> Option<&'static str> {
    match sdk {
        "dynamodb:putItem" => Some("PutItem"),
        "dynamodb:updateItem" => Some("UpdateItem"),
        "dynamodb:deleteItem" => Some("DeleteItem"),
        "dynamodb:batchWriteItem" => Some("BatchWriteItem"),
        "dynamodb:transactWriteItems" => Some("TransactWriteItems"),
        _ => None,
    }
}
