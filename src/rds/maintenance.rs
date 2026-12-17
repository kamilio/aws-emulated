//! AWS-managed maintenance is separate from user-requested pending modifications.
//! No managed OS/hardware/engine patch source is configured by the native runtime.
use super::*;

fn missing_resource() -> Error {
    let mut error = Error::new("ResourceNotFoundFault", "RDS resource does not exist");
    error.status = StatusCode::NOT_FOUND;
    error
}
fn resource_exists(db: &Connection, ctx: &Context, identifier: &str) -> Result<(), Error> {
    let parts = identifier.split(':').collect::<Vec<_>>();
    if parts.len() != 7
        || parts[0] != "arn"
        || parts[2] != "rds"
        || !matches!(parts[5], "db" | "cluster")
        || parts[6].is_empty()
    {
        return Err(invalid(
            "ResourceIdentifier must be a DB instance or DB cluster ARN",
        ));
    }
    if parts[1] != ctx.partition() || parts[3] != ctx.region || parts[4] != ctx.account {
        return Err(missing_resource());
    }
    let exists:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM rds_resources WHERE account=?1 AND region=?2 AND kind=?3 AND name=?4)",params![ctx.account,ctx.region,parts[5],parts[6]],|r|r.get(0))?;
    if !exists {
        return Err(missing_resource());
    }
    Ok(())
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "ApplyPendingMaintenanceAction" {
        let identifier = required(input, "ResourceIdentifier")?;
        let action = required(input, "ApplyAction")?;
        if !matches!(
            action,
            "ca-certificate-rotation"
                | "db-upgrade"
                | "hardware-maintenance"
                | "os-upgrade"
                | "system-update"
        ) {
            return Err(invalid("Invalid ApplyAction"));
        }
        if !matches!(
            required(input, "OptInType")?,
            "immediate" | "next-maintenance" | "undo-opt-in"
        ) {
            return Err(invalid("Invalid OptInType"));
        }
        resource_exists(db, ctx, identifier)?;
        return Err(invalid(format!(
            "No pending maintenance action {action} exists for this resource"
        )));
    }
    if input.get("ResourceIdentifier").is_some() {
        resource_exists(db, ctx, required(input, "ResourceIdentifier")?)?;
    }
    for filter in members(input, "Filters")?.into_values() {
        if !matches!(
            required(&filter, "Name")?,
            "db-instance-id" | "db-cluster-id"
        ) {
            return Err(invalid("Unsupported pending maintenance filter"));
        }
        let values = members(&filter, "Values")?;
        if values.is_empty() {
            return Err(invalid("Filter Values cannot be empty"));
        }
        for value in values.into_values() {
            required(&value, "Value")?;
        }
    }
    // PendingModifiedValues and pending-reboot parameter/option changes belong
    // to DescribeDBInstances, not this AWS-managed maintenance collection.
    page(ctx, action, input, "PendingMaintenanceActions", Vec::new())
}
