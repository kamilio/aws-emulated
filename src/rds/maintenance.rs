//! AWS-managed maintenance is separate from user-requested pending modifications.
//! Local.PendingMaintenanceActions holds simulated provider notices, never user changes.
pub(super) mod windows;
use super::*;
use chrono::{DateTime, Utc};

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

fn schedule(detail: &mut Value, window: &str) -> Result<Option<DateTime<Utc>>, Error> {
    let mut date = detail
        .get("ForcedApplyDate")
        .map(backups::time)
        .transpose()?;
    for key in ["AutoAppliedAfterDate", "LocalOptInTime"] {
        if let Some(value) = detail.get(key) {
            let next = windows::next(window, backups::time(value)?)?;
            date = Some(date.map_or(next, |forced| forced.min(next)));
        }
    }
    if let Some(date) = date {
        detail["CurrentApplyDate"] = json!(date.to_rfc3339());
    } else {
        detail.as_object_mut().unwrap().remove("CurrentApplyDate");
    }
    Ok(date)
}

fn response(identifier: &str, mut details: Vec<Value>) -> Value {
    for item in &mut details {
        item.as_object_mut().unwrap().remove("LocalOptInTime");
    }
    json!({"ResourceIdentifier":identifier,"PendingMaintenanceActionDetails":details})
}

// Both the native monitor and API requests advance the same persisted queue.
// Updating just the local field keeps snapshots and user modifications separate.
fn pending(
    db: &Connection,
    scope: Option<&Context>,
    request: Option<&Value>,
) -> Result<Vec<Value>, Error> {
    let now = Utc::now();
    let mut query = db.prepare_cached(
        "WITH notices AS MATERIALIZED (SELECT rowid,kind,name,json_extract(document,'$.Local.PendingMaintenanceActions'),
         json_extract(document,'$.PreferredMaintenanceWindow'),
         CASE kind WHEN 'db' THEN json_extract(document,'$.DBInstanceArn') ELSE json_extract(document,'$.DBClusterArn') END,
         CASE kind WHEN 'db' THEN json_extract(document,'$.DBInstanceStatus') ELSE json_extract(document,'$.Status') END
         FROM rds_resources WHERE json_array_length(document,'$.Local.PendingMaintenanceActions')>0 AND kind IN ('cluster','db')
         AND (?1 IS NULL OR (account=?1 AND region=?2)) ORDER BY account,region,kind,name) SELECT * FROM notices")?;
    let mut rows = query.query(params![scope.map(|c| &c.account), scope.map(|c| &c.region)])?;
    let mut results = Vec::new();
    while let Some(row) = rows.next()? {
        let id: i64 = row.get(0)?;
        let kind: String = row.get(1)?;
        let name: String = row.get(2)?;
        let mut details: Vec<Value> = serde_json::from_str(&row.get::<_, String>(3)?)?;
        let window = row
            .get::<_, Option<String>>(4)?
            .unwrap_or_else(|| "sun:01:00-sun:01:30".into());
        let identifier: String = row.get(5)?;
        let available = row.get::<_, String>(6)? == "available";
        let target = request.filter(|req| req["ResourceIdentifier"] == identifier);
        let mut completed = Vec::new();
        let mut applied = None;
        for detail in &mut details {
            let action = required(detail, "Action")?.to_owned();
            if schedule(detail, &window)?.is_some_and(|d| d <= now) && available {
                completed.push(action);
                continue;
            }
            if let Some(req) = target.filter(|req| req["ApplyAction"] == action) {
                if !available {
                    return Err(Error::new(
                        if kind == "db" {
                            "InvalidDBInstanceState"
                        } else {
                            "InvalidDBClusterStateFault"
                        },
                        "Maintenance requires an available resource",
                    ));
                }
                let opt = required(req, "OptInType")?;
                let fields = detail.as_object_mut().unwrap();
                fields.remove("LocalOptInTime");
                if opt == "undo-opt-in" {
                    fields.remove("OptInStatus");
                } else {
                    detail["OptInStatus"] = json!(opt);
                    if opt == "next-maintenance" {
                        detail["LocalOptInTime"] = json!(now.to_rfc3339());
                    }
                }
                schedule(detail, &window)?;
                if opt == "immediate" {
                    detail["CurrentApplyDate"] = json!(now.to_rfc3339());
                    applied = Some(action);
                }
            }
        }
        let original = details.len();
        details.retain(|d| !completed.iter().any(|a| d["Action"] == *a));
        if let Some(req) = target
            && !details.iter().any(|d| d["Action"] == req["ApplyAction"])
        {
            return Err(invalid("No matching pending maintenance action"));
        }
        if scope.is_some() && !details.is_empty() && (request.is_none() || target.is_some()) {
            results.push(response(&identifier, details.clone()));
        }
        if let Some(action) = applied {
            details.retain(|d| d["Action"] != action);
            completed.push(action);
        }
        if original != details.len() || target.is_some() {
            let source = if kind == "db" {
                "db-instance"
            } else {
                "db-cluster"
            };
            for action in completed {
                db.execute("INSERT INTO rds_events(account,region,source,name,arn,time,category,message)
                  SELECT account,region,?2,name,?3,?4,'maintenance',?5 FROM rds_resources WHERE rowid=?1",
                  params![id,source,identifier,now.timestamp_millis(),format!("Simulated {action} completed for {name}")])?;
            }
            db.execute("UPDATE rds_resources SET document=json_set(document,'$.Local.PendingMaintenanceActions',json(?2)) WHERE rowid=?1",params![id,serde_json::to_string(&details)?])?;
        }
    }
    Ok(results)
}

pub(super) fn reconcile(store: &Store) -> Result<(), Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    pending(&tx, None, None)?;
    tx.commit()?;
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
        if !matches!(
            required(input, "ApplyAction")?,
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
        let resource = pending(db, Some(ctx), Some(input))?
            .pop()
            .ok_or_else(|| invalid("No matching pending maintenance action"))?;
        return Ok(json!({"ResourcePendingMaintenanceActions":resource}));
    }
    let mut rows = pending(db, Some(ctx), None)?;
    if input.get("ResourceIdentifier").is_some() {
        let id = required(input, "ResourceIdentifier")?;
        resource_exists(db, ctx, id)?;
        rows.retain(|row| row["ResourceIdentifier"] == id);
    }
    for filter in members(input, "Filters")?.into_values() {
        let kind = match required(&filter, "Name")? {
            "db-instance-id" => "db",
            "db-cluster-id" => "cluster",
            _ => return Err(invalid("Unsupported pending maintenance filter")),
        };
        let mut values = BTreeSet::new();
        for value in members(&filter, "Values")?.into_values() {
            let id = required(&value, "Value")?;
            if id.starts_with("arn:") {
                values.insert(id.to_owned());
            } else {
                values.insert(arn(ctx, kind, id));
            }
        }
        if values.is_empty() {
            return Err(invalid("Filter Values cannot be empty"));
        }
        let prefix = arn(ctx, kind, "");
        rows.retain(|row| {
            text(row, "ResourceIdentifier")
                .is_some_and(|id| id.starts_with(&prefix) && values.contains(id))
        });
    }
    page(ctx, action, input, "PendingMaintenanceActions", rows)
}
