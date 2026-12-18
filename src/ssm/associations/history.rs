use super::*;

pub(super) fn targets(
    db: &Connection,
    ctx: &Context,
    run: &Value,
    instance: Option<&str>,
) -> Result<Vec<Value>, Error> {
    let mut values = Vec::new();
    let mut lookup = db.prepare_cached(
        "SELECT json_extract(document,'$.AutomationExecutionStatus'),
                coalesce(json_extract(document,'$.ExecutionEndTime'), json_extract(document,'$.ExecutionStartTime'))
         FROM ssm_automations WHERE account=?1 AND region=?2 AND id=?3"
    )?;
    for target in run["_Targets"].as_array().into_iter().flatten() {
        if instance.is_some_and(|id| target["ResourceId"] != id) {
            continue;
        }
        let mut value = target.clone();
        for key in ["AssociationId", "AssociationVersion", "ExecutionId"] {
            value[key] = run[key].clone();
        }
        if let Some(status) = value.as_object_mut().unwrap().remove("_Status") {
            value.as_object_mut().unwrap().remove("_Request");
            value["Status"] = status.clone();
            value["DetailedStatus"] = status;
            value["LastExecutionDate"] = run["CreatedTime"].clone();
            values.push(value);
            continue;
        }
        let (detail, date): (String, f64) = lookup.query_row(
            params![
                ctx.account,
                ctx.region,
                required(&target["OutputSource"], "OutputSourceId")?
            ],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let status = match detail.as_str() {
            "Pending" => "Pending",
            "Success" | "CompletedWithSuccess" => "Success",
            "Failed"
            | "TimedOut"
            | "Cancelled"
            | "Rejected"
            | "CompletedWithFailure"
            | "Exited" => "Failed",
            _ => "InProgress",
        };
        value["Status"] = json!(status);
        value["DetailedStatus"] = json!(detail);
        value["LastExecutionDate"] = json!(date);
        values.push(value);
    }
    Ok(values)
}

pub(super) fn summary(db: &Connection, ctx: &Context, run: &Value) -> Result<Value, Error> {
    let targets = targets(db, ctx, run, None)?;
    let mut counts = BTreeMap::<String, usize>::new();
    let mut last = run["CreatedTime"].as_f64().unwrap_or_default();
    for target in &targets {
        *counts
            .entry(required(target, "Status")?.to_owned())
            .or_default() += 1;
        last = last.max(target["LastExecutionDate"].as_f64().unwrap_or(last));
    }
    let status = if run.get("_Failure").is_some() {
        "Failed"
    } else if counts.contains_key("InProgress") {
        "InProgress"
    } else if counts.contains_key("Pending") {
        if counts.len() == 1 {
            "Pending"
        } else {
            "InProgress"
        }
    } else if counts.contains_key("Failed") {
        "Failed"
    } else {
        "Success"
    };
    Ok(json!({
        "AssociationId":run["AssociationId"],
        "AssociationVersion":run["AssociationVersion"],
        "ExecutionId":run["ExecutionId"],
        "CreatedTime":run["CreatedTime"],
        "LastExecutionDate":last,
        "Status":status,
        "DetailedStatus":run["_Failure"].as_str().unwrap_or(status),
        "ResourceCountByStatus":serde_json::to_string(&counts)?
    }))
}

fn filtered(input: &Value, mut values: Vec<Value>, targets: bool) -> Result<Vec<Value>, Error> {
    let Some(filters) = input.get("Filters") else {
        return Ok(values);
    };
    let filters = filters
        .as_array()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid("Filters must be a nonempty array"))?;
    for filter in filters {
        let key = required(filter, "Key")?;
        let expected = required(filter, "Value")?;
        if !(if targets {
            matches!(key, "Status" | "ResourceId" | "ResourceType")
        } else {
            matches!(key, "ExecutionId" | "Status" | "CreatedTime")
        }) {
            return Err(invalid("Invalid association execution filter key"));
        }
        let comparison = if targets {
            "EQUAL"
        } else {
            required(filter, "Type")?
        };
        if !matches!(comparison, "EQUAL" | "LESS_THAN" | "GREATER_THAN") {
            return Err(invalid("Invalid association execution filter type"));
        }
        if key == "CreatedTime" {
            let date = expected
                .parse::<f64>()
                .ok()
                .filter(|v| v.is_finite())
                .or_else(|| {
                    chrono::DateTime::parse_from_rfc3339(expected)
                        .ok()
                        .map(|v| v.timestamp_millis() as f64 / 1000.0)
                })
                .ok_or_else(|| invalid("Invalid CreatedTime filter value"))?;
            values.retain(|value| {
                value[key].as_f64().is_some_and(|actual| match comparison {
                    "LESS_THAN" => actual < date,
                    "GREATER_THAN" => actual > date,
                    _ => actual == date,
                })
            });
        } else {
            values.retain(|value| {
                value[key].as_str().is_some_and(|actual| match comparison {
                    "LESS_THAN" => actual < expected,
                    "GREATER_THAN" => actual > expected,
                    _ => actual == expected,
                })
            });
        }
    }
    Ok(values)
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let association = required(input, "AssociationId")?;
    let is_targets = action == "DescribeAssociationExecutionTargets";
    let values = if is_targets {
        let execution = required(input, "ExecutionId")?;
        let raw: String = db.query_row(
            "SELECT document FROM ssm_association_runs WHERE account=?1 AND region=?2 AND association=?3 AND id=?4",
            params![ctx.account, ctx.region, association, execution], |row| row.get(0),
        ).optional()?.ok_or_else(|| Error::new("AssociationExecutionDoesNotExist", execution))?;
        targets(db, ctx, &serde_json::from_str(&raw)?, None)?
    } else {
        let mut stmt = db.prepare("SELECT document FROM ssm_association_runs WHERE account=?1 AND region=?2 AND association=?3 ORDER BY json_extract(document,'$.CreatedTime') DESC,id")?;
        let rows = stmt.query_map(params![ctx.account, ctx.region, association], |row| {
            row.get::<_, String>(0)
        })?;
        let mut values = Vec::new();
        for row in rows {
            values.push(summary(db, ctx, &serde_json::from_str(&row?)?)?);
        }
        values
    };
    let values = filtered(input, values, is_targets)?;
    let mut result = crate::ssm::page(ctx, action, input, values, 50)?;
    let values = result
        .as_object_mut()
        .unwrap()
        .remove("Parameters")
        .unwrap();
    result[if is_targets {
        "AssociationExecutionTargets"
    } else {
        "AssociationExecutions"
    }] = values;
    Ok(result)
}
